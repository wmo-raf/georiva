"""
Palette cache utilities for Titiler tile rendering.

Django writes variable rendering config to Redis at startup and on save.
Titiler reads these keys directly (bypassing Django's cache framework prefix)
to apply server-side colormaps when serving XYZ tiles.

Key format:  georiva:palette:{org_slug}:{catalog_slug}:{collection_slug}:{variable_slug}[:{style_slug}]

The organisation leads the key for the same reason it leads a storage path and a
Titiler route: catalog slugs are unique only *within* an organisation (#267), so
without it two institutions each running a ``forecast`` catalog share one cache
entry and whichever wrote last decides how both render.

The trailing style segment is present on one key per style; the styleless key
stays as the *default style's alias* (ADR 0023), so a request that names no
style and a consumer written before styles existed both keep reading it.
Warming a variable always rewrites the alias from whichever style is default
at that moment — if the alias ever diverges from the default's own key, that
is a bug in the default-flip signal, not a feature.

The key ending ``:default`` is always written (#1080). A style with that slug has
it, as any style has its own; where there is none it is a second alias of the
default style, because ``default`` is how a WMTS client asks for that.

Value format (JSON):
  With a style:    {"vmin": 263.15, "vmax": 313.15, "scale_type": "linear", "curve": "linear",
                    "colormap": {"0": [r,g,b,a], ...}, "scale": 1.0, "offset": -273.15, "unit": "degC"}
  Without one:     the same without ``colormap``; Titiler falls back to grayscale,
                   which is a styleless Variable's colour table.
  ``curve`` is the encoding curve Titiler turns values into codes with (#787):
  ``linear``, ``sqrt`` or ``log``, resolved from ``scale_type`` here
  (``encoding_curve``), so Titiler never interprets ``scale_type`` itself.
  The colormap is the style's colour table (``colour_table``), the same 256
  entries the browser colours the encoded texture with (#785).
  ``vmin``/``vmax`` and the colormap are in the variable's source unit — what a
  tile is drawn with, so no pixel is converted (ADR 0046 §14). ``scale``,
  ``offset`` and ``unit`` are for the numbers Titiler answers with — a point
  read, GetFeatureInfo — which it serves as ``value·scale + offset`` in ``unit``
  (§15).
  ``texture_version`` and ``style_version`` are the tokens of what an encoded
  texture and a colorized preview are drawn with, as their URLs' ``v=`` spells
  them: Titiler lets a picture be cached only under a ``v`` naming them (#1080).
  A catalog in ``display`` clip mode adds ``"boundary"``: a GeoJSON geometry the
  tile server crops tiles to (ADR 0038).
"""

import json
import logging
from functools import partial

from django.db import transaction

from .colour_table import as_colormap, colour_table, encoding_curve

logger = logging.getLogger(__name__)

PALETTE_KEY_PREFIX = "georiva:palette"

#: The style name every Variable answers to: its style with this slug, or its default style where it has none (#1080).
DEFAULT_STYLE_NAME = "default"


def get_palette_cache_key(
    org_slug: str,
    catalog_slug: str,
    collection_slug: str,
    variable_slug: str,
    style_slug: str | None = None,
) -> str:
    key = f"{PALETTE_KEY_PREFIX}:{org_slug}:{catalog_slug}:{collection_slug}:{variable_slug}"
    if style_slug:
        key = f"{key}:{style_slug}"
    return key


def build_variable_payload(variable, style=None) -> dict:
    """Build the rendering payload dict for a Variable.

    ``style`` selects which of the variable's styles colors it; ``None`` means
    the default, which keeps this the payload the styleless alias key holds.
    Range and scale always come from the variable — styles differ only in
    their colormap (ADR 0023).
    """
    from .addresses import render_config_token, style_version_token

    style = style if style is not None else variable.default_style
    payload = {
        "vmin": variable.value_min,
        "vmax": variable.value_max,
        "scale_type": variable.scale_type or "linear",
        "curve": encoding_curve(variable),
        "scale": variable.scale,
        "offset": variable.offset,
        "unit": variable.unit.symbol,
        "texture_version": render_config_token(variable),
        "style_version": style_version_token(variable, style),
    }

    if style:
        # The style's colour table, the one the browser is handed too (#785).
        payload["colormap"] = as_colormap(colour_table(variable, style))

    boundary = display_boundary(variable.collection.catalog)
    if boundary is not None:
        payload["boundary"] = boundary

    return payload


#: Degrees. A map mask has no use for vertices closer together than a pixel of
#: any zoom a data grid can be read at, and a country outline is otherwise
#: hundreds of kilobytes of coastline in every Redis value.
BOUNDARY_SIMPLIFY_TOLERANCE = 0.002


def display_boundary(catalog) -> dict | None:
    """The GeoJSON geometry a tile server crops this catalog's maps to, or ``None``.

    Only a catalog in ``display`` mode with a boundary has one. The other clip
    modes shape the stored data at ingestion and leave nothing for the renderer
    to do (ADR 0038), so they carry no ``boundary`` key at all.

    Simplified, and rounded by the simplification, because this rides in every
    variable's palette payload. It is a cosmetic outline: it is never read back
    by anything that measures.
    """
    from georiva.core.models import Catalog

    if catalog.clip_mode != Catalog.ClipMode.DISPLAY or catalog.boundary_id is None:
        return None
    geom = catalog.boundary.geom
    if geom is None or geom.empty:
        return None
    return json.loads(geom.simplify(BOUNDARY_SIMPLIFY_TOLERANCE, preserve_topology=True).geojson)


def variable_cache_key(variable, style=None) -> str:
    """The Redis key holding ``variable``'s rendering config — the styleless
    alias, or ``style``'s own segmented key when one is given."""
    return _style_name_key(variable, style.slug if style is not None else None)


def _style_name_key(variable, name: str | None) -> str:
    from georiva.core.machine_plane import org_slug_of

    collection = variable.collection
    return get_palette_cache_key(
        org_slug_of(collection),
        collection.catalog.slug,
        collection.slug,
        variable.slug,
        name,
    )


def warm_variable(variable_pk) -> list[str] | None:
    """Write one Variable's rendering config to Redis: the styleless alias
    plus one segmented key per style, and one for the name ``default``. Returns the list of keys written.

    Takes a key and reads the row itself, never an instance: one a caller has
    held since before a style was added still says there is none, and warming
    from it would take the colours out of the alias (#1079).

    A Variable switched off is offered nowhere, so its keys are dropped instead
    (#1080), whatever asked for the warming. Switching it back on writes them all.

    Returns ``None`` if there is no such active Variable or the write failed, which is
    also what tells :func:`warm_all` not to treat the keys as live: keys it
    could not write are not ones it should protect from the sweep.
    """
    from django_redis import get_redis_connection

    from georiva.core.models import Variable

    try:
        variable = (
            Variable.objects.filter(pk=variable_pk)
            .select_related("collection__catalog__organisation", "collection__catalog__boundary", "unit", "source_unit")
            .prefetch_related("styles")
            .first()
        )
        if variable is None:
            return None
        if not variable.is_active:
            prune_variable(variable)
            return None
        alias = variable_cache_key(variable)
        entries = {alias: build_variable_payload(variable)}
        # A style of that name replaces it below.
        entries[_style_name_key(variable, DEFAULT_STYLE_NAME)] = entries[alias]
        for style in variable.styles.all():
            entries[variable_cache_key(variable, style)] = build_variable_payload(variable, style)
        redis_conn = get_redis_connection("default")
        for key, payload in entries.items():
            redis_conn.set(key, json.dumps(payload))
        return list(entries)
    except Exception as e:
        logger.warning("Failed to warm palette cache for variable %s: %s", variable_pk, e)
        return None


def warm_variable_on_commit(variable_pk) -> None:
    """:func:`warm_variable` once the current transaction commits, so Titiler is
    never told of a change that is rolled back, or of half of one."""
    transaction.on_commit(partial(warm_variable, variable_pk), robust=True)


def warm_catalog(catalog_pk) -> None:
    """Write the rendering config of every active Variable under one Catalog.

    The display boundary rides in each (ADR 0038), so a change to what the catalog
    clips to changes how all of them draw. A renamed catalog renames both of a
    Variable's keys, so its Remote assets are published again as well, and its data versions.
    """
    from georiva.core.models import Variable

    from .data_versions import publish_drawn_assets

    variables = Variable.objects.filter(collection__catalog=catalog_pk, is_active=True).select_related(
        "collection__catalog__organisation"
    )
    for variable in variables:
        publish_drawn_assets(variable, versions_if_missing=True)
        warm_variable(variable.pk)


def warm_catalog_on_commit(catalog_pk) -> None:
    """:func:`warm_catalog` once the current transaction commits."""
    transaction.on_commit(partial(warm_catalog, catalog_pk), robust=True)


def prune_variable(variable) -> None:
    """Drop one Variable's rendering config from Redis, once deleted or switched
    off — the styleless alias and every per-style key under it.

    Best-effort like :func:`warm_variable`: the variable may be mid-cascade
    with its collection already gone, in which case the keys cannot even be
    named — the periodic sweep collects them instead. The style keys are found
    by pattern rather than by row because the same cascade may have taken the
    style rows first. ``{key}:*`` cannot overreach: the style segment is
    colon-separated, so a neighbouring ``{variable}2`` never matches.
    """
    from django_redis import get_redis_connection

    try:
        key = variable_cache_key(variable)
        redis_conn = get_redis_connection("default")
        style_keys = list(redis_conn.scan_iter(match=f"{key}:*"))
        redis_conn.delete(key, *style_keys)
    except Exception as e:
        logger.warning(
            "Failed to prune palette cache for variable %s: %s",
            getattr(variable, "slug", "?"),
            e,
        )


def prune_style(style) -> None:
    """Drop one style's segmented key, for its deletion.

    Only the deleted style's own key: the alias and the sibling keys are
    re-warmed by the same signal that calls this, and when the deletion is a
    cascade from the variable, :func:`prune_variable` sweeps everything anyway.
    """
    from django_redis import get_redis_connection

    try:
        key = variable_cache_key(style.variable, style)
        get_redis_connection("default").delete(key)
    except Exception as e:
        logger.warning(
            "Failed to prune palette cache for style %s: %s",
            getattr(style, "slug", "?"),
            e,
        )


def prune_stale_keys(live_keys, prefix: str = PALETTE_KEY_PREFIX) -> int:
    """Delete every key under ``prefix`` not in ``live_keys``. Returns the count removed.

    The palette keys by default; ``remote_assets`` sweeps its own prefix with it.

    Titiler reads these keys directly, so nothing else ever expires them: a key
    written under a slug that has since been renamed, or for a variable since
    deleted or deactivated, would otherwise sit there indefinitely. Sweeping on
    every warm keeps the cache a mirror of the database rather than an
    accumulation of its history — which also clears the keys left behind by the
    org segment being added to the format (#272).

    Deleting a key a request needs costs one Django fallback, which is the
    documented miss path; keeping a key a request must not have is a stale
    palette nobody can flush without a redeploy.
    """
    from django_redis import get_redis_connection

    try:
        redis_conn = get_redis_connection("default")
        stale = [key for key in redis_conn.scan_iter(match=f"{prefix}:*") if _as_text(key) not in live_keys]
        if stale:
            redis_conn.delete(*stale)
        return len(stale)
    except Exception as e:
        logger.warning("Failed to prune stale %s keys: %s", prefix, e)
        return 0


def _as_text(key) -> str:
    return key.decode() if isinstance(key, bytes) else key


def warm_all() -> None:
    """Warm all active Variables. Called on Django startup.

    Also publishes where each Variable's Remote assets are: the other half of
    what Titiler reads from Redis rather than from Django (``remote_assets``),
    and which data each of its timesteps holds (``data_versions``).
    """
    from georiva.core.models import Variable

    from . import data_versions
    from .remote_assets import publish_all

    warmed = 0
    live_keys = set()
    for variable_pk in Variable.objects.filter(is_active=True).values_list("pk", flat=True):
        keys = warm_variable(variable_pk)
        if keys:
            warmed += 1
            live_keys.update(keys)

    pruned = prune_stale_keys(live_keys)
    logger.info(
        "Warmed palette cache for %d variables (%d keys), pruned %d stale key(s)",
        warmed,
        len(live_keys),
        pruned,
    )

    publish_all()
    data_versions.publish_all()
