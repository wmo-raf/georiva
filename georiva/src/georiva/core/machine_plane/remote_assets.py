"""Where Titiler finds a Remote asset's bytes (ADR 0043 §3, ADR 0044 §9).

Titiler derives a local COG's address from the request path alone: the key
grammar is fixed, so it consults no Asset row. A **Remote asset** has no such
address. Its bytes are wherever the Upstream put them, and only its row knows
where. That one fact has to reach the tile server, and it travels the way the
rendering config does (``palette_cache``):

*Django publishes it to Redis*, one hash per Variable, timestep → upstream href.
Titiler reads the hash directly, for a collection of any tier, so a ``private``
harvested collection tiles for the callers the gateway lets through.

A **Store asset** needs more than an href: its value in the hash is a JSON
object, :func:`store_entry` — the store's address, the array's path, the
Pinned locations of the feed that harvested it, the only places Titiler may
follow the store's data into, and whether that feed allows plain ``http``: a
store at an ``http://`` address is opened only where it does (ADR 0042 §9), and
Titiler makes no decision of its own (ADR 0043 §3). The run and step are the field itself: Titiler
selects them by value among the store's own coordinates, so nothing here goes
stale when the store's coordinates grow (they only grow at the end). A row whose
feed is gone is published with no pins and no plain ``http``, so its data is
followed nowhere.

*The tile-config callback answers it on a miss*, from the row, for ``public``
collections only, for the reasons ``config_view`` gives.

The hash also carries :data:`PUBLISHED_FIELD`. While it is there the hash is
Django's whole word on the Variable, and a timestep missing from it has no
Remote asset. Without it (Redis was flushed, or the Variable has not been warmed
yet) Titiler cannot tell "local" from "not told", and asks the callback.

Key:    ``georiva:remote-assets:{org}:{catalog}:{collection}:{variable}``
Fields: ``{time}`` or ``{time}/{reference_time}``, each ``YYYYMMDDTHHMMSS`` UTC
Values: a Remote COG's href, or a Store asset's :func:`store_entry` as JSON

*Django announces a change to the stores it publishes* (#706). Each Titiler
worker opens the published stores ahead of their first tile (``app.warm``), and
a store is kept open under its address and the feed's Pinned locations: a new
store harvest, a re-check that changes a feed's Pinned locations, or an adopted
address leaves a running worker with nothing open under the new key. So
whenever :func:`publish_remote_assets` writes a hash that names a store, or named one
before, its key is said on :data:`STORES_CHANNEL` — every store harvest, then,
changed or not: each step's entry reaches the hash as its asset is saved, before
the harvest publishes the Variable, so the hash cannot say what is new. A worker
that hears an unchanged store reads the hashes and opens nothing.
:func:`publish_all` says :data:`ALL_STORES` once, and :func:`withdraw_variable`
says the key of a hash that named a store. The message is
a nudge, not the news: a worker that hears it reads the hashes again, opens what
it has not, and drops what no hash names any more. A message lost on the way
costs only the warm-up it would have started.

Which assets are Remote is asked of ``core.storage.asset_location``, never
decided here.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from django.db.models import Q

from georiva.core.storage.asset_location import AssetLocation, remote_q, store_q

if TYPE_CHECKING:
    from georiva.core.models.variable import VectorComponents

logger = logging.getLogger(__name__)

REMOTE_ASSETS_KEY_PREFIX = "georiva:remote-assets"

#: Where Django says the stores it publishes have changed (#706). Titiler listens
#: on the same channel (``titiler-app/app/config.py``).
STORES_CHANNEL = "georiva:stores-published"

#: What :data:`STORES_CHANNEL` carries after a whole publish, in place of one hash's key.
ALL_STORES = "*"

#: Marks a hash Django wrote whole. Timestep fields open with a digit, so it cannot be one.
PUBLISHED_FIELD = "published"

_STAMP = "%Y%m%dT%H%M%S"


def timestep_field(time: datetime, reference_time: datetime | None = None) -> str:
    """The hash field naming one timestep. Titiler spells the same field from a
    request's ``time`` and ``reftime`` (``titiler-app/app/dependencies.py``)."""
    field = time.astimezone(UTC).strftime(_STAMP)
    if reference_time is not None:
        field = f"{field}/{reference_time.astimezone(UTC).strftime(_STAMP)}"
    return field


def remote_assets_key(org_slug: str, catalog_slug: str, collection_slug: str, variable_slug: str) -> str:
    return f"{REMOTE_ASSETS_KEY_PREFIX}:{org_slug}:{catalog_slug}:{collection_slug}:{variable_slug}"


def variable_key(variable) -> str:
    from georiva.core.machine_plane import org_slug_of

    collection = variable.collection
    return remote_assets_key(org_slug_of(collection), collection.catalog.slug, collection.slug, variable.slug)


def _published_assets():
    """The rows a tile is drawn from upstream: a Remote COG, or a Store asset.
    A timestep has at most one of either per Variable."""
    from georiva.core.models import Asset

    return Asset.objects.filter((remote_q() & Q(format=Asset.Format.COG)) | store_q())


def store_entry(
    href: str,
    array: str,
    chunk_locations: dict,
    allow_http: bool = False,
    vector: VectorComponents | None = None,
    selection: dict | None = None,
) -> dict:
    """What Titiler is told of a Store asset: the store, the array, where the
    store's data may be followed (ADR 0044 §9, §11), and whether a plain
    ``http`` store may be opened at all (ADR 0042 §9). Titiler reads the same
    keys (``titiler-app/app/store.py``).

    A vector Store asset (ADR 0048) names no array: in its place, ``vector``
    says which two arrays it is computed from and which quantity of them it is
    (a ``VectorComponents``): the paths of its u and v.

    An array with extra axes is read at one value of each, its ``selection``
    (#830): a vector's u and v both at the same one. An entry with none
    carries no such key, as every entry before it."""
    entry = {"store": href}
    if vector is not None:
        entry["vector"] = vector.published()
    else:
        entry["array"] = array
    if selection:
        entry["selection"] = dict(selection)
    entry["chunk_locations"] = dict(chunk_locations or {})
    entry["allow_http"] = bool(allow_http)
    return entry


def _store_value(
    href: str, array: str, access: StoreAccess, vector: VectorComponents | None = None, selection: dict | None = None
) -> str:
    """A Store asset's value in the hash: its :func:`store_entry` as JSON."""
    return json.dumps(store_entry(href, array, access.chunk_locations, access.allow_http, vector, selection))


def _vectors_of(variable_pks) -> dict[int, VectorComponents]:
    """The u and v each of these Variables is computed from, for those that are vectors (ADR 0048)."""
    from georiva.core.models import Variable
    from georiva.core.models.variable import VECTOR_TRANSFORMS

    variable_pks = {pk for pk in variable_pks if pk is not None}
    if not variable_pks:
        return {}
    found = {}
    for variable in Variable.objects.filter(pk__in=variable_pks, transform_type__in=VECTOR_TRANSFORMS):
        if variable.vector_components is not None:
            found[variable.pk] = variable.vector_components
    return found


@dataclass(frozen=True)
class StoreAccess:
    """How a harvest feed lets its Store assets be opened: the Pinned locations
    its store's data may be followed into, and whether plain ``http`` is allowed."""

    chunk_locations: dict
    allow_http: bool


#: What a Store asset whose feed is gone is opened with: nothing pinned, no plain ``http``.
NO_FEED = StoreAccess({}, allow_http=False)


def feed_store_access(feed_pks) -> dict[int, StoreAccess]:
    """How each harvest feed lets its Store assets be opened, by feed.

    Looked up by model label: the feed is a harvest model, and core is not
    built on the harvest app. A feed that is gone is not in the answer, and
    its rows are opened with :data:`NO_FEED`.
    """
    from django.apps import apps

    feed_pks = {pk for pk in feed_pks if pk is not None}
    if not feed_pks:
        return {}
    try:
        feeds = apps.get_model("georivaharvest", "HarvestFeed")
    except LookupError:
        return {}
    rows = feeds.objects.filter(pk__in=feed_pks).values_list("pk", "pinned_chunk_locations", "allow_http")
    return {pk: StoreAccess(dict(pins or {}), bool(allow_http)) for pk, pins, allow_http in rows}


def _values(rows) -> dict[tuple, str]:
    """``(variable, field) → the hash value`` for rows of
    ``(variable_id, time, reference_time, format, href, store_array, harvested_by_id, store_selection)``."""
    rows = [(*row, AssetLocation(row[4], row[3]).is_store) for row in rows]
    access = feed_store_access(row[6] for row in rows if row[8])
    # A Store asset with no array of its own is a vector's: its Variable names two.
    vectors = _vectors_of(row[0] for row in rows if row[8] and not row[5])
    values = {}
    for variable_pk, time, reference_time, _, href, store_array, harvested_by, selection, is_store in rows:
        if is_store:
            vector = vectors.get(variable_pk) if not store_array else None
            href = _store_value(href, store_array, access.get(harvested_by, NO_FEED), vector, selection)
        values[variable_pk, timestep_field(time, reference_time)] = href
    return values


_ROW = (
    "variable_id",
    "item__time",
    "item__reference_time",
    "format",
    "href",
    "store_array",
    "harvested_by_id",
    "store_selection",
)


def remote_source(variable, time: datetime, reference_time: datetime | None = None) -> str | dict | None:
    """What ``variable``'s asset at this timestep is read from upstream: a
    Remote COG's href, a Store asset's :func:`store_entry`, or ``None`` when the
    asset there is local or there is none. Reads the rows; writes nothing."""
    rows = (
        _published_assets()
        .filter(variable=variable, item__time=time, item__reference_time=reference_time)
        .values_list(*_ROW)[:1]
    )
    for value in _values(rows).values():
        return json.loads(value) if _is_store_entry(value) else value
    return None


def publish_remote_assets(variable) -> str | None:
    """Rewrite ``variable``'s hash whole from its rows. Returns the key written,
    or ``None`` if Redis could not be written.

    One switched off has its hash withdrawn instead (#1080). That is asked of the
    database: a harvest holds its Variables from before one was switched off."""
    from georiva.core.models import Variable

    try:
        if not Variable.objects.filter(pk=variable.pk, is_active=True).exists():
            withdraw_variable(variable)
            return None
        key = variable_key(variable)
        values = _values(_published_assets().filter(variable=variable).values_list(*_ROW))
        fields = {field: value for (_, field), value in values.items()}
        before = _replace_hash(key, fields)
        # Whether or not they changed: each step's store entry is written as its
        # asset is saved, before this runs, so the hash cannot say what is new.
        if _stores_named(before) or _stores_named(fields.values()):
            _announce(key)
        return key
    except Exception as e:
        logger.warning("Failed to publish remote assets for variable %s: %s", getattr(variable, "slug", "?"), e)
        return None


def publish_all() -> None:
    """Publish every active Variable's hash and drop the hashes no Variable
    answers to any more. Called wherever the palette cache is warmed whole.

    One query finds every Remote asset on the instance, rather than one per
    Variable: most Variables have none, and still need their (empty) hash so
    Titiler knows it has been told.
    """
    from georiva.core.models import Variable

    from .palette_cache import prune_stale_keys

    hrefs: dict[int, dict[str, str]] = {}
    rows = _published_assets().filter(variable__is_active=True).values_list(*_ROW)
    for (variable_pk, field), value in _values(rows.iterator()).items():
        hrefs.setdefault(variable_pk, {})[field] = value

    live_keys = set()
    for variable in Variable.objects.filter(is_active=True).select_related("collection__catalog__organisation"):
        try:
            key = variable_key(variable)
            _replace_hash(key, hrefs.get(variable.pk, {}), read_before=False)  # announced once, below
            live_keys.add(key)
        except Exception as e:
            logger.warning("Failed to publish remote assets for variable %s: %s", variable.slug, e)

    pruned = prune_stale_keys(live_keys, prefix=REMOTE_ASSETS_KEY_PREFIX)
    _announce(ALL_STORES)
    logger.info(
        "Published remote assets for %d variables (%d with any), pruned %d stale key(s)",
        len(live_keys),
        len(hrefs),
        pruned,
    )


def _replace_hash(key: str, fields: dict[str, str] | None, *, read_before: bool = True) -> list:
    """Replace the hash at ``key`` with ``fields``, marked published whole, or
    drop it for ``None``. Returns the values it held, if ``read_before``. In one
    transaction, so a reader sees the old hash or the new one and never a
    half-filled one that claims to be whole."""
    from django_redis import get_redis_connection

    pipeline = get_redis_connection("default").pipeline(transaction=True)
    if read_before:
        pipeline.hvals(key)
    pipeline.delete(key)
    if fields is not None:
        pipeline.hset(key, mapping={**fields, PUBLISHED_FIELD: "1"})
    done = pipeline.execute()
    return done[0] if read_before else []


def _stores_named(values) -> set[str]:
    """The Store asset entries among a hash's values, read back (bytes) or about to be written (str)."""
    return {value.decode() if isinstance(value, bytes) else value for value in values if _is_store_entry(value)}


def _is_store_entry(value: str | bytes) -> bool:
    """Whether a hash value is a Store asset's :func:`store_entry`, read back
    (bytes) or about to be written (str), rather than a Remote COG's href: an
    entry is a JSON object, and an href opens with its scheme. Titiler tells
    them apart the same way (``app.store.is_store_entry``)."""
    return (value.decode() if isinstance(value, bytes) else value).startswith("{")


def _announce(about: str) -> None:
    """Say on :data:`STORES_CHANNEL` that the stores published under ``about`` changed. Best-effort."""
    from django_redis import get_redis_connection

    try:
        get_redis_connection("default").publish(STORES_CHANNEL, about)
    except Exception as e:
        logger.warning("Failed to announce the stores published under %s: %s", about, e)


def withdraw_variable(variable) -> None:
    """Drop ``variable``'s hash, once deleted or switched off. Best-effort, like ``palette_cache.prune_variable``."""
    try:
        key = variable_key(variable)
        if _stores_named(_replace_hash(key, None)):
            _announce(key)
    except Exception as e:
        logger.warning("Failed to withdraw remote assets for variable %s: %s", getattr(variable, "slug", "?"), e)


def publish_asset(asset) -> None:
    """Bring one saved asset's timestep up to date in its Variable's hash.

    A Remote COG or a Store asset is written. A harvested COG that is no longer
    Remote was Materialized (ADR 0042 §8), and its timestep is withdrawn so
    tiles read the local copy. Any other asset was never in the hash and costs
    no Redis call.
    """
    from georiva.core.models import Asset

    location = asset.location
    if location.is_store:
        access = feed_store_access([asset.harvested_by_id]).get(asset.harvested_by_id, NO_FEED)
        _write_timestep(
            asset, _store_value(asset.href, asset.store_array, access, asset.store_vector, asset.store_selection)
        )
    elif asset.format != Asset.Format.COG:
        return
    elif location.is_remote:
        _write_timestep(asset, asset.href)
    elif asset.harvested_by_id is not None:
        _write_timestep(asset, None)


def withdraw_asset(asset) -> None:
    """Drop one deleted Remote asset's timestep from its Variable's hash."""
    from georiva.core.models import Asset

    location = asset.location
    if location.is_store or (asset.format == Asset.Format.COG and location.is_remote):
        _write_timestep(asset, None)


def _write_timestep(asset, href: str | None) -> None:
    from django_redis import get_redis_connection

    try:
        # Mid-cascade the item or variable may already be gone; then there is
        # no key to name, and the next whole publish or sweep settles it.
        item = asset.item
        if not asset.variable.is_active:
            return  # it has no hash; switching it back on writes one whole
        key = variable_key(asset.variable)
        field = timestep_field(item.time, item.reference_time)
        redis_conn = get_redis_connection("default")
        if href is None:
            redis_conn.hdel(key, field)
        else:
            redis_conn.hset(key, field, href)
    except Exception as e:
        logger.warning("Failed to update the remote asset hash for asset %s: %s", getattr(asset, "pk", "?"), e)
