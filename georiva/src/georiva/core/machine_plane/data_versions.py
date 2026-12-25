"""Which data each timestep holds, for the tile server to notice a change (#1080).

A COG is rewritten at the same key when its data is corrected (ADR 0032), and a
Remote one may be replaced at the same URL. Titiler reads both through GDAL,
which answers from memory once it has opened an address, and it cannot tell the
address holds other bytes now. So Django says so: one Redis hash per Variable,
timestep → :func:`~.addresses.data_version_token` of the asset drawn there.

Titiler reads the field before it opens a COG and drops what GDAL remembers when
the version is not the one it last read (``titiler-app/app/freshness.py``). A
preview or texture is ``immutable`` only where the version in its URL's ``v=``
is the one published. A missing field is no word: the COG is read afresh each
time and its pictures are kept by no cache. So a version that did not reach
Redis costs speed, and never draws old data as new.

**When it is written.** :class:`Rewrite` puts :data:`BEING_REWRITTEN` in place of
the version before a COG's bytes are overwritten; the new version follows once
the row that records them has committed. In between there is no version a URL can
name, so a picture part old and part new is kept nowhere. The mark goes back to
the version it replaced where storage refused the bytes. Otherwise the row may say
less than storage holds (no answer to the write, a row rolled back after it), so the
mark stays, whole publishes included, until a write of that timestep is recorded.

A row written by a queryset ``update`` sends no signal: whoever does that
publishes the Variable (a harvest does, at its end).

Key:    ``georiva:data-versions:{org}:{catalog}:{collection}:{variable}``
Fields: as in ``remote_assets``, and :data:`WHOLE_FIELD` in a hash written whole
"""

import logging
from functools import partial

from django.db import transaction
from redis.exceptions import WatchError

from georiva.core.storage.asset_location import drawable_q

from .addresses import data_version_token, org_slug_of
from .remote_assets import publish_remote_assets, timestep_field

logger = logging.getLogger(__name__)

DATA_VERSIONS_KEY_PREFIX = "georiva:data-versions"

#: In place of a version while the COG is being rewritten. No token spells it.
BEING_REWRITTEN = "rewriting"
_MARK = BEING_REWRITTEN.encode()

#: Marks a hash holding every timestep of its Variable. Timestep fields open with a digit.
WHOLE_FIELD = "whole"

#: Times a whole publish starts again because a timestep changed under it.
_ATTEMPTS = 5


def data_versions_key(org_slug: str, catalog_slug: str, collection_slug: str, variable_slug: str) -> str:
    return f"{DATA_VERSIONS_KEY_PREFIX}:{org_slug}:{catalog_slug}:{collection_slug}:{variable_slug}"


def _key(collection, variable) -> str:
    return data_versions_key(org_slug_of(collection), collection.catalog.slug, collection.slug, variable.slug)


def _redis():
    from django_redis import get_redis_connection

    return get_redis_connection("default")


def publish_data_versions(variable, *, if_missing: bool = False) -> str | None:
    """Write the versions of all of ``variable``'s timesteps from their rows. One marked as being rewritten
    keeps its mark. Returns the key, or ``None`` if they could not be written. ``if_missing`` leaves a hash
    already whole as it is: enough where only the Variable's address may have changed."""
    try:
        key = _key(variable.collection, variable)
        redis = _redis()
        if if_missing and redis.hexists(key, WHOLE_FIELD):
            return key
        with redis.pipeline(transaction=True) as pipeline:
            for _ in range(_ATTEMPTS):
                # Watched before the rows are read: a version published meanwhile is newer than they are.
                pipeline.watch(key)
                marked = {field.decode() for field, value in pipeline.hgetall(key).items() if value == _MARK}
                fields = _versions(variable)
                fields |= dict.fromkeys(marked & fields.keys(), BEING_REWRITTEN)
                pipeline.multi()
                pipeline.delete(key)
                pipeline.hset(key, mapping={**fields, WHOLE_FIELD: "1"})
                try:
                    pipeline.execute()
                    return key
                except WatchError:
                    continue
        # Written to all the while: the hash stands as those writes left it, and the next whole publish settles it.
        logger.warning("Data versions of variable %s kept changing and were not published whole", variable.slug)
    except Exception as e:
        logger.warning("Failed to publish data versions of variable %s: %s", getattr(variable, "slug", "?"), e)
    return None


def publish_drawn_assets(variable, *, versions_if_missing: bool = False) -> None:
    """Tell Titiler everything it draws ``variable``'s assets by: where its Remote ones are
    (``remote_assets``), then which data each timestep holds. Where no Asset row has changed,
    ``versions_if_missing`` spares reading them all for their versions."""
    publish_remote_assets(variable)
    publish_data_versions(variable, if_missing=versions_if_missing)


def _versions(variable) -> dict[str, str]:
    from georiva.core.models import Asset

    rows = Asset.objects.filter(drawable_q(), variable=variable).values_list(
        "item__time", "item__reference_time", "modified", "checksum"
    )
    return {timestep_field(time, run): data_version_token(modified, checksum) for time, run, modified, checksum in rows}


def publish_all() -> None:
    """Publish every active Variable's versions, and drop the hashes no Variable answers to.

    A query for each Variable, not one for all: a version changed meanwhile is
    then missed for no longer than its own Variable is read."""
    from georiva.core.models import Variable

    from .palette_cache import prune_stale_keys

    variables = Variable.objects.filter(is_active=True).select_related("collection__catalog__organisation")
    live_keys = set()
    for variable in variables:
        publish_data_versions(variable)
        live_keys.add(_key(variable.collection, variable))
    prune_stale_keys(live_keys, prefix=DATA_VERSIONS_KEY_PREFIX)


def withdraw_variable(variable) -> None:
    """Drop ``variable``'s versions, for its deletion."""
    try:
        _redis().delete(_key(variable.collection, variable))
    except Exception as e:
        logger.warning("Failed to withdraw data versions of variable %s: %s", getattr(variable, "slug", "?"), e)


class Rewrite:
    """The overwriting of the bytes drawn for ``variable`` at ``item``: :meth:`begin` says that they are about to
    change, before the first of them does. Its caller records the asset afterwards, and :func:`publish_asset`
    then says the new version."""

    def __init__(self, item, variable):
        self._item, self._variable = item, variable
        #: What the mark took the place of. Until it is known, there is nothing to go back to.
        self._before: bytes | None = _MARK

    def begin(self) -> None:
        try:
            with _redis().pipeline(transaction=True) as pipeline:
                pipeline.hget(*self._place)
                pipeline.hset(*self._place, BEING_REWRITTEN)
                self._before, _ = pipeline.execute()
        except Exception as e:
            logger.warning("Failed to mark %s of item %s as being rewritten: %s", self._variable.slug, self._item.pk, e)

    def nothing_was_stored(self) -> None:
        """Put back what the mark replaced: the bytes are surely those there before. Nothing is done where that
        was a mark too, for an earlier write is still in doubt, or where another write has said its version since."""
        if self._before == _MARK:
            return
        try:
            key, field = self._place
            with _redis().pipeline(transaction=True) as pipeline:
                pipeline.watch(key)
                if pipeline.hget(key, field) != _MARK:
                    return
                pipeline.multi()
                if self._before is None:
                    pipeline.hdel(key, field)
                else:
                    pipeline.hset(key, field, self._before)
                pipeline.execute()
        except Exception as e:  # the mark stays, which is slow and right
            logger.warning("Failed to unmark %s of item %s: %s", self._variable.slug, self._item.pk, e)

    @property
    def _place(self) -> tuple[str, str]:
        item = self._item
        return _key(item.collection, self._variable), timestep_field(item.time, item.reference_time)


def publish_asset(asset_pk: int) -> None:
    """Publish the version an asset's row gives its timestep, as it stands now."""
    try:
        if row := _row(asset_pk):
            key, field, version = row
            _redis().hset(key, field, version)
    except Exception as e:
        logger.warning("Failed to publish the data version of asset %s: %s", asset_pk, e)


def publish_asset_on_commit(asset) -> None:
    """:func:`publish_asset` once the current transaction commits: no URL names the version before."""
    if asset.is_drawable:
        transaction.on_commit(partial(publish_asset, asset.pk), robust=True)


def withdraw_asset_on_commit(asset) -> None:
    """Drop the version of an asset about to be deleted, once it is. Called while its row is still there."""
    try:
        row = _row(asset.pk) if asset.is_drawable else None
    except Exception as e:
        logger.warning("Failed to read the data version of asset %s: %s", asset.pk, e)
        return
    if row:
        transaction.on_commit(partial(_drop, *row[:2]), robust=True)


def _drop(key: str, field: str) -> None:
    try:
        _redis().hdel(key, field)
    except Exception as e:
        logger.warning("Failed to withdraw a data version from %s: %s", key, e)


def _row(asset_pk: int) -> tuple[str, str, str] | None:
    """An asset's key, field and version, read in one query."""
    from georiva.core.models import Asset

    row = (
        Asset.objects.filter(drawable_q(), pk=asset_pk)
        .values_list(
            "variable__collection__catalog__organisation__slug",
            "variable__collection__catalog__slug",
            "variable__collection__slug",
            "variable__slug",
            "item__time",
            "item__reference_time",
            "modified",
            "checksum",
        )
        .first()
    )
    if row is None:
        return None
    *slugs, time, run, modified, checksum = row
    return data_versions_key(*slugs), timestep_field(time, run), data_version_token(modified, checksum)
