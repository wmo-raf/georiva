import logging
from datetime import timedelta

from georiva.config.celery import app
from georiva.events.tasks import EntryTask, ReadSideTask
from georiva.utils.periodic import PeriodicSpec, register_periodic_tasks

logger = logging.getLogger(__name__)


@app.task(
    name="georiva.analysis.zonal_stats.tasks.compute_boundary_zonal_stats",
    base=ReadSideTask,
    bind=True,
    max_retries=3,
    acks_late=True,
    # Deferrable bookkeeping: an ingested COG is already servable without its
    # zonal statistics — tiles, STAC and EDR all answer without them — and one
    # large fetch fans this out per asset.  Keeping it off georiva-ingestion
    # stops that fan-out delaying the next file to be extracted (#398).
    # Idempotent — persist_stats upserts on its unique constraint — so it is
    # safe on a multi-slot worker.  A dropped run is re-issued by
    # sweep_missing_boundary_stats (#402) and, for a harvested asset of any
    # age, by the next harvest of its feed (#716).
    queue="georiva-bookkeeping",
)
def compute_boundary_zonal_stats(self, asset_id: int, overwrite: bool = False, asked: bool = False) -> None:
    """
    Compute and persist zonal statistics for one COG Asset.

    Nothing is computed for a collection that no longer computes them as data
    arrives, so switching it empties what it had queued. ``asked`` computes all
    the same: someone named the collection (the ``compute_boundary_stats`` command).
    Nothing is computed, asked or not, for a variable whose area map is off.

    The work is ``service.compute_asset_stats``: the COG is opened by range
    where it lives, our bucket or upstream (ADR 0043 §7), and an asset whose
    rows are up to date is left alone unless ``overwrite``, so a duplicate run
    costs two counts.

    Retries up to 3 times on transient failures (network, MinIO or upstream timeout). A local COG that is
    missing, or that storage serves and still cannot be read, is not retried.
    """
    from django.db import IntegrityError, InterfaceError, OperationalError
    from rasterio.errors import RasterioError

    from georiva.core.models import Asset, Item

    try:
        asset = Asset.objects.select_related(
            "item",
            "item__collection",
            "item__collection__catalog",
            "variable",
        ).get(pk=asset_id, format=Asset.Format.COG)
    except Asset.DoesNotExist:
        logger.warning(
            "compute_boundary_zonal_stats: asset %d not found or not COG",
            asset_id,
        )
        return

    if not asset.variable.has_area_map:
        logger.info("compute_boundary_zonal_stats: asset %d — its variable's area map is off", asset_id)
        return

    if not asked and not asset.item.collection.computes_area_statistics_on_arrival:
        logger.info("compute_boundary_zonal_stats: asset %d — not computed as data arrives any more", asset_id)
        return

    try:
        # Opening is reading now (by range, ADR 0043 §7), so an unopenable COG
        # surfaces here as a RasterioError and takes the not-computable path
        # below — unless the error is I/O and the COG is Remote, or local in
        # storage that is away (_compute_when_served): those are retried like
        # any I/O failure on the way. The Item's FK is checked at commit
        # (Django's are DEFERRABLE INITIALLY DEFERRED), inside this call.
        counts = _compute_when_served(asset, overwrite=overwrite)
    except IntegrityError:
        if Item.objects.filter(pk=asset.item_id).exists():
            raise
        # Retention or a re-ingest removed the Item while this task waited:
        # there is nothing left to describe, so the task is done, not failed.
        logger.info(
            "compute_boundary_zonal_stats: item %d of asset %d is gone — nothing to write",
            asset.item_id,
            asset_id,
        )
        return
    except RasterioError as exc:
        if asset.location.is_remote and isinstance(exc, OSError):
            # An Upstream that does not answer — a 5xx, a timeout — is not a bad
            # COG: the read is retried under the same bound as a MinIO hiccup.
            # Nothing here wrote a catalog row, so a failure changes none (#639).
            logger.warning(
                "compute_boundary_zonal_stats: upstream read of asset %d failed (will retry): %s",
                asset_id,
                exc,
            )
            raise self.retry(exc=exc) from exc
        # A missing or unreadable COG fails the same way every time — retrying only burns
        # the budget.  The sweep re-issues it, and it surfaces in the log.
        logger.exception("compute_boundary_zonal_stats: asset %d is not computable", asset_id)
        raise
    except (OSError, OperationalError, InterfaceError) as exc:
        # Transient: a DB blip, or an I/O hiccup reading MinIO or upstream.  Once retries are exhausted
        # sweep_missing_boundary_stats picks the asset up.
        logger.warning("compute_boundary_zonal_stats: asset %d failed (will retry): %s", asset_id, exc)
        raise self.retry(exc=exc) from exc

    if not counts:
        logger.debug(
            "compute_boundary_zonal_stats: asset %d — %s",
            asset_id,
            "up to date" if counts is None else "no boundaries at its collection's levels",
        )
        return

    for level, count in counts.items():
        logger.info(
            "compute_boundary_zonal_stats: %d row(s) at level %d for asset %d",
            count,
            level,
            asset_id,
        )


def _compute_when_served(asset, *, overwrite: bool, again: bool = False) -> dict[int, int] | None:
    """
    ``service.compute_asset_stats``, raising an ``OSError`` that is no ``RasterioError`` when a local COG
    could not be read because storage does not serve it (#1082).

    GDAL says the same of a file it could not fetch as of one it cannot decode, so storage itself is asked
    for every byte of it. Once it has served them the COG is read ``again``, as the outage may have just ended:
    a second failure is the file's if storage still serves it. One that is not in storage fails as it did.
    """
    from rasterio.errors import RasterioError

    from .service import compute_asset_stats

    try:
        return compute_asset_stats(asset, overwrite=overwrite)
    except RasterioError as exc:
        if asset.location.is_remote or not isinstance(exc, OSError) or not _is_served(asset) or again:
            raise
    return _compute_when_served(asset, overwrite=overwrite, again=True)


def _is_served(asset) -> bool:
    """Whether storage has ``asset``'s object and serves every byte of it. Raises an ``OSError`` when it
    does not answer."""
    try:
        if not asset.location.is_stored():
            return False
        asset.location.fetch()
    except FileNotFoundError:  # deleted since it was asked about
        return False
    except Exception as away:  # botocore's own errors are not OSErrors
        raise OSError(f"storage does not serve {asset.href}: {away}") from away
    return True


def loaded_levels(collection) -> list[int]:
    """
    The boundary levels ``collection`` computes that have boundaries loaded:
    the only ones a run of ``compute_boundary_zonal_stats`` can write a row at.
    """
    from adminboundarymanager.models import AdminBoundary

    levels = getattr(collection, "boundary_stats_levels", None)
    if not levels:
        return []
    return sorted(set(AdminBoundary.objects.filter(level__in=levels).values_list("level", flat=True)))


def computes_on_arrival(collection) -> bool:
    """
    Whether a COG saved in ``collection`` is to have its statistics computed
    now: the collection computes them as data arrives (ADR 0065), and
    boundaries of one of its levels are loaded, without which a run could write
    no row. Asked once by a writer before it enqueues; whether the COG's
    variable has an area map is its own to ask (``Variable.has_area_map``).
    """
    from adminboundarymanager.models import AdminBoundary

    if not collection.computes_area_statistics_on_arrival:
        return False
    levels = collection.boundary_stats_levels
    return bool(levels) and AdminBoundary.objects.filter(level__in=levels).exists()


def enqueue_boundary_stats(asset_id: int) -> None:
    """
    Enqueue ``compute_boundary_zonal_stats`` for one asset once the caller's
    writes commit, having asked :func:`computes_on_arrival` and its variable's
    ``has_area_map`` first. Used by
    the after-save hook of a materialized COG (#715) and, through
    :func:`enqueue_harvested_boundary_stats`, by a harvest of Remote assets
    (#639); a worker that ran before the commit would not find the asset.

    Enqueue failure is logged, never raised: the writer must not fail over
    bookkeeping. A dropped run is re-issued by ``sweep_missing_boundary_stats``
    within its recency window, and for a harvested asset by the next harvest
    (:func:`enqueue_lost_boundary_stats`), however old.
    """
    from django.db import transaction

    def dispatch():
        try:
            compute_boundary_zonal_stats.delay(asset_id)
        except Exception as exc:
            logger.warning("enqueue_boundary_stats: enqueue failed for asset %d: %s", asset_id, exc)

    transaction.on_commit(dispatch)


#: How long a harvest leaves an asset it enqueued before its recovery may
#: enqueue it again (#716): long enough for a deep bookkeeping backlog to drain,
#: short enough that a lost run is not lost for long. An upstream file that is
#: dead for good costs its bounded retries once per period, not once per harvest.
HARVEST_STATS_CLAIM = timedelta(hours=6)

#: How many missing assets one recovery reads, newest first, looking for unclaimed
#: ones to enqueue. The database is asked for at most this many — its cursors are
#: not server-side behind PgBouncer — so more claimed ones than this, say a whole
#: dead upstream, can hold the older ones back until their claims lapse.
HARVEST_RECOVERY_SCAN = 5000


def harvest_claim_key(asset_id: int) -> str:
    """The cache key a harvest claims an asset under. Its own, not the sweep's:
    a harvest's claim must not hold the sweep back from a recent asset."""
    return f"zonal-stats-harvest-claim:{asset_id}"


def enqueue_harvested_boundary_stats(asset_id: int) -> None:
    """
    Enqueue the statistics of a Remote asset a harvest has just created or
    re-synced, claiming it for ``HARVEST_STATS_CLAIM`` — afresh, though a claim
    is there: the asset was just written. The claim keeps the harvest's own
    recovery from taking a run still waiting in the queue for a lost one. It is
    taken before the commit, so a write that rolls back holds an asset no
    longer there, harmlessly, for one claim period.
    """
    _hold_claim(harvest_claim_key(asset_id), HARVEST_STATS_CLAIM)
    enqueue_boundary_stats(asset_id)


def enqueue_lost_boundary_stats(collection, assets, *, window) -> int:
    """
    Enqueue again the assets of ``assets`` with no ``BoundaryZonalStats`` row at
    one of ``collection``'s loaded levels — a run that was lost: never enqueued,
    dropped by the broker, or out of retries (#716). Returns how many.

    A row computed before its asset was last written counts as no row: a
    re-sync whose own run was lost left the old bytes' statistics (#717).

    For a harvest, which calls it with the Remote COGs of its Jurisdiction in
    its ``window`` (``(start, end)``, either end open), so the work is bounded
    by the window and not by an item's age: a harvested archive is mostly past
    the sweep's reach. An asset claimed within ``HARVEST_STATS_CLAIM`` is
    skipped, and at most ``MISSING_STATS_BATCH`` are enqueued per call, so a
    deep backlog drains over several harvests. One that :func:`_owed` leaves
    out is owed nothing.
    """
    levels = loaded_levels(collection)
    if not levels:
        return 0

    start, end = window
    missing = _missing_a_level(_owed(collection, assets), levels, since=start, until=end, newer_than_asset=True)
    sent = 0
    for asset_id in missing.order_by("-item__time", "pk").values_list("pk", flat=True)[:HARVEST_RECOVERY_SCAN]:
        if sent >= MISSING_STATS_BATCH:
            break
        if not _try_claim(harvest_claim_key(asset_id), HARVEST_STATS_CLAIM):
            continue
        enqueue_boundary_stats(asset_id)
        sent += 1
    if sent:
        logger.info("enqueue_lost_boundary_stats: re-enqueued %d run(s) for collection %s", sent, collection.slug)
    return sent


def _owed(collection, assets):
    """
    The assets of ``assets`` whose statistics ``collection`` was to compute as
    they were saved: those of a variable with an area map, written since the
    collection last switched to that and since the variable's area map was last
    turned on. Older ones are computed when viewed, or by the command, so
    neither starts a backfill (ADR 0065 §4).
    """
    from django.db.models import F, Q

    assets = assets.filter(
        Q(variable__area_map_since=None) | Q(modified__gte=F("variable__area_map_since")),
        variable__has_area_map=True,
    )
    since = collection.boundary_stats_on_arrival_since
    return assets if since is None else assets.filter(modified__gte=since)


def _missing_a_level(assets, levels, *, since=None, until=None, newer_than_asset=False):
    """
    The assets of ``assets`` missing a ``BoundaryZonalStats`` row at any of
    ``levels`` — a run that died between levels leaves the earlier ones
    written — or computed before boundaries were last loaded at one, which leaves
    a country without rows beside others that have theirs (#1074).

    Both are one question, whether the asset has a row for the boundary loaded
    last at the level: a run writes a row for every boundary loaded, all or none,
    and a load only ever adds rows with higher ids. ``since`` and ``until`` bound the rows' ``time`` (an item's), which
    keeps the hypertable scan to the chunks that can hold them.

    With ``newer_than_asset``, a row counts only if it was written since its
    asset last was: an older one is the statistics of bytes the asset no
    longer points at (#717). Only a Remote asset is rewritten in place without
    its statistics following through a save, so only a harvest asks this.

    "Last written" is ``Asset.modified``: a harvest's re-sync, and any other
    save of the row — an admin saving its item re-saves it — which costs one
    needless recompute, under the caller's claim. A row carries the
    ``modified`` of the asset it was computed from (``persist_stats``), so a
    run overtaken by a re-sync leaves rows that are older than the asset.
    """
    from adminboundarymanager.models import AdminBoundary
    from django.db.models import Exists, Max, OuterRef, Q

    from .models import BoundaryZonalStats

    last_loaded = AdminBoundary.objects.filter(level__in=levels).values("level").annotate(last=Max("pk"))

    # A row's time is its item's (persist_stats): matching it lets the unique
    # index, which leads with time, answer each probe in one chunk.
    rows = BoundaryZonalStats.objects.filter(
        time=OuterRef("item__time"), item=OuterRef("item"), variable=OuterRef("variable")
    )
    if since is not None:
        rows = rows.filter(time__gte=since)
    if until is not None:
        rows = rows.filter(time__lte=until)
    if newer_than_asset:
        rows = rows.filter(modified__gte=OuterRef("modified"))

    missing = Q(pk__in=[])
    for boundary in last_loaded.order_by("level").values_list("last", flat=True):
        missing |= Q(pk__in=assets.exclude(Exists(rows.filter(boundary=boundary))).values("pk"))
    return assets.filter(missing)


@app.task(
    name="georiva.analysis.zonal_stats.tasks.sweep_stale_boundary_stats",
    base=EntryTask,
    queue="georiva-default",
)
def sweep_stale_boundary_stats() -> None:
    """
    Periodic cleanup for forecast boundary stats.

    Deletes the stats of the Items the Collection's forecast retention does not
    keep (``core.retention.retained_items_q``), the rule the Items are pruned by, in the
    Collections it prunes. A harvested Collection's Items go with their harvest (ADR 0042
    §14), and their stats with them.

    Runs every 5 minutes via django-celery-beat.
    """
    from django.utils import timezone

    from georiva.core.retention import prunable_collections, retained_items_q

    from .models import BoundaryZonalStats

    now = timezone.now()
    pruned = 0

    for collection in prunable_collections():
        kept = retained_items_q(collection, now, prefix="item__")
        if kept is None:
            continue
        deleted, _ = BoundaryZonalStats.objects.filter(item__collection=collection).exclude(kept).delete()
        pruned += deleted

    if pruned:
        logger.info("sweep_stale_boundary_stats: pruned %d stale row(s)", pruned)


#: How far back the recovery sweep looks.  Bounds the NOT EXISTS scan.  A
#: harvested asset older than this is recovered by its feed's next harvest
#: (``enqueue_lost_boundary_stats``, #716); any other older gap is the
#: ``compute_boundary_stats`` command's.
MISSING_STATS_WINDOW = timedelta(days=7)

#: An asset younger than this still has its own after-save run in flight.
MISSING_STATS_GRACE = timedelta(minutes=15)

#: How long a re-dispatched asset is left alone before the sweep may queue it again.
MISSING_STATS_CLAIM = timedelta(minutes=30)

#: Dispatch ceiling per pass, so a large outage drains over several passes
#: instead of flooding georiva-bookkeeping at once.
MISSING_STATS_BATCH = 500


def bookkeeping_backlog() -> int | None:
    """How many messages wait on ``georiva-bookkeeping``; None when the broker does not say."""
    try:
        with app.connection_for_read() as connection:
            return connection.default_channel.client.llen(compute_boundary_zonal_stats.queue)
    except Exception as exc:
        logger.warning("bookkeeping_backlog: could not read the queue's length: %s", exc)
        return None


@app.task(
    name="georiva.analysis.zonal_stats.tasks.sweep_missing_boundary_stats",
    base=EntryTask,
    queue="georiva-default",
)
def sweep_missing_boundary_stats() -> None:
    """
    Recovery for a dropped ``compute_boundary_zonal_stats`` run (#402).

    The absence of ``BoundaryZonalStats`` rows for a COG asset is the signal:
    any asset in the recency window, past the grace period, with no row at one
    of its collection's configured levels, or none for the boundaries last loaded
    there (``_missing_a_level``), is re-dispatched, where the collection
    computes them as data arrives (ADR 0065) and has since the asset was written
    (``_owed``, which a variable's own switch is part of).  Every boundary gets
    a row (all-None when nothing intersects), so a finished run never looks
    missing.  ``persist_stats`` upserts, so a redundant run is harmless; a
    per-asset cache claim still keeps a backed-up queue from receiving the same
    asset on every pass.

    Retention comes from ``retained_items_q``, the rule the pruner deletes by, where core
    prunes at all (``is_prunable``): every item a harvested collection holds is owed its rows.

    A pass does nothing while more than ``GEORIVA_ZONAL_STATS_SWEEP_MAX_BACKLOG``
    messages wait on ``georiva-bookkeeping``: what looks missing is most likely
    in there already, and a backlog that outlives the claims would be handed the
    same assets again. A length that cannot be read does not stop it.

    Only the last ``MISSING_STATS_WINDOW`` of items is looked at. A harvested
    asset older than that is recovered by its feed's next harvest
    (``enqueue_lost_boundary_stats``, #716), under a claim of its own, so
    neither recovery holds the other back. What a boundary load deletes is
    computed again by ``restore_boundary_stats``, whatever its age.

    Runs every 5 minutes via django-celery-beat.
    """
    from django.conf import settings
    from django.utils import timezone

    from georiva.core.models import Collection

    backlog = bookkeeping_backlog()
    if backlog is not None and backlog > settings.GEORIVA_ZONAL_STATS_SWEEP_MAX_BACKLOG:
        logger.info("sweep_missing_boundary_stats: %d message(s) waiting already — nothing dispatched", backlog)
        return

    now = timezone.now()
    since = now - MISSING_STATS_WINDOW
    settled = now - MISSING_STATS_GRACE
    dispatched = 0

    # Only these are owed rows: elsewhere a missing row means nothing was asked for (ADR 0065 §9).
    collections = Collection.objects.filter(
        is_active=True, boundary_stats_timing=Collection.BoundaryStatsTiming.ON_ARRIVAL
    )

    for collection in collections:
        if dispatched >= MISSING_STATS_BATCH:
            break

        # Levels with no boundaries loaded can never produce a row; without
        # this every pass would re-dispatch the same futile runs.
        levels = loaded_levels(collection)
        if not levels:
            continue

        assets = _recoverable(collection, levels, now, since=since).filter(created__lte=settled)

        room = MISSING_STATS_BATCH - dispatched
        for asset_id in assets.order_by("-item__time", "pk").values_list("pk", flat=True)[:room]:
            if not _claim_redispatch(asset_id):
                continue
            try:
                compute_boundary_zonal_stats.delay(asset_id)
                dispatched += 1
            except Exception as exc:
                logger.warning("sweep_missing_boundary_stats: enqueue failed for asset %d: %s", asset_id, exc)

    if dispatched:
        logger.info("sweep_missing_boundary_stats: re-dispatched %d run(s)", dispatched)


def _recoverable(collection, levels, now, *, since=None):
    """The COGs of ``collection`` that are owed statistics (:func:`_owed`), are kept by its
    forecast retention, and miss a row at one of ``levels``; of items from ``since`` on, if given."""
    from georiva.core.models import Asset
    from georiva.core.retention import is_prunable, retained_items_q

    # COGs only, which leaves Store assets out: theirs are computed only when
    # someone views them (ADR 0065 §12).
    assets = Asset.objects.filter(item__collection=collection, format=Asset.Format.COG)
    if since is not None:
        assets = assets.filter(item__time__gte=since)
    assets = _missing_a_level(_owed(collection, assets), levels, since=since)

    kept = retained_items_q(collection, now, prefix="item__") if is_prunable(collection) else None
    return assets if kept is None else assets.filter(kept)


#: How long ``restore_boundary_stats`` waits between batches, and for a deep queue to drain.
RESTORE_PAUSE = timedelta(minutes=5)


def enqueue_restore(levels: list[int]) -> None:
    """
    Once this commits, start computing again the statistics a boundary load
    deleted at ``levels``: replacing a country's boundaries takes their rows with
    them. An enqueue that fails is logged: the load must not fail over
    bookkeeping, and the ``compute_boundary_stats`` command does the same.
    """
    from django.db import transaction

    if not levels:
        return

    def dispatch():
        try:
            restore_boundary_stats.delay(levels)
        except Exception as exc:
            logger.warning("enqueue_restore: levels %s could not be enqueued: %s", levels, exc)

    transaction.on_commit(dispatch)


@app.task(
    name="georiva.analysis.zonal_stats.tasks.restore_boundary_stats",
    base=EntryTask,
    queue="georiva-default",
)
def restore_boundary_stats(levels: list[int], before: int | None = None) -> None:
    """
    Dispatch, newest first, every COG owed statistics at ``levels`` that has
    none for the boundaries loaded there now, however old (#1074): the sweep
    looks at the last ``MISSING_STATS_WINDOW`` only. Who is owed them is the
    sweep's rule, so a collection that computes on view is left to its viewers
    and nothing older than a switch to *on arrival* is backfilled.

    One batch of ``MISSING_STATS_BATCH`` a pass, then the task queues itself
    again from the asset it reached (``before``), so an archive does not flood
    ``georiva-bookkeeping``; while more than ``GEORIVA_ZONAL_STATS_SWEEP_MAX_BACKLOG``
    messages wait there it only waits. It goes through the archive once: an
    asset that cannot be computed is not tried for ever.
    """
    from django.conf import settings
    from django.utils import timezone

    from georiva.core.models import Collection

    backlog = bookkeeping_backlog()
    if backlog is not None and backlog > settings.GEORIVA_ZONAL_STATS_SWEEP_MAX_BACKLOG:
        restore_boundary_stats.apply_async((levels, before), countdown=RESTORE_PAUSE.total_seconds())
        return

    found = []
    for collection in Collection.objects.filter(
        is_active=True, boundary_stats_timing=Collection.BoundaryStatsTiming.ON_ARRIVAL
    ):
        replaced = [level for level in loaded_levels(collection) if level in levels]
        if not replaced:
            continue
        assets = _recoverable(collection, replaced, timezone.now())
        if before is not None:
            assets = assets.filter(pk__lt=before)
        found += assets.order_by("-pk").values_list("pk", flat=True)[:MISSING_STATS_BATCH]

    batch = sorted(found, reverse=True)[:MISSING_STATS_BATCH]
    for asset_id in batch:
        # The sweep's claim: one it has just dispatched is in the queue already.
        if _claim_redispatch(asset_id):
            compute_boundary_zonal_stats.delay(asset_id)
    if batch:
        logger.info("restore_boundary_stats: %d asset(s) at level(s) %s", len(batch), levels)
    if len(batch) == MISSING_STATS_BATCH:
        restore_boundary_stats.apply_async((levels, batch[-1]), countdown=RESTORE_PAUSE.total_seconds())


def redispatch_claim_key(asset_id: int | str) -> str:
    """The cache key the sweep claims a re-dispatched asset under."""
    return f"zonal-stats-redispatch:{asset_id}"


def _claim_redispatch(asset_id: int) -> bool:
    """
    True if no sweep has re-dispatched this asset within ``MISSING_STATS_CLAIM``.

    Without it, a deep ``georiva-bookkeeping`` backlog would receive the same
    asset every 5 minutes.
    """
    return _try_claim(redispatch_claim_key(asset_id), MISSING_STATS_CLAIM)


def _try_claim(key: str, period: timedelta) -> bool:
    """Claim ``key`` for ``period`` unless it is claimed already; True if claimed.
    A cache outage fails open: a duplicate run is harmless, a skipped recovery is not."""
    from django.core.cache import cache

    try:
        return cache.add(key, 1, timeout=int(period.total_seconds()))
    except Exception:
        return True


def _hold_claim(key: str, period: timedelta) -> None:
    """Claim ``key`` for ``period`` from now, whatever claim was there."""
    from django.core.cache import cache

    try:
        cache.set(key, 1, timeout=int(period.total_seconds()))
    except Exception:
        logger.warning("zonal stats: could not claim %s", key)


@app.on_after_finalize.connect
def setup_zonal_stats_periodic_tasks(sender, **kwargs) -> None:
    """Register the two zonal-stats sweeps as periodic tasks (every 5 min)."""
    from django_celery_beat.models import IntervalSchedule

    register_periodic_tasks(
        [
            PeriodicSpec(
                f"georiva.analysis.zonal_stats.{name}",
                f"georiva.analysis.zonal_stats.tasks.{name}",
                5,
                IntervalSchedule.MINUTES,
            )
            for name in ("sweep_stale_boundary_stats", "sweep_missing_boundary_stats")
        ]
    )
