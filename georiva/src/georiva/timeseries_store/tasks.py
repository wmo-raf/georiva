"""Keeping Timeseries stores up to date (ADR 0058), under Build discipline (ADR 0027, 0054, 0055).

A run closing dispatches its Collection's store update (``signals``); a
calendar period ending, for a Collection without runs, is noticed by the sweep
(``periods``), which marks the store stale. The sweep is also the safety net
for a dispatch that was dropped, a worker that died and a run that closed while
a build was already running. Both claim before
queueing (``dispatch_build``) and dispatch with ``delay``.

The update is bookkeeping nothing waits on — a read fills whatever the store
has not committed by Direct read — so it runs on ``georiva-bookkeeping``
(ADR 0037), never on ``georiva-ingestion`` (ADR 0025). The sweep is on
``georiva-default`` with the other sweeps.

Icechunk is imported inside the task bodies only (through the writer's calls),
never at module level: it starts a runtime whose threads do not survive the
Celery prefork fork.
"""

from __future__ import annotations

import logging
from datetime import timedelta

from django.conf import settings
from django.utils import timezone
from django_celery_beat.models import IntervalSchedule

from georiva.config.celery import app
from georiva.core.build_discipline import BuildSuperseded, build_attempt, dispatch_build, stand_down, sweep_builds
from georiva.core.build_discipline.tasks import ChainedBuildTask
from georiva.events.tasks import ReadSideTask, SweepTask
from georiva.utils.periodic import PeriodicSpec, register_periodic_tasks

from .models import TimeseriesStore, TimeseriesStoreBuildLog

logger = logging.getLogger(__name__)


@app.task(
    name="georiva.timeseries_store.tasks.update_timeseries_store",
    base=ChainedBuildTask,
    bind=True,
    max_retries=0,  # a failure leaves the store FAILED; the sweep retries it
    acks_late=True,
    queue="georiva-bookkeeping",
    build_model="georivatimeseriesstore.TimeseriesStore",
    build_log_model="georivatimeseriesstore.TimeseriesStoreBuildLog",
)
def update_timeseries_store(self, store_id: int, claim: str = "") -> None:
    """Drop left-out Variables, backfill kept ones, then write one closed run the store
    does not hold at its revision (``writer.next_run``), in one commit, and queue the next if any is left.

    One run per task: a backfill (a route switched to Full Zarr) is a chain of
    tasks, so it makes its progress run by run, shares the bookkeeping queue
    with the work behind it, and a failure costs one run — the sweep retries it.
    """
    from . import writer

    store = TimeseriesStore.objects.select_related("collection__catalog__organisation").filter(pk=store_id).first()
    if store is None or stand_down(store, claim):
        return
    started = f"{TimeseriesStore.STARTED_CLAIM_PREFIX}{self.request.id or 'unknown'}"
    store.refresh_build_lock(started)
    try:
        with build_attempt(TimeseriesStoreBuildLog, store) as facts:
            writer.bring_up_to_date(store, facts, at_most=1)
    except BuildSuperseded as lost:
        logger.warning("Timeseries store %s: this update stopped: %s", store.repo_path, lost)
        return
    except Exception as exc:
        logger.exception("Timeseries store %s: update failed", store.repo_path)
        store.mark_failed(str(exc))
        return
    finally:
        delete_leavings(store)
    if not TimeseriesStore.objects.filter(pk=store.pk).exists():
        return  # deleted while this build wrote it
    store.refresh_from_db()
    if not store.holds_claim(started):
        return  # BuildBlocked or BuildNoData settled it, or a replacement holds it
    if not store.mark_ready():
        return
    if writer.needs_update(store):
        # The next run (or period) of a backfill, or a run that closed, a period
        # that ended or a Variable kept or left out while this build ran (its
        # dispatch found the record claimed).
        store.mark_stale()
        dispatch_update(store, claimed_by="next-run")
    # Last, the lock let go of: nothing beats it while a large store is listed.
    _measure(store)


def _measure(store) -> None:
    """Record the bytes the store's repository takes now, whatever state it is in."""
    from . import writer

    TimeseriesStore.objects.filter(pk=store.pk).update(size_bytes=writer.repo_size(store))


def delete_leavings(store) -> None:
    """Queue the delete of the repository again when ``store`` was deleted while this build wrote it.

    The delete queued with the record's may have run before the build stopped
    writing. Asked once it has stopped: a store deleted later queues its own (#1081)."""
    try:
        if not TimeseriesStore.objects.filter(pk=store.pk).exists():
            delete_timeseries_store_repository.delay(store.repo_path)
    except Exception:
        logger.exception("Timeseries store %s: could not queue the delete of what a build left", store.repo_path)


def dispatch_update(store, claimed_by: str = "dispatch") -> bool:
    """Claim the store and queue its update; whether it was queued."""
    return dispatch_build(TimeseriesStore, store.pk, update_timeseries_store, claimed_by=claimed_by)


@app.task(
    name="georiva.timeseries_store.tasks.sweep_timeseries_stores",
    base=SweepTask,
    sweep_name="timeseries_stores",
    queue="georiva-default",
)
def sweep_timeseries_stores() -> None:
    """Notice the periods that have ended (#909) and the runs revised or removed
    since they were written (#912), recover abandoned claims, then dispatch every
    store needing an update."""
    from . import periods, writer

    periods.notice_ended_periods()
    writer.notice_revised_runs()
    sweep_builds(TimeseriesStore, update_timeseries_store)


@app.task(
    name="georiva.timeseries_store.tasks.collect_timeseries_store_garbage",
    base=SweepTask,
    sweep_name="timeseries_store_garbage",
    queue="georiva-default",
)
def collect_timeseries_store_garbage() -> None:
    """Per store, expire snapshots older than the history and delete the chunks nothing references.

    Cleanup, so on ``georiva-default`` (ADR 0025). Icechunk asks that this never
    run beside a commit, so a store whose build holds a live claim is skipped;
    the next run reaches it. The build attempts past their retention go too (ADR 0055).
    """
    from . import writer

    TimeseriesStoreBuildLog.prune_expired()

    older_than = timezone.now() - timedelta(days=settings.GEORIVA_TIMESERIES_STORE_SNAPSHOT_RETENTION_DAYS)
    stores = TimeseriesStore.objects.exclude(committed_snapshot_id="").select_related("collection")
    for store in stores:
        if store.lock_is_live:
            continue
        try:
            writer.collect_garbage(store, older_than)
        except Exception:
            logger.exception("Timeseries store %s: could not collect old snapshots", store.repo_path)
            continue
        _measure(store)


@app.task(
    name="georiva.timeseries_store.tasks.delete_timeseries_store_repository",
    base=ReadSideTask,
    bind=True,
    acks_late=True,
    max_retries=3,
    # Cleanup nothing waits on: the record is already gone (ADR 0025).
    queue="georiva-default",
)
def delete_timeseries_store_repository(self, repo_path: str) -> int:
    """Delete the repository of a Timeseries store whose record was deleted with
    its Collection; how many objects. A repository a record names is kept: it is
    that store's. (Each record's is its own, but for those made before #1081,
    when a Collection made afresh at the same address had the same one.)"""
    if TimeseriesStore.objects.filter(repo_path=repo_path).exists():
        return 0
    try:
        deleted = TimeseriesStore.delete_repository(repo_path)
    except Exception as exc:
        raise self.retry(exc=exc, countdown=60) from exc
    logger.info("Timeseries store %s: deleted its repository (%d objects) with its record", repo_path, deleted)
    return deleted


@app.on_after_finalize.connect
def setup_timeseries_store_periodic_tasks(sender, **kwargs) -> None:
    register_periodic_tasks(
        [
            PeriodicSpec(
                "georiva.timeseries_store.sweep_timeseries_stores",
                "georiva.timeseries_store.tasks.sweep_timeseries_stores",
                5,
                IntervalSchedule.MINUTES,
            ),
            PeriodicSpec(
                "georiva.timeseries_store.collect_timeseries_store_garbage",
                "georiva.timeseries_store.tasks.collect_timeseries_store_garbage",
                1,
                IntervalSchedule.DAYS,
            ),
        ]
    )
