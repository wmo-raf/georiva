"""
Fetch-run recovery sweep — crash recovery and the retry of failed runs.

A hard worker death (power loss, OOM kill, forced restart) skips Loader.run()'s
finally block, stranding the FetchRun in RUNNING and its in-flight FetchedFile
in FETCHING forever, and can leave the wrapping task-ferry LoaderJob wedged in
'started' — where it counts against the per-user concurrency quota. This sweep
declares such runs dead and marks them INTERRUPTED: once the heartbeat their
worker stamps has gone quiet (run_heartbeat, ADR 0031 §9), or, as a backstop,
once they have run past the age limit.

A run that was asked to stop before its worker died is ended CANCELLED instead,
as its worker would have ended it, and is not retried (ADR 0031 §11).

Interrupted runs and runs that ended with failures share one way to carry on:
the finished run is given a `retry_due_at` (see retry_policy), and this sweep
dispatches every run whose time has passed as a system LoaderJob scoped to the
run's collection. The retry is a new FetchRun linked by `resumed_from` that
fetches the earlier run's failed requests (Loader plan_from_earlier_run). The
lineage cap lives in retry_policy: a deterministic crash (a poison file that
OOMs the worker every time) parks instead of looping forever.

The sweep serves every feed of every organisation, so a run it cannot interrupt
or retry is logged and passed over: the others are still swept.

The broker visibility_timeout is raised above the staleness threshold (see
settings.base) so acks-late redelivery never races this sweep; the dispatch
guard below makes the sweep idempotent against any concurrent recovery anyway.
"""

from __future__ import annotations

import logging
from datetime import timedelta

from django.conf import settings
from django.db.models import Q
from django.utils import timezone

from georiva.core.phases import stopped
from georiva.sources.run_heartbeat import dead_after_seconds

logger = logging.getLogger(__name__)

INTERRUPTED_FILE_ERROR = "interrupted — worker stopped mid-fetch"

# Reason codes returned by dispatch_retry / recover_run.
RETRY_QUEUED = "queued"
RETRY_CAP_REACHED = "cap_reached"
RETRY_ALREADY_UNDER_WAY = "already_under_way"
RETRY_ENQUEUE_FAILED = "enqueue_failed"
RETRY_CANCELLED = "cancelled"
RETRY_COLLECTION_REMOVED = "collection_removed"

OPERATOR_SWEEP_REASON = "Interrupted — declared dead by an operator (targeted sweep)."


def stale_after_hours() -> int:
    return getattr(settings, "GEORIVA_FETCH_RUN_STALE_AFTER_HOURS", 6)


def stale_cutoff(now=None):
    return (now or timezone.now()) - timedelta(hours=stale_after_hours())


def sweep_stale_fetch_runs(
    *,
    stale_hours: float | None = None,
    run_ids: list[int] | None = None,
    resume: bool = True,
) -> dict:
    """Interrupt FetchRuns stuck in RUNNING past the staleness threshold, then
    dispatch every run whose retry is due.

    For each stale run: fail its dangling file records, freeze truthful
    counters, mark the run INTERRUPTED (which schedules its retry), and backfill
    the feed's last-run stats. Also reaps LoaderJobs wedged in 'started' so they
    stop eating the quota.

    Operator overrides (management command):
      stale_hours — replace the settings threshold for this invocation
                    (0 declares every running run dead — a hard sweep).
      run_ids     — sweep exactly these runs, ignoring age entirely; the
                    operator is asserting the runs are dead. Nothing else is
                    dispatched.
      resume      — False marks runs INTERRUPTED without scheduling retries,
                    and dispatches none.
    """
    from georiva.sources.models import FetchRun

    hours = stale_after_hours() if stale_hours is None else stale_hours
    cutoff = timezone.now() - timedelta(hours=hours)

    # Reap zombie jobs first so a wedged LoaderJob can't veto its own retry.
    jobs_reaped = _reap_stale_loader_jobs(cutoff)

    stale_runs = (
        FetchRun.objects.filter(status=FetchRun.Status.RUNNING).select_related("data_feed").order_by("started_at")
    )
    if run_ids is not None:
        stale_runs = stale_runs.filter(pk__in=run_ids)
        reason = OPERATOR_SWEEP_REASON
    else:
        # Dead when its heartbeat has gone quiet (ADR 0031 §9), or — the backstop
        # for a run that predates the heartbeat, or one whose loop hangs while
        # its process beats on — when it has run past the age limit.
        quiet_since = timezone.now() - timedelta(seconds=dead_after_seconds())
        stale_runs = stale_runs.filter(Q(started_at__lt=cutoff) | Q(heartbeat_at__lt=quiet_since))
        reason = None

    swept = 0
    for run in stale_runs:
        try:
            _sweep_run(run, reason or _why_dead(run, cutoff, hours))
            if not resume:
                FetchRun.objects.filter(pk=run.pk).update(retry_due_at=None)
        except Exception:
            logger.exception("FetchRun %d: could not be interrupted — left for the next sweep", run.pk)
            continue
        swept += 1

    resumed = dispatch_due_retries() if resume and run_ids is None else 0

    if swept or resumed or jobs_reaped:
        logger.info(
            "Recovery sweep: %d run(s) interrupted, %d retry(ies) dispatched, %d zombie job(s) reaped",
            swept,
            resumed,
            jobs_reaped,
        )
    return {"swept": swept, "resumed": resumed, "jobs_reaped": jobs_reaped}


def _why_dead(run, cutoff, hours) -> str:
    if run.started_at < cutoff:
        return f"Interrupted — worker stopped mid-run; still unfinished after {hours}h."
    quiet_minutes = round((timezone.now() - run.heartbeat_at).total_seconds() / 60)
    return f"Interrupted — worker stopped mid-run; no heartbeat for {quiet_minutes} min."


def _sweep_run(run, reason) -> None:
    from georiva.sources.fetch.base import FailureScope
    from georiva.sources.fetch_run_spine import CANCELLED_BY_OPERATOR, cut_off, not_attempted
    from georiva.sources.models import FetchedFile

    cancelled = run.cancel_asked()
    dangling = run.fetched_files.filter(
        status__in=[FetchedFile.Status.PENDING, FetchedFile.Status.FETCHING],
    )
    for fetched_file in dangling:
        # A row still Waiting was never reached; one Fetching was cut off mid-way.
        reached = fetched_file.status == FetchedFile.Status.FETCHING
        scope = FailureScope.TRANSIENT if reached else FailureScope.NOT_ATTEMPTED
        error = INTERRUPTED_FILE_ERROR
        if cancelled:
            error = (cut_off if reached else not_attempted)(CANCELLED_BY_OPERATOR)
        fetched_file.mark_failed(error=error, scope=scope)

    run.recompute_counters()
    # The stage it was in when its worker died is where it failed (ADR 0031 §10).
    if cancelled:
        run.mark_cancelled(phases=stopped(run.phases))
        _record_cancelled_run(run)
        logger.warning("FetchRun %d (%s): its worker died after it was cancelled", run.pk, run.data_feed.name)
        return
    run.mark_interrupted(error=reason, phases=stopped(run.phases))
    _backfill_feed_stats(run)
    logger.warning(
        "FetchRun %d (%s): marked interrupted — %s",
        run.pk,
        run.data_feed.name,
        reason,
    )


def _record_cancelled_run(run) -> None:
    """Count the run in the feed's schedule, as its worker would have: not due again at once,
    and nothing said of the source. A newer run's stamps stand, and a retry counts from
    when its lineage began, as in `DataFeed._update_run_stats`."""
    began = run.lineage_began_at()
    link_before = Q(last_run_at__isnull=True) | Q(last_run_at__lt=began)
    run.data_feed.collection_links.filter(link_before, collection=run.collection_id).update(last_run_at=began)
    before = Q(last_run_at__isnull=True) | Q(last_run_at__lt=run.started_at)
    type(run.data_feed)._base_manager.filter(before, pk=run.data_feed_id).update(last_run_at=run.started_at)


def _backfill_feed_stats(run) -> None:
    """A crashed run never reached _update_run_stats, so a first-ever run
    leaves the feed claiming "Never run". Record the attempt — unless a newer
    run has already reported fresher truth."""
    # Not `feed.save()`, which sets the feed's schedule from the row this sweep loaded (#1076).
    before = Q(last_run_at__isnull=True) | Q(last_run_at__lt=run.started_at)
    type(run.data_feed)._base_manager.filter(before, pk=run.data_feed_id).update(
        last_run_at=run.started_at,
        last_run_status="failed",
        last_run_message="Interrupted — worker stopped mid-run",
    )


def recover_run(run) -> str:
    """Operator recovery of a single running FetchRun (the admin's Recover
    button): sweep it as interrupted, then dispatch its retry now rather than
    at its backoff time. One that was asked to stop ends cancelled, with no
    retry. Returns the reason code so the caller can tell the
    operator whether a new fetch actually started."""
    _sweep_run(run, OPERATOR_SWEEP_REASON)
    run.refresh_from_db()
    if run.status == run.Status.CANCELLED:
        return RETRY_CANCELLED
    if run.parked:
        return RETRY_CAP_REACHED
    return dispatch_retry(run)


def dispatch_due_retries(now=None) -> int:
    """Dispatch the retry of every run whose `retry_due_at` has passed. Returns
    how many were enqueued."""
    from georiva.sources.models import FetchRun

    due = (
        FetchRun.objects.filter(retry_due_at__lte=now or timezone.now(), resumes__isnull=True)
        .select_related("data_feed")
        .order_by("retry_due_at")
    )
    queued = 0
    for run in due:
        try:
            queued += dispatch_retry(run) == RETRY_QUEUED
        except Exception:
            logger.exception("FetchRun %d: could not dispatch its retry", run.pk)
    return queued


def dispatch_retry(run) -> str:
    """Enqueue the retry of `run` the way its feed retries: for a file feed, a
    system LoaderJob scoped to the run's collection; for a harvest, its own task.

    Returns RETRY_QUEUED on success, or why it was skipped: the run already has
    a retry (a run, or a job not yet started), its retry was cancelled before it
    had a run (the run is parked, as the job itself would do), its collection was removed
    (its retry is dropped: there is nothing left to fetch), or the enqueue failed. Whether a
    newer run exists for the feed is deliberately not asked here — the schedule
    and a file feed's retry are independent (#480). A harvest's retry repeats
    the whole window, so its task drops one a later harvest has done (#683).
    """
    from task_ferry.models import JOB_CANCELLED, JOB_STATES_PENDING_OR_RUNNING

    from georiva.ingestion.models import LoaderJob

    if (
        run.resumes.exists()
        or LoaderJob.objects.filter(resume_of_run=run, state__in=JOB_STATES_PENDING_OR_RUNNING).exists()
    ):
        logger.info("FetchRun %d: already retried or being retried — not dispatching", run.pk)
        return RETRY_ALREADY_UNDER_WAY

    if LoaderJob.objects.filter(resume_of_run=run, state=JOB_CANCELLED).exists():
        logger.info("FetchRun %d: its retry was cancelled — parked", run.pk)
        run.park()
        return RETRY_CANCELLED

    if run.collection_id is None:
        logger.info("FetchRun %d: its collection was removed — its retry is dropped", run.pk)
        run.drop_retry()
        return RETRY_COLLECTION_REMOVED

    try:
        run.data_feed.get_real_instance().enqueue_retry(run)
    except Exception:
        logger.exception("FetchRun %d: failed to enqueue its retry", run.pk)
        return RETRY_ENQUEUE_FAILED

    logger.info("FetchRun %d: retry %d dispatched", run.pk, run.retry_number)
    return RETRY_QUEUED


def _reap_stale_loader_jobs(cutoff) -> int:
    """Fail LoaderJobs wedged in 'started' past the threshold. Their Celery
    message is gone (or covered by the same sweep), and every zombie counts
    against its user's max_count quota until it reaches a terminal state."""
    from task_ferry.models import JOB_STARTED

    from georiva.ingestion.models import LoaderJob

    reaped = 0
    for job in LoaderJob.objects.filter(state=JOB_STARTED, updated_at__lt=cutoff):
        job.mark_failed(
            error="interrupted — worker stopped mid-run (reaped by stale-run sweep)",
            human_readable_error="Interrupted — the worker stopped mid-run.",
        )
        reaped += 1
        logger.warning("LoaderJob %d: reaped (stuck in 'started')", job.pk)
    return reaped
