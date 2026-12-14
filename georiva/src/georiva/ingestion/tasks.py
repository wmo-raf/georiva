"""
GeoRiva Ingestion Celery Tasks
"""

import logging
from datetime import timedelta
from pathlib import Path

from django.utils import timezone as dj_timezone
from django_celery_beat.models import IntervalSchedule

from georiva.config.celery import app
from georiva.core.storage import BucketType, storage
from georiva.core.storage.filename import validate_path
from georiva.events.context import caused_by, use_context
from georiva.events.tasks import ChainedTask, EntryTask, SweepTask
from georiva.ingestion.chains import context_for_arrival, context_for_revival
from georiva.ingestion.models import FileIngestion, write_sweep_intervention
from georiva.utils.periodic import PeriodicSpec, register_periodic_tasks

logger = logging.getLogger(__name__)


@app.task(
    name="georiva.ingestion.tasks.process_incoming_file",
    base=ChainedTask,
    bind=True,
    max_retries=0,
    acks_late=True,
    queue="georiva-ingestion",
)
def process_incoming_file(
    self,
    file_path: str,
    origin_bucket: str,
    reference_time: str = None,  # kept for backwards compat; IngestionService resolves it
    job_id: int = None,
):
    """
    Process a single incoming file.

    Creates an FileIngestionJob for operator visibility and real-time progress
    tracking, then runs it synchronously inside this worker (no re-enqueue).

    The FileIngestionJobType handles:
      - Acquiring the FileIngestion distributed lock
      - Running IngestionService.process_file()
      - Marking the FileIngestion completed or failed
    """
    from django.contrib.contenttypes.models import ContentType
    from task_ferry.handler import JobHandler

    from georiva.ingestion.models import FileIngestionJob

    logger.info("process_incoming_file: %s/%s", origin_bucket, file_path)

    if job_id is not None:
        job = FileIngestionJob.objects.get(pk=job_id)
    else:
        ct = ContentType.objects.get_for_model(FileIngestionJob, for_concrete_model=False)
        job = FileIngestionJob.objects.create(
            user=None,
            content_type=ct,
            file_path=file_path,
            bucket=origin_bucket,
        )

    # Run in-place — we are already inside a Celery worker, so bypass the
    # executor and call JobHandler.run() directly.  This gives us the full
    # state machine (pending → started → finished/failed) and Redis progress
    # without spawning a second task.
    try:
        JobHandler.run(job)
    except Exception:
        # JobHandler.run() already marked the job failed and re-raised.
        # Let the exception propagate so Celery records task failure too.
        raise


@app.task(
    name="georiva.ingestion.tasks.process_staging_file",
    base=ChainedTask,
    bind=True,
    max_retries=0,
    acks_late=True,
    queue="georiva-ingestion",
)
def process_staging_file(self, bucket: str, key: str):
    """
    Register a raw file landed in the STAGING bucket as one StagingItem.

    Store-only path: this does NOT materialize any served layers — it holds
    the file as a raw input for later derivation, then fires the staging event
    so derivation recipes that consume this input are triggered.
    """
    from georiva.ingestion.staging_consumer import register_staging_file

    item = register_staging_file(bucket=bucket, key=key)
    if item is not None:
        # Product-driven invocation (ADR-0008): route the arriving input to the
        # enabled DerivedProducts that consume it, not to every recipe.
        from georiva.processing.invocation import staging_item_trigger
        from georiva.sources.derivation_invocation import dispatch_for_input

        dispatch_for_input(staging_item_trigger(item))


@app.task(
    name="georiva.ingestion.tasks.sweep_unprocessed", base=SweepTask, sweep_name="unprocessed", queue="georiva-default"
)
def sweep_unprocessed(sync: bool = False):
    """
    Safety net — finds files whose bucket notification was missed and retries failures.

    Three phases:
    1. Reset stale locks (workers that crashed mid-processing), and fail files with no retries left
    2. Scan incoming/sources buckets for untracked files and for pending
       files whose dispatched task was lost (pending past PENDING_TIMEOUT)
    3. Retry failed files that haven't exceeded max retries
    """

    logger.info("Starting sweep...")

    # -----------------------------------------------------------------
    # Phase 1: Reset stale locks
    # -----------------------------------------------------------------

    stale_count = FileIngestion.reset_stale_locks(sweep="unprocessed")
    if stale_count:
        logger.warning("Reset %d stale locks", stale_count)

    # A pending file with no retries left can never be locked again; fail it here, before
    # the scan below finds it stale and re-dispatches it for nothing.
    exhausted_count = FileIngestion.fail_exhausted_pending(sweep="unprocessed")
    if exhausted_count:
        logger.warning("Failed %d pending files with no retries left", exhausted_count)

    # -----------------------------------------------------------------
    # Phase 2: Scan buckets for untracked files
    # -----------------------------------------------------------------

    new_files = 0
    redispatched = 0

    raw_dispatch = process_incoming_file.delay if not sync else process_incoming_file.run

    def dispatch(*, file_path, origin_bucket, reference_time, why):
        """Revive one file inside the chain it belongs to, and record that the sweep did (ADR 0030)."""
        log = FileIngestion.objects.filter(bucket=origin_bucket, file_path=file_path).first()
        with use_context(context_for_revival(origin_bucket, file_path, "unprocessed")):
            intervention = write_sweep_intervention(
                "unprocessed", why, log.pk if log else None, origin_bucket, file_path
            )
            with caused_by(intervention):
                raw_dispatch(file_path=file_path, origin_bucket=origin_bucket, reference_time=reference_time)

    from georiva.ingestion.unprocessed import admit_untracked, find_unprocessed

    for unprocessed in find_unprocessed():
        reference_time_iso = unprocessed.reference_time.isoformat() if unprocessed.reference_time else None

        if unprocessed.reason == "reingest":
            logger.warning(
                "Re-ingesting %s/%s",
                unprocessed.bucket,
                unprocessed.file_path,
            )
            FileIngestion.reset_for_reingest(unprocessed.bucket, unprocessed.file_path)
            dispatch(
                file_path=unprocessed.file_path,
                origin_bucket=unprocessed.bucket,
                reference_time=reference_time_iso,
                why="reingest_required",
            )
        elif unprocessed.reason == "rewritten":
            # Written again after it was ingested, with its notification lost (#549).
            if not admit_untracked(unprocessed):
                continue
            logger.info("Found a write never ingested: %s/%s", unprocessed.bucket, unprocessed.file_path)
            FileIngestion.reset_for_reingest(unprocessed.bucket, unprocessed.file_path)
            dispatch(
                file_path=unprocessed.file_path,
                origin_bucket=unprocessed.bucket,
                reference_time=reference_time_iso,
                why="rewritten_file_found",
            )
            new_files += 1
        elif unprocessed.reason == "untracked":
            if not admit_untracked(unprocessed):
                continue
            logger.info(
                "Found untracked file: %s/%s",
                unprocessed.bucket,
                unprocessed.file_path,
            )
            FileIngestion.register(
                bucket=unprocessed.bucket,
                file_path=unprocessed.file_path,
                reference_time=unprocessed.reference_time,
            )
            dispatch(
                file_path=unprocessed.file_path,
                origin_bucket=unprocessed.bucket,
                reference_time=reference_time_iso,
                why="unprocessed_file_found",
            )
            new_files += 1
        elif unprocessed.reason == "pending" and FileIngestion.is_stale_pending(
            unprocessed.bucket, unprocessed.file_path
        ):
            # The dispatched task was lost (worker killed, broker flushed);
            # the file lock keeps a late duplicate from double-processing.
            logger.warning("Re-dispatching stale pending file: %s/%s", unprocessed.bucket, unprocessed.file_path)
            dispatch(
                file_path=unprocessed.file_path,
                origin_bucket=unprocessed.bucket,
                reference_time=reference_time_iso,
                why="stale_pending_redispatched",
            )
            redispatched += 1
        # Recent 'pending' records still await their dispatched task — left alone.

    if new_files:
        logger.info("Queued %d untracked files", new_files)
    if redispatched:
        logger.info("Re-dispatched %d stale pending files", redispatched)

    # -----------------------------------------------------------------
    # Phase 3: Retry failed files
    # -----------------------------------------------------------------

    retryable = FileIngestion.get_retryable(limit=50)
    retry_count = 0

    for log in retryable:
        logger.info(
            "Retrying (%d/%d): %s/%s — last error: %s",
            log.retry_count,
            FileIngestion.MAX_RETRIES,
            log.bucket,
            log.file_path,
            log.error[:100] if log.error else "unknown",
        )

        dispatch(
            file_path=log.file_path,
            origin_bucket=log.bucket,
            reference_time=(log.reference_time.isoformat() if log.reference_time else None),
            why="failed_file_retried",
        )
        retry_count += 1

    # -----------------------------------------------------------------
    # Summary
    # -----------------------------------------------------------------

    # Log permanently failed files for visibility
    permanently_failed = FileIngestion.get_permanently_failed().count()
    if permanently_failed:
        logger.warning(
            "%d files permanently failed (max retries exceeded)",
            permanently_failed,
        )

    logger.info(
        "Sweep complete: %d stale reset, %d new files, %d pending re-dispatched, %d retries, %d permanently failed",
        stale_count,
        new_files,
        redispatched,
        retry_count,
        permanently_failed,
    )


@app.task(name="georiva.ingestion.tasks.sweep_staging", base=SweepTask, sweep_name="staging", queue="georiva-default")
def sweep_staging(sync: bool = False):
    """
    Reconcile the STAGING bucket against StagingItems — the staging-tier mirror
    of sweep_unprocessed.

    The staging path is event-driven (MinIO PUT → Redis → register_staging_file),
    so an object that landed while the consumer was down, or that survives a DB
    reset with the bucket intact, has no StagingItem. This scans the bucket and
    registers exactly those objects (no re-download), firing derivation for each.

    An object is "known" if a StagingAsset already references its key as href.
    Returns the number of files dispatched for registration.
    """
    from georiva.staging.models import StagingAsset

    dispatch = process_staging_file.run if sync else process_staging_file.delay

    bucket = storage.bucket(BucketType.STAGING)
    known = set(StagingAsset.objects.values_list("href", flat=True))

    dispatched = 0
    for f in bucket.list_files(recursive=True):
        key = f["path"]
        name = Path(key).name
        if name.startswith(".") or name == ".keep":
            continue
        if key in known:
            continue
        try:
            validate_path(key)
        except ValueError:
            logger.debug("sweep_staging: skipping non-conforming path: %s", key)
            continue
        with use_context(context_for_arrival(key, actor="sweep:staging")):
            dispatch(bucket=BucketType.STAGING, key=key)
        dispatched += 1

    logger.info("sweep_staging: dispatched %d new staging file(s)", dispatched)
    return dispatched


@app.task(name="georiva.ingestion.tasks.cleanup_archives", base=EntryTask, queue="georiva-default")
def cleanup_archives(max_age_days: int = 5):
    from georiva.core.storage import BucketType, storage
    from georiva.ingestion.models import FileIngestion

    cutoff = dj_timezone.now() - timedelta(days=max_age_days)
    archive = storage.bucket(BucketType.ARCHIVE)

    ingestion_logs = FileIngestion.objects.filter(
        status=FileIngestion.Status.COMPLETED,
        completed_at__lt=cutoff,
    ).exclude(archive_path="")

    deleted, failed = 0, 0

    for log in ingestion_logs.iterator():
        try:
            archive.delete(log.archive_path)
            log.archive_path = ""
            log.save(update_fields=["archive_path"])
            deleted += 1
        except Exception as e:
            logger.warning("Failed to delete archive %s: %s", log.archive_path, e)
            failed += 1

    logger.info("Archive cleanup: deleted=%d failed=%d", deleted, failed)
    return {"deleted": deleted, "failed": failed}


@app.task(name="georiva.ingestion.tasks.prune_ingestion_logs", base=EntryTask, queue="georiva-default")
def prune_ingestion_logs(max_age_days: int = 30):
    from georiva.ingestion.models import FileIngestion

    result = FileIngestion.prune_old_records(max_age_days)
    logger.info("Ingestion log pruned: %s", result)
    return result


@app.task(name="georiva.ingestion.tasks.close_quiet_run_ingestions", base=EntryTask, queue="georiva-default")
def close_quiet_run_ingestions(minutes: int = None):
    """Close model runs that have gone quiet (ADR 0026).

    The safety net under the two evidence-based closers, which fire on arrival.
    On ``georiva-default`` with the other sweeps, never on ``georiva-ingestion``:
    nothing a reader can observe waits on a run being marked closed (ADR 0025).
    """
    from georiva.ingestion.run_closers import close_quiet_runs

    closed = close_quiet_runs(minutes)
    if closed:
        logger.info("Closed %d quiet run ingestion(s)", closed)
    return closed


@app.task(
    name="georiva.ingestion.tasks.record_overdue_push_feeds",
    base=SweepTask,
    sweep_name="push_feed_overdue",
    queue="georiva-default",
)
def record_overdue_push_feeds():
    """Record one ``PushFeedOverdue`` per push feed whose overdue spell has just begun (ADR 0034)."""
    from georiva.ingestion.overdue import record_overdue_feeds

    return record_overdue_feeds()


@app.task(
    name="georiva.ingestion.tasks.reject_abandoned_deliveries",
    base=SweepTask,
    sweep_name="abandoned_deliveries",
    queue="georiva-default",
)
def reject_abandoned_deliveries():
    """Reject deliveries a person prepared but never uploaded, once the consumer would no longer wait for them."""
    from georiva.ingestion.abandoned import reject_abandoned

    rejected = reject_abandoned()
    if rejected:
        logger.info("Rejected %d abandoned delivery(ies)", rejected)
    return rejected


@app.on_after_finalize.connect
def setup_periodic_tasks(sender, **kwargs):
    register_periodic_tasks(
        [
            PeriodicSpec(
                "georiva.ingestion.sweep_unprocessed",
                "georiva.ingestion.tasks.sweep_unprocessed",
                5,
                IntervalSchedule.MINUTES,
            ),
            PeriodicSpec(
                "georiva.ingestion.sweep_staging",
                "georiva.ingestion.tasks.sweep_staging",
                5,
                IntervalSchedule.MINUTES,
            ),
            PeriodicSpec(
                "georiva.ingestion.cleanup_archives",
                "georiva.ingestion.tasks.cleanup_archives",
                1,
                IntervalSchedule.DAYS,
            ),
            PeriodicSpec(
                "georiva.ingestion.record_overdue_push_feeds",
                "georiva.ingestion.tasks.record_overdue_push_feeds",
                15,
                IntervalSchedule.MINUTES,
            ),
            PeriodicSpec(
                "georiva.ingestion.close_quiet_run_ingestions",
                "georiva.ingestion.tasks.close_quiet_run_ingestions",
                5,
                IntervalSchedule.MINUTES,
            ),
            PeriodicSpec(
                "georiva.ingestion.reject_abandoned_deliveries",
                "georiva.ingestion.tasks.reject_abandoned_deliveries",
                15,
                IntervalSchedule.MINUTES,
            ),
            PeriodicSpec(
                "georiva.ingestion.prune_ingestion_logs",
                "georiva.ingestion.tasks.prune_ingestion_logs",
                7,
                IntervalSchedule.DAYS,
            ),
        ]
    )
