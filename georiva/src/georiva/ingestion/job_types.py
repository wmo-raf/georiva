"""
GeoRiva FileIngestionJobType — wraps IngestionService.process_file() so that every
file ingestion run is tracked as a task-ferry Job with real-time progress.

FileIngestion owns distributed locking and retry logic.
FileIngestionJob is the operator-visible layer on top.
"""

import logging

from django.db import DatabaseError
from task_ferry.exceptions import JobCancelled
from task_ferry.models import JOB_CANCELLED
from task_ferry.registry import JobType

from .live_updates import publish_job_state
from .models import FileIngestion, FileIngestionJob
from .result import LockLost

logger = logging.getLogger(__name__)


def _ingest_again_if_rewritten(bucket: str, file_path: str, *, locked_at) -> None:
    """Queue ``file_path`` again when its key was written while it was being ingested (#548).

    The write's notification found the key locked and started nothing, though its delivery
    was accepted. Whatever this run's outcome, that newer write is still in ``incoming``
    (the cleanup deletes only the write it read), so it is ingested next, in its own chain.
    A write landing before the run read the file was ingested and deleted with it, so an
    empty key queues nothing. A repeated notification for the write being read records no
    delivery, so starts nothing either. A file fetched again meanwhile has no delivery: it is
    known by its write, and ingested if it changed (``take_up_fetched_again``).
    """
    from georiva.core.storage import BucketType, storage
    from georiva.events.context import use_context
    from georiva.ingestion.chains import context_for_arrival
    from georiva.ingestion.models import Delivery
    from georiva.ingestion.rewrites import TakenUp, take_up_fetched_again
    from georiva.ingestion.tasks import process_incoming_file

    if bucket == BucketType.SOURCES:
        try:
            if take_up_fetched_again(file_path) != TakenUp.TO_INGEST:
                return
        except Exception:
            logger.exception("Could not look for a newer write of %s; the Sweep will", file_path)
            return
    else:
        if bucket != BucketType.INCOMING or locked_at is None:
            return
        if not Delivery.accepted_since(file_path, locked_at) or not storage.incoming.exists(file_path):
            return
        if not FileIngestion.reset_for_reingest(bucket, file_path):
            return

    logger.info("Written again while it was ingested, ingesting the newer write: %s", file_path)
    log = FileIngestion.objects.get(bucket=bucket, file_path=file_path)
    with use_context(context_for_arrival(file_path, actor="system:ingestion")):
        process_incoming_file.delay(
            file_path=file_path,
            origin_bucket=bucket,
            reference_time=log.reference_time.isoformat() if log.reference_time else None,
        )


class FileIngestionJobType(JobType):
    type = "file_ingestion"
    model_class = FileIngestionJob
    max_count = 50

    def prepare_values(self, values: dict, user) -> dict:
        for field in ("file_path", "bucket"):
            if not values.get(field):
                raise ValueError(f"'{field}' is required to start an ingestion job.")
        return {
            "file_path": values["file_path"],
            "bucket": values["bucket"],
        }

    @staticmethod
    def _worker_id(job: FileIngestionJob) -> str:
        """What the file's lock says when ``job`` holds it."""
        return f"task-ferry-job-{job.id}"

    def run(self, job: FileIngestionJob, progress) -> None:
        worker_id = self._worker_id(job)

        progress.increment(5, state="Acquiring processing lock…")

        if not FileIngestion.acquire(job.bucket, job.file_path, worker_id):
            progress.increment(95, state="Skipped — already being processed")
            logger.info(
                "FileIngestionJob %d: skipping %s/%s — lock not acquired",
                job.id,
                job.bucket,
                job.file_path,
            )
            return

        fi = None
        try:
            fi = FileIngestion.objects.get(bucket=job.bucket, file_path=job.file_path)
            job.file_ingestion = fi
            job.save(update_fields=["file_ingestion"])
        except FileIngestion.DoesNotExist:
            pass

        taken_over = False
        try:
            self._ingest(job, progress)
        except LockLost:
            # Its row and its source are another worker's now, and so is a write waiting on the key.
            taken_over = True
            raise
        except JobCancelled:
            FileIngestion.mark_cancelled(job.bucket, job.file_path, worker_id)
            raise
        except Exception as exc:
            # Released here rather than in on_error, which runs after the check below:
            # a write waiting on this lock must find it free.
            FileIngestion.fail_if_held_by(job.bucket, job.file_path, worker_id, str(exc))
            raise
        finally:
            if not taken_over:
                _ingest_again_if_rewritten(job.bucket, job.file_path, locked_at=fi.locked_at if fi else None)

    def _beat(self, job: FileIngestionJob) -> None:
        """Say this worker is still at the file, so a long ingestion is not taken for a crashed one."""
        try:
            held = FileIngestion.beat(job.bucket, job.file_path, self._worker_id(job))
        except DatabaseError:
            # One missed beat costs nothing: the lock outlives many of them.
            logger.warning("FileIngestionJob %d: could not record a heartbeat", job.id, exc_info=True)
            return
        if not held:
            self._raise_lock_lost(job)

    @staticmethod
    def _raise_lock_lost(job: FileIngestionJob):
        raise LockLost(f"Stopped: another worker took over {job.bucket}/{job.file_path}")

    def _settle_source(self, job: FileIngestionJob, service) -> None:
        """Archive and delete the source, now its ingestion is recorded. The data is in whatever happens here."""
        log = FileIngestion.objects.filter(bucket=job.bucket, file_path=job.file_path).first()
        if log is None:
            return
        try:
            service.settle_source(log)
        except Exception:
            logger.exception("Source of %s/%s left for the Sweep to settle", job.bucket, job.file_path)

    def _ingest(self, job: FileIngestionJob, progress) -> None:
        """Run the pipeline on a file this job holds the lock for, and record how it ended."""
        from georiva.ingestion.service import IngestionService

        progress.increment(10, state="Lock acquired — starting ingestion")

        from georiva.ingestion.progress import PublishingProgress

        pub_progress = PublishingProgress(total=100, job_id=job.pk, file_path=job.file_path)
        service = IngestionService()
        result = service.process_file(
            file_path=job.file_path,
            origin_bucket=job.bucket,
            progress=pub_progress,
            # The row rather than the cached state, which a progress update can overwrite.
            is_cancelled=lambda: FileIngestionJob.objects.filter(pk=job.pk, state=JOB_CANCELLED).exists(),
            beat=lambda: self._beat(job),
        )

        # From here the job's own progress is left alone: each update of it is also where a cancel
        # is noticed, and a file whose data is written is completed, not cancelled.
        if result and result.cancelled:
            raise JobCancelled

        if result and result.success:
            recorded = FileIngestion.mark_completed(
                bucket=job.bucket,
                file_path=job.file_path,
                locked_by=self._worker_id(job),
                source_unsettled=True,
                items_created=len(result.items_created),
                assets_created=len(result.assets_created),
                variables_discovered=result.variables_discovered,
                valid_time_start=result.valid_time_start,
                valid_time_end=result.valid_time_end,
                timestep_count=result.timestep_count,
                read_version=result.read_version,
                read_digest=result.read_digest,
            )
            if not recorded:
                self._raise_lock_lost(job)
            pub_progress.increment(by=10, state="archiving")
            self._settle_source(job, service)
            pub_progress.increment(by=5, state="done")
            job.items_created = len(result.items_created)
            job.assets_created = len(result.assets_created)
            job.save(update_fields=["items_created", "assets_created"])
            logger.info(
                "FileIngestionJob %d: completed %s/%s — %d items, %d assets",
                job.id,
                job.bucket,
                job.file_path,
                len(result.items_created),
                len(result.assets_created),
            )
        else:
            error_msg = "; ".join(result.errors) if result else "No result returned"
            row = {"bucket": job.bucket, "file_path": job.file_path, "locked_by": self._worker_id(job)}
            if result and result.refused:
                recorded = FileIngestion.mark_refused(**row, error=error_msg, read_version=result.read_version)
            elif result and result.partial:
                job.items_created = len(result.items_created)
                job.assets_created = len(result.assets_created)
                job.save(update_fields=["items_created", "assets_created"])
                error_msg = f"Partly ingested ({job.items_created} item(s) written): {error_msg}"
                recorded = FileIngestion.mark_partial(
                    **row,
                    error=error_msg,
                    items_created=job.items_created,
                    assets_created=job.assets_created,
                    read_version=result.read_version,
                )
            else:
                # One that failed before it looked keeps what an earlier attempt read.
                read = {"read_version": result.read_version} if result and result.read_version else {}
                recorded = FileIngestion.mark_failed(**row, error=error_msg, **read)
            if not recorded:
                self._raise_lock_lost(job)
            raise RuntimeError(error_msg)

    def on_error(self, job: FileIngestionJob, exc: Exception) -> None:
        logger.exception(
            "FileIngestionJob %d failed for %s/%s: %s",
            job.id,
            job.bucket,
            job.file_path,
            exc,
        )
        FileIngestion.fail_if_held_by(
            bucket=job.bucket,
            file_path=job.file_path,
            locked_by=self._worker_id(job),
            error=str(exc),
        )

    def on_cancelled(self, job: FileIngestionJob) -> None:
        # A job stopped while it ran has released its file already, and a newer write may be waiting on the key.
        queued = job.file_ingestion_id is None
        FileIngestion.mark_cancelled(job.bucket, job.file_path, self._worker_id(job), waiting=queued)
        if queued:
            # The cancel came through the base Job, whose save publishes nothing.
            publish_job_state(job)

    def before_delete(self, job: FileIngestionJob) -> None:
        if job.file_ingestion_id:
            job.file_ingestion = None
            job.save(update_fields=["file_ingestion"])
