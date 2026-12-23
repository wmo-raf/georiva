"""
Unprocessed-file scan (PRD #217, issue #223).

The bucket-scan phase of the periodic Sweep, extracted so the feed-scoped
"Check unprocessed files" action can run it read-only under a catalog
prefix. Classifies every conforming file in the incoming/sources buckets:

- ``untracked`` — no FileIngestion record at all (the webhook missed it)
- ``pending``   — registered but never processed (a lost dispatch)
- ``reingest``  — completed-but-dead data or an operator-forced re-ingest
- ``rewritten`` — a key written again after its file was ingested, or failed,
  whose notification was lost (#549, #1074). One fetched again may turn out
  unchanged, and is then deleted rather than ingested (``take_up_rewritten``)

In-flight (processing) records are not the scan's business, nor failed ones —
partly ingested files among them, which are the Sweep's bounded-retry phase —
until their key holds a write the last attempt never read.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from georiva.core.storage import BucketType, storage
from georiva.core.storage.filename import validate_path


@dataclass
class UnprocessedFile:
    bucket: str
    file_path: str
    reason: str  # 'untracked' | 'pending' | 'reingest' | 'rewritten'
    reference_time: datetime | None = None


def admit_untracked(unprocessed_file: UnprocessedFile) -> bool:
    """Whether an untracked file, or one rewritten in ``incoming``, may be ingested (ADR 0034).

    A file found in ``incoming`` is attributed to its push feed, or quarantined as a
    notification's would be. A failure here skips that one file, so a bad move cannot
    stop the rest of the scan; the file stays in ``incoming`` for the next one.
    """
    import logging

    from georiva.core.storage import BucketType
    from georiva.ingestion.consumer import admit_found_in_incoming

    if unprocessed_file.bucket != BucketType.INCOMING:
        return True
    try:
        return admit_found_in_incoming(unprocessed_file.file_path)
    except Exception:
        logging.getLogger(__name__).exception("Could not admit %s found in incoming", unprocessed_file.file_path)
        return False


def take_up_rewritten(unprocessed_file: UnprocessedFile) -> bool:
    """Put a file found ``rewritten`` back to be ingested; False when it is not to be, or not yet.

    A file in ``sources`` is one fetched again: ingested if it changed, else deleted. One in
    ``incoming`` is admitted as any the Sweep finds, unless a person's browser is still to
    say it has finished sending it.
    """
    import logging

    from georiva.ingestion.models import Delivery, FileIngestion
    from georiva.ingestion.rewrites import TakenUp, take_up_fetched_again

    if unprocessed_file.bucket == BucketType.SOURCES:
        try:
            return take_up_fetched_again(unprocessed_file.file_path) == TakenUp.TO_INGEST
        except Exception:
            logging.getLogger(__name__).exception("Could not compare %s", unprocessed_file.file_path)
            return False
    if Delivery.is_being_uploaded(unprocessed_file.file_path) or not admit_untracked(unprocessed_file):
        return False
    FileIngestion.reset_for_reingest(unprocessed_file.bucket, unprocessed_file.file_path)
    return True


def made_ready(unprocessed_file: UnprocessedFile, *, only_overdue: bool = False) -> bool:
    """Leave a file of a ``find_unprocessed()`` result pending, for the caller to dispatch; False when it is not to be.

    An untracked file is admitted and registered, one to ingest again is reset, one written
    again is taken up. A pending file is ready as it is; with ``only_overdue``, only once its
    dispatched task must have been lost.
    """
    from georiva.ingestion.models import FileIngestion

    where = (unprocessed_file.bucket, unprocessed_file.file_path)
    if unprocessed_file.reason == "rewritten":
        return take_up_rewritten(unprocessed_file)
    if unprocessed_file.reason == "untracked":
        if not admit_untracked(unprocessed_file):
            return False
        FileIngestion.register(*where, reference_time=unprocessed_file.reference_time)
        return True
    if unprocessed_file.reason == "reingest":
        FileIngestion.reset_for_reingest(*where)
        return True
    return not only_overdue or FileIngestion.is_stale_pending(*where)


def ingest_unprocessed(found: list[UnprocessedFile]) -> int:
    """Queue Ingestion for each file of a find_unprocessed() result; how many. A pending one
    just has its lost dispatch sent again."""
    from georiva.ingestion import tasks
    from georiva.ingestion.models import FileIngestion

    queued = 0
    for unprocessed_file in found:
        if not made_ready(unprocessed_file):
            continue
        tasks.process_incoming_file.delay(
            file_path=unprocessed_file.file_path,
            origin_bucket=unprocessed_file.bucket,
            reference_time=(unprocessed_file.reference_time.isoformat() if unprocessed_file.reference_time else None),
        )
        FileIngestion.record_dispatched(unprocessed_file.bucket, unprocessed_file.file_path)
        queued += 1
    return queued


def reingest_records(records) -> int:
    """Queue reingestion for FileIngestion records: reset each (state,
    retries, results) and dispatch one processing task per file — the same
    plumbing the MinIO consumer and upload views use (PRD #217, #224)."""
    from georiva.ingestion import tasks
    from georiva.ingestion.models import FileIngestion

    count = 0
    for record in records:
        FileIngestion.reset_for_reingest(record.bucket, record.file_path)
        tasks.process_incoming_file.delay(
            file_path=record.file_path,
            origin_bucket=record.bucket,
            reference_time=(record.reference_time.isoformat() if record.reference_time else None),
        )
        count += 1
    return count


def settle_kept_sources(*, sweep: str) -> int:
    """Archive and delete the source of each completed file still waiting for it; how many are done.

    Left by a worker that stopped right after recording its ingestion, or by an archive
    bucket that refused the copy: then the source stays, and is tried again next time. That
    worker may not have told the file's model run of it either, so that is done first.
    """
    from georiva.events.context import use_context
    from georiva.ingestion.chains import context_for_revival
    from georiva.ingestion.models import FileIngestion
    from georiva.ingestion.service import IngestionService

    service = IngestionService()
    settled = 0
    for log in FileIngestion.get_unsettled():
        with use_context(context_for_revival(log.bucket, log.file_path, sweep)):
            log.record_missed_arrival()
        settled += service.settle_source(log)
    return settled


def fail_sourceless(found: list[UnprocessedFile], *, sweep: str) -> int:
    """Fail files long pending whose source is in no bucket; how many. ``found`` is the scan just made.

    The scan lists what is stored, so it never comes across them, and left pending they
    would hold every run of their catalog open (``run_closers.has_files_in_flight``).
    """
    import logging

    from georiva.events.context import use_context
    from georiva.ingestion.chains import context_for_revival
    from georiva.ingestion.models import FileIngestion

    stored = {(f.bucket, f.file_path) for f in found}
    failed = 0
    for log in FileIngestion.get_stale_pending():
        if (log.bucket, log.file_path) in stored:
            continue
        try:
            if not storage.bucket(log.bucket).exists(log.file_path):
                with use_context(context_for_revival(log.bucket, log.file_path, sweep)):
                    failed += log.fail_without_source()
        except Exception:
            logging.getLogger(__name__).exception("Could not look for %s/%s", log.bucket, log.file_path)
    return failed


def _with_records(bucket_type: str, paths: list[str], at_once: int = 500):
    """``(path, its record or None)`` for each of ``paths``, read ``at_once`` at a time: a bucket may hold thousands.

    Each batch is read as the scan reaches it, so a record is judged close to when it was read.
    """
    from georiva.ingestion.models import FileIngestion

    for start in range(0, len(paths), at_once):
        batch = paths[start : start + at_once]
        records = FileIngestion.objects.filter(bucket=bucket_type, file_path__in=batch)
        by_path = {record.file_path: record for record in records.prefetch_related("variables_written")}
        for path in batch:
            yield path, by_path.get(path)


def find_unprocessed(prefix: str | None = None) -> list[UnprocessedFile]:
    """Scan the incoming and sources buckets (optionally under a path
    prefix) and classify files needing Ingestion. Read-only: registers
    nothing, dispatches nothing."""
    from georiva.ingestion.models import FileIngestion
    from georiva.ingestion.rewrites import unread_write

    found = []
    for bucket_type in [BucketType.INCOMING, BucketType.SOURCES]:
        bucket = storage.bucket(bucket_type)
        listed = {}
        for f in bucket.list_files(recursive=True):
            path = f["path"]
            filename = Path(path).name

            if filename.startswith(".") or filename == ".keep":
                continue
            if prefix and not path.startswith(prefix):
                continue
            try:
                listed[path] = validate_path(path)
            except ValueError:
                continue

        for path, record in _with_records(bucket_type, list(listed)):
            if record is None:
                reason = "untracked"
            elif record.force_reingest or record.lost_its_data:
                # force_reingest wins regardless of status — matches the
                # pre-extraction sweep. Items forecast retention pruned are not lost (#499).
                reason = "reingest"
            elif record.status == FileIngestion.Status.PENDING:
                reason = "pending"
            elif unread_write(record, bucket) is not None:
                reason = "rewritten"
            else:
                continue

            found.append(
                UnprocessedFile(
                    bucket=bucket_type,
                    file_path=path,
                    reason=reason,
                    reference_time=listed[path].get("reference_time"),
                )
            )
    return found
