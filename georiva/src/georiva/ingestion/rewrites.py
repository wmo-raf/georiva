"""A key written again after its file was ingested, or failed (#1074).

The two buckets differ in what a new write means. One in ``incoming`` was sent, and is
ingested whatever it holds (ADR 0034). One in ``sources`` was fetched, and a source that
plans its latest run at every tick fetches the same files again and again: a file already
ingested is ingested again only if it changed, and otherwise its copy is deleted, since
nothing else would ever take it out of the bucket.

Whether it changed is read from its content, never from the write: every write has a
version of its own (``Bucket.version_of``). The same ETag is the same content, and costs one
request; it also answers for files ingested before their digest was recorded, whose
``read_version`` holds it. A different ETag proves nothing, as a multipart upload's
depends on the size of its parts, so then the SHA-256 recorded when the file was ingested is
compared. With neither, the file counts as changed: ingesting it once too often loses nothing.
"""

import enum
import logging
from pathlib import Path

from django.db.models import Q

from georiva.core.storage import BucketType, storage
from georiva.core.storage.manager import Bucket, content_digest
from georiva.ingestion.models import FileIngestion

logger = logging.getLogger(__name__)


class TakenUp(enum.Enum):
    #: Waiting to be ingested; whoever asked dispatches it.
    TO_INGEST = "to_ingest"
    #: Unchanged since it was ingested: the copy is deleted, or kept for its archive or a Reingest.
    UNCHANGED = "unchanged"
    #: Nothing there that the last ingestion did not read, or one is running and will ask itself.
    NOTHING_NEW = "nothing_new"


def unread_write(log: FileIngestion, bucket: Bucket, *, just_written: bool = False) -> str | None:
    """Which write is stored under the key of a file that has ended, if its last attempt never read it.

    An attempt that recorded no write leaves the clock to tell, for a failed file, and
    nothing for a completed one: it ended before writes were recorded, and what is stored may
    be the very file it read and kept. ``just_written`` says the caller knows it is not.
    """
    if log.status not in (FileIngestion.Status.COMPLETED, FileIngestion.Status.FAILED):
        return None
    stored = bucket.version_of(log.file_path)
    if stored is None or stored == log.read_version:
        return None
    if log.read_version or just_written:
        return stored
    if log.status == FileIngestion.Status.COMPLETED:
        return None
    ended_at = log.last_ended_at()
    written_at = bucket.written_at(log.file_path) if ended_at else None
    return stored if written_at is not None and written_at > ended_at else None


def take_up_fetched_again(file_path: str, *, just_written: bool = False, local_copy: Path | None = None) -> TakenUp:
    """Decide what becomes of a file in ``sources`` whose key was written again.

    Asked by everyone who may notice the write: the Loader that made it, its Bucket
    notification, the Sweep, and an ingestion of the key ending. Whoever is first decides,
    and the others then find nothing new, or a file waiting. ``local_copy`` is the file just
    written, to spare reading it back.
    """
    log = FileIngestion.objects.filter(bucket=BucketType.SOURCES, file_path=file_path).first()
    if log is None:
        return TakenUp.NOTHING_NEW
    if log.status == FileIngestion.Status.PENDING:
        return TakenUp.TO_INGEST

    bucket = storage.bucket(BucketType.SOURCES)
    stored = unread_write(log, bucket, just_written=just_written)
    if stored is None:
        return TakenUp.NOTHING_NEW

    if (
        log.status == FileIngestion.Status.COMPLETED
        and not log.force_reingest
        and not log.lost_its_data
        and _holds_what_was_ingested(log, bucket, stored, local_copy)
    ):
        if log.record_unchanged_copy(stored):
            logger.info("Fetched again unchanged, deleting the copy: %s", file_path)
            bucket.delete_if_version(file_path, stored)
        return TakenUp.UNCHANGED

    logger.info("Written again since its last ingestion ended, ingesting the new write: %s", file_path)
    # Only as it was read above: comparing takes a while, and another may have had it ingested since.
    as_read = Q(
        status=log.status,
        completed_at=log.completed_at,
        retry_count=log.retry_count,
        read_version=log.read_version,
    )
    if FileIngestion.reset_for_reingest(BucketType.SOURCES, file_path, only_if=as_read):
        return TakenUp.TO_INGEST
    log.refresh_from_db(fields=["status"])
    return TakenUp.TO_INGEST if log.status == FileIngestion.Status.PENDING else TakenUp.NOTHING_NEW


def _holds_what_was_ingested(log: FileIngestion, bucket: Bucket, stored: str, local_copy: Path | None) -> bool:
    if bucket.same_etag(stored, log.read_version):
        return True
    if not log.read_digest:
        return False
    if local_copy is None:
        return bucket.digest(log.file_path) == log.read_digest
    with open(local_copy, "rb") as copy:
        return content_digest(copy) == log.read_digest
