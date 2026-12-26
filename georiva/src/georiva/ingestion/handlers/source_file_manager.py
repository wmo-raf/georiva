"""
SourceFileManager — all raw-file I/O for a single ingestion run.

Owns:
  - Streaming download from origin bucket to a local temp directory
  - Archiving the raw file to georiva-archive, then deleting it, once its ingestion is recorded
"""

import logging
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

from georiva.core.storage import storage
from georiva.core.storage.path_resolution import resolve_org_catalog

if TYPE_CHECKING:
    from georiva.core.storage import Bucket
    from georiva.ingestion.models import FileIngestion

logger = logging.getLogger(__name__)


class SourceFileManager:
    """
    Handles the lifecycle of the raw source file during ingestion.
    """

    # =========================================================================
    # Download
    # =========================================================================

    @contextmanager
    def download_to_temp(self, origin: "Bucket", file_path: str, *, digest=None):
        """
        Stream a file from *origin* to a local temporary directory.

        Yields the local Path and cleans up automatically on exit.
        Streams in 8 MB chunks to keep memory flat regardless of file
        size — important for large files. ``digest``, a hashlib object, is fed what is read.
        """
        original_name = Path(file_path).name

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir) / original_name

            with origin.open(file_path, "rb") as src, open(tmp_path, "wb") as dst:
                while chunk := src.read(8 * 1024 * 1024):  # 8 MB chunks
                    dst.write(chunk)
                    if digest is not None:
                        digest.update(chunk)

            yield tmp_path

    # =========================================================================
    # After ingestion
    # =========================================================================

    def settle(self, log: "FileIngestion") -> bool:
        """
        Archive (where the catalog asks for it) and delete the source of a wholly ingested file.

        Called once the row says completed, never before: an interruption in between leaves
        a source too many, which the Sweep settles from here, rather than a row that waits
        for a file no longer there. Safe to repeat. Only the write that was ingested is
        touched: a sender may have written the key again, and that write is ingested next.

        When the archive refuses the copy, or the delete fails, the source stays, the row
        says why, and the Sweep tries again. Returns whether the source is settled.
        """
        origin = storage.bucket(log.bucket)
        step = "read back"
        try:
            catalog, _error = resolve_org_catalog(*log.file_path.split("/")[:2], require_active=False)
            stored = origin.version_of(log.file_path) if log.read_version else None
            if stored is not None and stored != log.read_version:
                logger.info("Written again since it was ingested, keeping the newer write: %s", log.file_path)
            elif stored is not None and catalog is None:
                # Nobody is left to say whether an archive copy is wanted.
                logger.warning("No catalog for an ingested file, keeping it: %s/%s", log.bucket, log.file_path)
            elif stored is not None:
                if catalog.archive_source_files and not log.archive_path:
                    step = "archived"
                    log.record_archived(self._archive(origin, log.file_path))
                step = "deleted"
                if not log.awaits_settling():
                    return False  # queued to be ingested again meanwhile: that ingestion needs it
                if not origin.delete_if_version(log.file_path, log.read_version):
                    logger.info("Written again since it was ingested, keeping the newer write: %s", log.file_path)
        except Exception as e:
            logger.warning("Source of %s/%s could not be %s", log.bucket, log.file_path, step, exc_info=True)
            log.record_unsettled(f"Ingested, but its source file could not be {step} and is kept in {log.bucket}: {e}")
            return False
        log.record_settled()
        return True

    @staticmethod
    def _archive(origin: "Bucket", file_path: str) -> str:
        """Copy the raw source file to georiva-archive; returns its path there."""
        archived = storage.archive_raw(origin, file_path)
        logger.info("Archived: %s/%s → archive/%s", origin.bucket_name, file_path, archived)
        return archived
