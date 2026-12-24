import json
import logging

import redis
from django.conf import settings
from django.db import transaction

from georiva.core.storage.path_resolution import catalog_slug_from_key, org_slug_from_key

logger = logging.getLogger(__name__)

CHANNEL = "ingestion:events"


def _get_redis():
    return redis.from_url(settings.REDIS_URL)


def file_ingestion_event(event_type: str, log) -> dict:
    """An event about ``log``, a ``FileIngestion``, carrying what a page needs to draw it."""
    return {
        "type": event_type,
        "org": org_slug_from_key(log.file_path),
        "id": log.pk,
        "status": log.status,
        "bucket": log.bucket,
        "file_path": log.file_path,
        "catalog": catalog_slug_from_key(log.file_path),
        "created_at": log.created_at.isoformat() if log.created_at else None,
        "updated_at": log.updated_at.isoformat() if log.updated_at else None,
        "error": log.error or "",
        "cancelled": log.was_cancelled,
        "partial": log.is_partial,
    }


def publish_file_status(bucket: str, file_path: str) -> None:
    """Tell open pages what status a file has now, once the change to it is committed."""
    from georiva.ingestion.models import FileIngestion

    def publish():
        log = FileIngestion.objects.filter(bucket=bucket, file_path=file_path).first()
        if log is not None:
            publish_update(file_ingestion_event("file_ingestion.status_changed", log))

    # robust: a page is never worth failing the file for.
    transaction.on_commit(publish, robust=True)


def publish_job_state(job) -> None:
    """Tell open pages a ``FileIngestionJob``'s state, why it ended, and the file it holds."""
    publish_update(
        {
            "type": "job.state_changed",
            "org": org_slug_from_key(job.file_path),
            "id": job.pk,
            "state": job.state,
            "error": job.error or "",
            # Set only once the job has locked the file: a second job for it, skipped, names none.
            "file_ingestion_id": job.file_ingestion_id,
        }
    )


def publish_update(event: dict) -> None:
    try:
        r = _get_redis()
        r.publish(CHANNEL, json.dumps(event))
    except Exception as e:
        logger.warning("Ingestion event publish failed: %s", e)
