import logging

from georiva.config.celery import app
from georiva.events.tasks import EntryTask

logger = logging.getLogger(__name__)


@app.task(
    name="georiva.downloads.tasks.rewrite_assets_bucket_policy",
    base=EntryTask,
    bind=True,
    acks_late=True,
    # A change of Download access an admin made: nothing a file waits on (ADR
    # 0025). Idempotent, since it puts the whole policy generated from what is
    # committed now, so a retry or a second rewrite queued behind it is harmless.
    max_retries=3,
    default_retry_delay=30,
    queue="georiva-default",
)
def rewrite_assets_bucket_policy(self):
    """Put the assets bucket policy generated from every organisation's Download access (ADR 0057 §6)."""
    from django.conf import settings

    from georiva.downloads.bucket_policy import PolicyTooLarge, apply_assets_policy

    if settings.GEORIVA_STORAGE_BACKEND != "s3":
        return "No bucket policy: storage is not S3"

    try:
        prefixes = apply_assets_policy()
    except PolicyTooLarge as e:
        # Refused at save time; reaching here means two changes raced past the
        # check. The policy before stays whole rather than half-applied.
        logger.error("Assets bucket policy not rewritten, too large: %s", e)
        return f"Not applied: {e}"
    except Exception as e:
        raise self.retry(exc=e) from e
    logger.info("Assets bucket policy rewritten: %d restricted prefixes denied", len(prefixes))
    return f"{len(prefixes)} restricted prefixes denied"
