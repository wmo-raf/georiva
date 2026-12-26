import logging

from django_celery_beat.models import IntervalSchedule

from georiva.config.celery import app
from georiva.events.tasks import EntryTask, SweepTask
from georiva.utils.periodic import PeriodicSpec, register_periodic_tasks

logger = logging.getLogger(__name__)

RECONCILE = "georiva.downloads.tasks.reconcile_assets_bucket_policy"


@app.task(
    name="georiva.downloads.tasks.rewrite_assets_bucket_policy",
    base=EntryTask,
    bind=True,
    acks_late=True,
    # A change of Download access an admin made: nothing a file waits on (ADR
    # 0025). Idempotent, since it puts the whole policy generated from what is
    # committed now, and one writer at a time does, so a retry or a second
    # rewrite beside it is harmless.
    max_retries=3,
    default_retry_delay=30,
    queue="georiva-default",
)
def rewrite_assets_bucket_policy(self):
    """Put the assets bucket policy generated from every organisation's Download access (ADR 0057 §6)."""
    from django.conf import settings

    from georiva.downloads.applied_policy import record_not_applied
    from georiva.downloads.bucket_policy import PolicyTooLarge, apply_assets_policy

    if settings.GEORIVA_STORAGE_BACKEND != "s3":
        return "No bucket policy: storage is not S3"

    try:
        prefixes = apply_assets_policy()
    except PolicyTooLarge as e:
        # Refused at save time; reaching here means two changes raced past the
        # check. The policy before stays whole rather than half-applied.
        logger.error("Assets bucket policy not rewritten, too large: %s", e)
        record_not_applied(e)
        return f"Not applied: {e}"
    except Exception as e:
        if self.request.retries >= self.max_retries:
            logger.error("Assets bucket policy not rewritten, left to the periodic reconcile: %s", e)
            record_not_applied(e)
            raise
        raise self.retry(exc=e) from e
    logger.info("Assets bucket policy rewritten: %d restricted prefixes denied", len(prefixes))
    return f"{len(prefixes)} restricted prefixes denied"


@app.task(
    name=RECONCILE,
    base=SweepTask,
    sweep_name="assets_bucket_policy",
    # The safety net of the rewrite above: a sweep, so never behind the work it recovers (ADR 0025).
    queue="georiva-default",
)
def reconcile_assets_bucket_policy():
    """Put the policy again, whatever became of the rewrites, and record it when that cannot be done.

    Put rather than compared: it is one small idempotent call, and it also undoes
    a policy changed or lost in storage itself. Its next run is its retry.
    """
    from django.conf import settings

    from georiva.downloads.applied_policy import record_not_applied
    from georiva.downloads.bucket_policy import apply_assets_policy

    if settings.GEORIVA_STORAGE_BACKEND != "s3":
        return "No bucket policy: storage is not S3"

    try:
        prefixes = apply_assets_policy()
    except Exception as e:
        logger.error("Assets bucket policy could not be applied: %s", e)
        record_not_applied(e)
        return f"Not applied: {e}"
    return f"{len(prefixes)} restricted prefixes denied"


@app.on_after_finalize.connect
def setup_periodic_tasks(sender, **kwargs):
    register_periodic_tasks([PeriodicSpec(RECONCILE, RECONCILE, 5, IntervalSchedule.MINUTES)])
