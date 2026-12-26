import logging

from celery import shared_task
from django.utils import timezone as dj_timezone
from django_celery_beat.models import IntervalSchedule

from georiva.config.celery import app
from georiva.core import retention
from georiva.events.tasks import ChainedTask, EntryTask, ReadSideTask
from georiva.utils.periodic import PeriodicSpec, register_periodic_tasks

logger = logging.getLogger(__name__)


@shared_task(
    name="georiva.core.tasks.prune_forecast_items",
    base=EntryTask,
    queue="georiva-default",
)
def prune_forecast_items():
    """Delete the forecast Items retention does not keep (``core/retention.py``), and what harvests noted of
    those they dropped themselves once nothing rests on it (``harvest/drops.py``)."""
    from georiva.harvest import drops

    now = dj_timezone.now()
    total_deleted = sum(retention.prune(collection, now) for collection in retention.prunable_collections())

    drops.tidy(now)

    logger.info("prune_forecast_items: removed %d items", total_deleted)
    return f"Pruned {total_deleted} forecast items"


@app.task(
    name="georiva.core.tasks.delete_run_items",
    base=ChainedTask,
    bind=True,
    acks_late=True,
    max_retries=0,
    # Cleanup an admin started: nothing a reader observes waits on it (ADR 0025,
    # ADR 0053 §8). Chained, so the audit log and the reopened runs name the
    # admin who confirmed it.
    queue="georiva-default",
)
def delete_run_items(self, collection_id: int, reference_time: str, user_id: int | None = None) -> int:
    """Delete every item of one model run of a collection (ADR 0053)."""
    from datetime import datetime

    from django.contrib.auth import get_user_model

    from georiva.core import item_deletion
    from georiva.core.models import Collection

    collection = Collection.objects.select_related("catalog").filter(pk=collection_id).first()
    if collection is None:
        return 0
    user = get_user_model().objects.filter(pk=user_id).first() if user_id else None
    items = item_deletion.items_of(collection, reference_time=datetime.fromisoformat(reference_time))
    return item_deletion.delete(collection, items, user=user)


@app.task(
    name="georiva.core.tasks.delete_asset_objects",
    base=ReadSideTask,
    bind=True,
    acks_late=True,
    max_retries=3,
    # Nothing a reader observes waits on freeing storage: the rows are already
    # gone. Idempotent — deleting a missing key is a success, and the guards
    # re-run on every attempt — so a retry never deletes what came back.
    queue="georiva-default",
)
def delete_asset_objects(self, hrefs: list[str], deleted_at: str) -> dict:
    """Delete the assets-bucket objects of Asset rows whose delete committed at
    ``deleted_at`` (ADR 0032). One chunk of ``asset_deletion.CHUNK_SIZE`` keys."""
    from datetime import datetime

    from georiva.core.storage.asset_deletion import delete_objects

    try:
        summary = delete_objects(hrefs, datetime.fromisoformat(deleted_at))
        if hrefs and summary["failed"] == len(hrefs):
            raise RuntimeError(f"every one of {len(hrefs)} deletions failed; storage looks unreachable")
    except Exception as exc:
        if self.request.retries >= self.max_retries:
            logger.error(
                "delete_asset_objects: gave up on %d object(s) after %d retries (%s); "
                "run cleanup_asset_orphans --all to reclaim them",
                len(hrefs),
                self.max_retries,
                exc,
            )
            raise
        raise self.retry(exc=exc, countdown=30 * 2**self.request.retries) from exc

    if summary["failed"]:
        logger.error(
            "delete_asset_objects: %d object(s) could not be deleted; run cleanup_asset_orphans --all to reclaim them",
            summary["failed"],
        )
    logger.info("delete_asset_objects: %s", summary)
    return summary


@app.task(
    name="georiva.core.tasks.recalculate_extents",
    base=ReadSideTask,
    bind=True,
    acks_late=True,
    max_retries=5,
    # Nothing waits on it: until it runs the extent is as wide as it was. Idempotent, and it may
    # wait for the writers of its collection, so not in the request or worker that deleted the Items.
    queue="georiva-default",
)
def recalculate_extents(self, collection_ids: list[int]) -> int:
    """Set each collection's extent to that of the Items it still holds (``core/extent_recalculation.py``)."""
    from django.db import OperationalError

    from georiva.core.models import Collection

    changed, held = 0, []
    for collection in Collection.objects.filter(pk__in=collection_ids):
        try:
            changed += collection.recalculate_extent()
        except OperationalError as exc:  # its writers held the row too long, or the database is away
            logger.warning("Could not recalculate the extent of %s yet: %s", collection.slug, exc)
            held.append((collection.pk, exc))
    if held:
        if self.request.retries >= self.max_retries:
            logger.error(
                "recalculate_extents: gave up on collection(s) %s; run the recalculate_extents command",
                [pk for pk, _ in held],
            )
        raise self.retry(args=([pk for pk, _ in held],), exc=held[0][1], countdown=30 * 2**self.request.retries)
    return changed


@app.task(
    name="georiva.core.tasks.settle_item_grids",
    base=ReadSideTask,
    bind=True,
    acks_late=True,
    max_retries=0,
    # Nothing waits on it: until it runs the Item covers more than it holds, and says no grid. Idempotent.
    queue="georiva-default",
)
def settle_item_grids(self, item_ids: list[int]) -> int:
    """Make Items that lost an Asset say what is true of those they still hold (``core/grids.py``)."""
    from georiva.core.grids import settle_items

    return settle_items(item_ids)


@app.on_after_finalize.connect
def setup_periodic_tasks(sender, **kwargs):
    register_periodic_tasks(
        [
            PeriodicSpec(
                "georiva.core.tasks.prune_forecast_items",
                "georiva.core.tasks.prune_forecast_items",
                60,
                IntervalSchedule.MINUTES,
            )
        ]
    )
