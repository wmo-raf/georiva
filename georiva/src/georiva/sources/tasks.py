import json
import logging

from celery import shared_task
from django.db.models import Min
from django_celery_beat.models import IntervalSchedule, PeriodicTask

from georiva.config.celery import app
from georiva.events.tasks import ChainedTask, EntryTask, SweepTask
from georiva.utils.periodic import PeriodicSpec, interval_schedule, register_periodic_tasks

logger = logging.getLogger(__name__)


@app.task(
    name="georiva.sources.tasks.sweep_stale_fetch_runs",
    base=SweepTask,
    sweep_name="stale_fetch_runs",
    queue="georiva-default",
)
def sweep_stale_fetch_runs():
    """
    Recovery sweep: mark FetchRuns stuck in RUNNING past the staleness threshold
    as INTERRUPTED, reap wedged LoaderJobs, and dispatch every run whose retry is
    due. See acquisition_recovery for the full policy.
    """
    from georiva.sources.acquisition_recovery import sweep_stale_fetch_runs

    return sweep_stale_fetch_runs()


@app.task(
    name="georiva.sources.tasks.retry_fetched_file",
    base=ChainedTask,
    queue="georiva-ingestion",
    bind=True,
    acks_late=True,
    max_retries=0,
)
def retry_fetched_file(self, fetched_file_id):
    """
    Per-file re-fetch (PRD #217): re-fetch one FetchedFile in place. An
    impossible retry (record gone, no stored request) is logged and dropped —
    max_retries=0 per the ingestion-task convention.
    """
    from georiva.sources.acquisition_retry import RetryNotPossible, retry_fetch
    from georiva.sources.models import FetchedFile

    try:
        fetched_file = FetchedFile.objects.get(pk=fetched_file_id)
    except FetchedFile.DoesNotExist:
        logger.warning("retry_fetched_file: record %s gone", fetched_file_id)
        return

    try:
        retry_fetch(fetched_file)
    except RetryNotPossible as exc:
        logger.warning("retry_fetched_file: %s not retried: %s", fetched_file_id, exc)


@app.on_after_finalize.connect
def setup_stale_fetch_run_sweep_beat(sender, **kwargs):
    """Register the recovery sweep (mirror of the scheduled-product beat)."""
    register_periodic_tasks(
        [
            PeriodicSpec(
                "georiva.sources.sweep_stale_fetch_runs",
                "georiva.sources.tasks.sweep_stale_fetch_runs",
                5,
                IntervalSchedule.MINUTES,
            )
        ],
        # DB may be unavailable at import/finalize time
        log=logger.debug,
    )


@shared_task(
    bind=True,
    name="georiva.sources.tasks.run_data_feed_loader",
    base=EntryTask,
    queue="georiva-ingestion",
)
def run_data_feed_loader(self, data_feed_id):
    """
    Start a DataFeed's tick: run its first due collection, then hand the rest on.

    Each collection link carries its own interval_minutes and last_run_at, so
    different collections in the same feed can run at different cadences.  The
    task fires at the feed's global interval (the shortest cadence), and
    link.is_due() gates each individual collection.

    One collection per task (#1036): `georiva-ingestion` runs one pool process,
    so a tick that fetched every collection in one task kept every file it
    fetched, and every other feed's, waiting for extraction until it ended. Each
    task enqueues the next behind the extractions its own fetch set off.
    """
    from georiva.events.context import update_context
    from georiva.sources.models import DataFeedCollectionLink

    data_feed = _active_feed(data_feed_id)
    if data_feed is None:
        return None

    # An entry point: the chain this fetch starts belongs to the feed's organisation.
    update_context(organisation_id=data_feed.catalog.organisation_id)

    link_ids = list(DataFeedCollectionLink.objects.filter(data_feed=data_feed).values_list("pk", flat=True))
    return _run_next_due_collection(data_feed, link_ids, source_down=None)


@shared_task(
    bind=True,
    name="georiva.sources.tasks.continue_data_feed_tick",
    base=ChainedTask,
    queue="georiva-ingestion",
)
def continue_data_feed_tick(self, data_feed_id, link_ids, source_down=None):
    """
    Carry a feed's tick on to its next due collection among `link_ids` (#1036).

    Due-ness is asked again here, not when the tick began: a collection another
    tick has run since is no longer due, and is passed over. `source_down`, when
    set, is why an earlier collection of this tick found the source unavailable:
    the rest are then not attempted against it.
    """
    data_feed = _active_feed(data_feed_id)
    if data_feed is None:
        return None
    return _run_next_due_collection(data_feed, link_ids, source_down=source_down)


def _active_feed(data_feed_id):
    """The feed, unless it has been switched off or deleted."""
    from georiva.sources.models import DataFeed

    return DataFeed.objects.filter(pk=data_feed_id, is_active=True).first()


def _run_next_due_collection(data_feed, link_ids, *, source_down):
    """Run the first due collection among `link_ids` and enqueue the tick's rest.

    Collections not due are passed over in the same task: asking costs nothing.
    Once one collection's run finds the source unavailable, the rest of this
    tick does not ask it again: each remaining due collection's run ends at once.
    """
    from georiva.sources.models import DataFeedCollectionLink

    links = DataFeedCollectionLink.objects.filter(data_feed=data_feed).select_related("collection", "data_feed")
    by_pk = {link.pk: link for link in links.filter(pk__in=link_ids)}

    for i, link_id in enumerate(link_ids):
        link = by_pk.get(link_id)
        if link is None:
            continue  # unlinked since the tick began
        real_link = link.get_real_instance()
        if not real_link.is_due():
            logger.debug("Skipping collection %s (not due yet)", real_link.collection.slug)
            continue

        collection = real_link.collection
        loader = data_feed.get_loader(collection)
        if source_down:
            result = loader.record_not_attempted(f"not attempted: {source_down}")
        else:
            result = loader.run()
            if result.source_unavailable:
                source_down = f"source unavailable — aborted in {collection.name}"

        rest = link_ids[i + 1 :]
        if rest:
            continue_data_feed_tick.delay(data_feed.pk, rest, source_down)
        return result.to_dict()

    return None


def create_or_update_data_feed_periodic_task(data_feed):
    """Create/update one PeriodicTask per DataFeed (not per collection)."""
    name = f"georiva.sources.tasks.run_data_feed_loader:{data_feed.pk}"
    # The feed's own species decides which task its schedule fires.
    data_feed = data_feed.get_real_instance()

    options = {
        "task": data_feed.run_task_name,
        "enabled": False,
        "args": json.dumps([data_feed.pk]),
        "interval": None,
    }

    data_feed_collections = (
        data_feed.get_collection_link_model().objects.filter(data_feed=data_feed).select_related("collection")
    )

    if data_feed_collections.exists():
        # Fire at the shortest effective interval so no collection is starved.
        # Per-collection overrides can be shorter than the feed's global interval.
        min_override = data_feed_collections.aggregate(m=Min("interval_minutes"))["m"]
        min_interval = min(x for x in [data_feed.interval_minutes, min_override] if x is not None)

        options["interval"] = interval_schedule(min_interval, IntervalSchedule.MINUTES)

        if data_feed.is_active:
            options["enabled"] = True

    if options.get("interval"):
        PeriodicTask.objects.update_or_create(name=name, defaults=options)


def update_collection_data_feed_periodic_task(sender, instance, **kwargs):
    from georiva.core.models import Collection
    from georiva.sources.models import DataFeed

    if isinstance(instance, Collection):
        for link in instance.feed_links.select_related("data_feed"):
            create_or_update_data_feed_periodic_task(link.data_feed)
    elif isinstance(instance, DataFeed):
        create_or_update_data_feed_periodic_task(instance)


def update_link_data_feed_periodic_task(sender, instance, **kwargs):
    """Recalculate the PeriodicTask interval when a collection link is saved or deleted."""
    from georiva.sources.models import DataFeed

    try:
        data_feed = DataFeed.objects.get(pk=instance.data_feed_id)
    except DataFeed.DoesNotExist:
        return  # parent DataFeed is being cascade-deleted; nothing to update
    create_or_update_data_feed_periodic_task(data_feed)
