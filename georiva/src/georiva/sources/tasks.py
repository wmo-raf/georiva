import json
import logging

from celery import shared_task
from django_celery_beat.models import IntervalSchedule, PeriodicTask

from georiva.config.celery import app
from georiva.events.tasks import ChainedTask, EntryTask, SweepTask
from georiva.utils.periodic import PeriodicSpec, interval_schedule, register_periodic_tasks

logger = logging.getLogger(__name__)

#: A fetch is acknowledged as it starts, so one whose worker is killed or stopped is never
#: brought back by the broker: the recovery sweep interrupts its run and retries it, a
#: bounded number of times (ADR 0071).
RECOVERED_BY_SWEEP = {"acks_late": False, "reject_on_worker_lost": False}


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
    # A file that kills the worker would kill it again, from the head of the queue; the
    # recovery sweep fails the record it leaves Fetching (ADR 0071).
    reject_on_worker_lost=False,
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
    **RECOVERED_BY_SWEEP,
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
    from georiva.sources.feed_tick import FeedTick

    tick = FeedTick.begin(data_feed_id)
    if tick is None:
        return None

    # An entry point: the chain this fetch starts belongs to the feed's organisation.
    update_context(organisation_id=tick.data_feed.catalog.organisation_id)
    return _run_and_hand_on(tick)


@shared_task(
    bind=True,
    name="georiva.sources.tasks.continue_data_feed_tick",
    base=ChainedTask,
    queue="georiva-ingestion",
    **RECOVERED_BY_SWEEP,
)
def continue_data_feed_tick(self, data_feed_id, link_ids, source_down_in=None):
    """
    Carry a feed's tick on to its next due collection among `link_ids` (#1036).

    `source_down_in`, when set, names the collection of this tick that found the
    source unavailable: the rest are then not attempted against it.
    """
    from georiva.sources.feed_tick import FeedTick

    tick = FeedTick.resume(data_feed_id, link_ids, source_down_in)
    if tick is None:
        return None
    return _run_and_hand_on(tick)


def _run_and_hand_on(tick):
    """Run the tick's next due collection, and enqueue what is left of it."""
    result, rest = tick.run_next()
    if rest is not None:
        continue_data_feed_tick.delay(*rest.task_args())
    return result


def schedule_name(data_feed_id) -> str:
    """The name of a feed's PeriodicTask, whatever the feed's species."""
    return f"georiva.sources.tasks.run_data_feed_loader:{data_feed_id}"


def create_or_update_data_feed_periodic_task(data_feed):
    """Create/update one PeriodicTask per DataFeed (not per collection)."""
    name = schedule_name(data_feed.pk)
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
        options["interval"] = interval_schedule(data_feed.wake_interval_minutes(), IntervalSchedule.MINUTES)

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


def delete_data_feed_periodic_task(sender, instance, **kwargs):
    """A deleted feed's schedule goes with it, or beat fires it for good (#1076)."""
    PeriodicTask.objects.filter(name=schedule_name(instance.pk)).delete()


def update_link_data_feed_periodic_task(sender, instance, **kwargs):
    """Recalculate the PeriodicTask interval when a collection link is saved or deleted."""
    from georiva.sources.models import DataFeed

    try:
        data_feed = DataFeed.objects.get(pk=instance.data_feed_id)
    except DataFeed.DoesNotExist:
        return  # parent DataFeed is being cascade-deleted; nothing to update
    create_or_update_data_feed_periodic_task(data_feed)
