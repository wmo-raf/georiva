"""What a card on the Feeds listing says under its row (#943): the feed's last
runs or deliveries as a strip of marks, oldest first, and when it next runs or
is next expected.

Read for one page of cards in a fixed number of queries, whatever its size:
one windowed read of runs for its pull and harvest feeds, one of deliveries for
its push feeds, one of the beat tasks that schedule its pull and harvest
feeds, one of the stage each Running feed's run is in (ADR 0031 §10), and one
of the model runs each pull and harvest feed has Stuck (ADR 0062).
"""

from dataclasses import dataclass
from datetime import datetime

from django.db.models import F, Window
from django.db.models.functions import RowNumber
from django.urls import reverse
from django.utils.timesince import timesince
from django.utils.translation import gettext as _
from django.utils.translation import ngettext
from django_celery_beat.models import PeriodicTask

from georiva.core.phases import current_phase
from georiva.ingestion.models import Delivery, RunIngestion
from georiva.sources.health import Health
from georiva.sources.models import FetchRun
from georiva.sources.tasks import schedule_name

#: How many marks a strip holds at most.
HISTORY_LENGTH = 20

#: Each outcome's colour, the health chips' own (``gfeed-mark--*``).
POSITIVE, WARNING, CRITICAL, GREY, INFO = "positive", "warning", "critical", "grey", "info"

_RUN_COLOURS = {
    FetchRun.Status.COMPLETED: POSITIVE,
    FetchRun.Status.FAILED: CRITICAL,
    FetchRun.Status.CANCELLED: GREY,
    FetchRun.Status.INTERRUPTED: GREY,
    FetchRun.Status.RUNNING: INFO,
}

#: By outcome, as the Deliveries tab colours them: an accepted file whose ingestion failed is a failure.
_DELIVERY_COLOURS = {
    Delivery.Outcome.INGESTED: POSITIVE,
    Delivery.Outcome.REJECTED: CRITICAL,
    Delivery.Outcome.INGESTION_FAILED: CRITICAL,
    Delivery.Outcome.PENDING: INFO,
}


@dataclass
class Mark:
    """One run or delivery on the strip."""

    colour: str
    #: What its tooltip says: the outcome and how long ago.
    label: str
    #: The run's own page, or the delivery's timeline.
    url: str = ""


def _ago(moment: datetime) -> str:
    # timesince says "1 week, 5 days"; on a mark the leading unit is enough.
    return timesince(moment).split(",")[0]


def _about(seconds: float) -> str:
    """A wait said to the nearest unit, for a "~": 1 h 59 min is "2 hours", not "1 hour"."""
    minutes = max(1, round(seconds / 60))
    if minutes < 60:
        return ngettext("%(n)d minute", "%(n)d minutes", minutes) % {"n": minutes}
    hours = round(minutes / 60)
    if hours < 48:
        return ngettext("%(n)d hour", "%(n)d hours", hours) % {"n": hours}
    days = round(hours / 24)
    return ngettext("%(n)d day", "%(n)d days", days) % {"n": days}


def _run_mark(run) -> Mark:
    status = FetchRun.Status(run["status"])
    colour = _RUN_COLOURS.get(status, GREY)
    label = status.label
    if status == FetchRun.Status.COMPLETED and run["files_failed"]:
        colour, label = WARNING, _("Completed, some files failed")
    elif status == FetchRun.Status.COMPLETED and run["files_not_published"] and not run["files_fetched"]:
        # Nothing wrong and nothing new: what it asked for is not out upstream yet (ADR 0070).
        colour, label = GREY, _("Waiting on upstream")
    return Mark(
        colour,
        _("%(outcome)s %(when)s ago") % {"outcome": label, "when": _ago(run["started_at"])},
        reverse("data_feed_fetch_run_detail", kwargs={"feed_pk": run["data_feed_id"], "run_pk": run["pk"]}),
    )


def _delivery_mark(delivery) -> Mark:
    outcome = Delivery.Outcome(delivery["outcome"])
    return Mark(
        _DELIVERY_COLOURS.get(outcome, GREY),
        _("%(outcome)s %(when)s ago") % {"outcome": outcome.label, "when": _ago(delivery["received_at"])},
        reverse("events_timeline", args=[delivery["correlation_id"]]),
    )


def _latest(queryset, partition, order):
    """The newest ``HISTORY_LENGTH`` rows of each ``partition``, in one query."""
    return queryset.annotate(position=Window(RowNumber(), partition_by=F(partition), order_by=F(order).desc())).filter(
        position__lte=HISTORY_LENGTH
    )


def _strips(rows, queryset, partition, order, fields, mark):
    """Each row's marks, oldest first, keyed by its feed's pk."""
    ids = [row.feed.pk for row in rows]
    if not ids:
        return {}
    strips = {pk: [] for pk in ids}
    for record in _latest(queryset.filter(**{f"{partition}__in": ids}), partition, order).values(partition, *fields):
        strips[record[partition]].append(record)
    # Read newest first; the strip reads oldest first, newest on the right.
    return {pk: [mark(record) for record in reversed(records)] for pk, records in strips.items()}


def _schedules(rows):
    """When each pull and harvest feed next runs, keyed by the feed's pk.

    Its beat task wakes it at the shortest interval among the feed and its
    collection links (``sources/tasks.py``), but a wake-up runs only the
    collections whose own interval has passed. So the feed next runs at the first
    wake-up at or after its soonest collection is due.
    """
    names = {schedule_name(row.feed.pk): row.feed.pk for row in rows}
    if not names:
        return {}
    wakes = {}
    for task in PeriodicTask.objects.filter(name__in=names, enabled=True, interval__isnull=False).select_related(
        "interval"
    ):
        since = task.last_run_at or task.start_time or task.date_changed
        if since is not None:
            every = task.interval.schedule.run_every
            wakes[names[task.name]] = (since + every, every)
    due = _soonest_due({row.feed.pk: row.feed for row in rows if row.feed.pk in wakes}, wakes)
    schedules = {}
    for pk, (wake, every) in wakes.items():
        if (soonest := due.get(pk)) is not None and soonest > wake and every:
            # Whole wake-ups from the next one to the first at or after it is due.
            wake += every * -((wake - soonest) // every)
        schedules[pk] = wake
    return schedules


def _soonest_due(feeds, wakes):
    """When each feed's soonest collection is next due, keyed by the feed's pk;
    absent for a feed with no collections, or one with a collection that never ran.

    Due as `DataFeedCollectionLink.is_due` has it: half a wake-up early, so the
    wake-up shown is the one that will run it."""
    from georiva.sources.models import DataFeedCollectionLink

    due, never_ran = {}, set()
    for link in DataFeedCollectionLink.objects.filter(data_feed_id__in=feeds).non_polymorphic():
        link.data_feed = feeds[link.data_feed_id]
        every = wakes[link.data_feed_id][1]
        at = link.next_due_at(every.total_seconds() / 60)
        if at is None:
            never_ran.add(link.data_feed_id)
            continue
        due[link.data_feed_id] = min(due.get(link.data_feed_id, at), at)
    return {pk: at for pk, at in due.items() if pk not in never_ran}


def _stages(rows):
    """The stage each Running feed's newest running run is in, keyed by the feed's pk."""
    ids = [row.feed.pk for row in rows if row.health is Health.RUNNING]
    if not ids:
        return {}
    stages = {}
    for feed_id, phases in (
        FetchRun.objects.filter(data_feed_id__in=ids, status=FetchRun.Status.RUNNING)
        .order_by("data_feed_id", "-started_at")
        .distinct("data_feed_id")
        .values_list("data_feed_id", "phases")
    ):
        stages[feed_id] = current_phase(phases)
    return stages


@dataclass
class Stuck:
    """A feed's Stuck model runs (ADR 0062): how many, and the newest one's page."""

    count: int
    url: str

    @property
    def label(self):
        return ngettext("%(n)d run stuck", "%(n)d runs stuck", self.count) % {"n": self.count}


def _stuck(rows):
    """Each pull and harvest feed's Stuck model runs, keyed by the feed's pk: read
    from the Shortfall a harvest recorded, never worked out here."""
    ids = [row.feed.pk for row in rows]
    if not ids:
        return {}
    newest = {}
    counts = {}
    for feed_id, run_pk in (
        RunIngestion.objects.filter(RunIngestion.stuck_q(), collection__feed_links__data_feed_id__in=ids)
        .order_by("-reference_time")
        .values_list("collection__feed_links__data_feed_id", "pk")
    ):
        newest.setdefault(feed_id, run_pk)
        counts[feed_id] = counts.get(feed_id, 0) + 1
    return {
        feed_id: Stuck(counts[feed_id], reverse("run_ingestion_detail", args=[run_pk]))
        for feed_id, run_pk in newest.items()
    }


def _stage_label(stage):
    """ "Indexing items · 120 / 340", or the stage's name alone when it has no total."""
    if stage is None:
        return _("running now")
    if stage.get("total"):
        return f"{stage['name']} · {stage.get('position', 0)} / {stage['total']}"
    return stage["name"]


def _next_label(row, next_at, now, stage=None):
    if row.is_inactive:
        return ""
    if row.health is Health.RUNNING:
        return _stage_label(stage)
    if next_at is None:
        return ""
    if next_at <= now:
        # A late push feed is already Overdue on its chip.
        return "" if row.kind == "push" else _("due now")
    when = _about((next_at - now).total_seconds())
    if row.kind == "push":
        return _("next expected in ~%(when)s") % {"when": when}
    return _("next run in ~%(when)s") % {"when": when}


def attach_history(rows, now):
    """Give each row of a page its strip, its strip's label and when it next runs."""
    pulled = [row for row in rows if row.kind != "push"]
    pushed = [row for row in rows if row.kind == "push"]
    runs = _strips(
        pulled,
        FetchRun.objects.all(),
        "data_feed_id",
        "started_at",
        ("pk", "status", "started_at", "files_failed", "files_not_published", "files_fetched"),
        _run_mark,
    )
    deliveries = _strips(
        pushed,
        Delivery.objects.with_outcome(),
        "push_feed_id",
        "received_at",
        ("outcome", "received_at", "correlation_id"),
        _delivery_mark,
    )
    schedules = _schedules(pulled)
    stages = _stages(pulled)
    stuck = _stuck(pulled)

    for row in pulled:
        row.history = runs.get(row.feed.pk, [])
        row.stuck = stuck.get(row.feed.pk)
        row.next_at, row.stage = schedules.get(row.feed.pk), stages.get(row.feed.pk)
        row.next_label = _next_label(row, row.next_at, now, row.stage)
    for row in pushed:
        row.history = deliveries.get(row.feed.pk, [])
        interval, since = row.feed.expected_interval, row.feed.overdue_reference()
        row.next_at = since + interval if interval and since else None
        row.next_label = _next_label(row, row.next_at, now)
