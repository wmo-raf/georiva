"""A feed's month: its runs or deliveries day by day, on the Runs or Deliveries tab's Calendar
view. What a day of a feed holds is read here; how a day is judged and drawn is
``month_calendar``'s.

A pull or harvest feed's day is its runs that began that day. A retried run and its retries
are one run, judged by the last of them, on the day the first began; a cancelled run is left
out of the colour. A pull feed's day also holds the files whose ingestion began that day,
under its catalog's prefix, as its Ingestions tab lists them. A push feed's day is its
deliveries received that day.

Read in a fixed number of queries whatever the month holds: a pull feed's runs, the last run
before the month, its ingestions by day; a push feed's deliveries and the last before the
month.
"""

from collections import Counter, defaultdict
from datetime import timedelta

from django.db.models import Count, Max, Min
from django.db.models.functions import TruncDate
from django.template.defaultfilters import filesizeformat
from django.utils import timezone
from django.utils.http import urlencode
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy, ngettext

from . import month_calendar as mc

#: A retry can begin after its month ends; runs this far into the next month are read for them.
RETRY_TAIL = timedelta(days=2)

# A run's outcome on the calendar. Interrupted is a failure: a worker died.
WITH_DATA, NOTHING_NEW, PARTIAL, FAILED, INTERRUPTED, RUNNING, CANCELLED = (
    "with_data",
    "nothing_new",
    "partial",
    "failed",
    "interrupted",
    "running",
    "cancelled",
)
RUN_GROUPS = {
    WITH_DATA: mc.SUCCESS,
    NOTHING_NEW: mc.NOTHING,
    PARTIAL: mc.PARTIAL,
    FAILED: mc.FAILURE,
    INTERRUPTED: mc.FAILURE,
    RUNNING: mc.IN_PROGRESS,
    CANCELLED: mc.IGNORED,
}
#: The hover's order and words.
RUN_WORDS = {
    WITH_DATA: gettext_lazy("with data"),
    NOTHING_NEW: gettext_lazy("nothing new"),
    PARTIAL: gettext_lazy("partial"),
    FAILED: gettext_lazy("failed"),
    INTERRUPTED: gettext_lazy("interrupted"),
    RUNNING: gettext_lazy("running"),
    CANCELLED: gettext_lazy("cancelled"),
}

INGESTED, REJECTED, INGESTION_FAILED, PENDING = "ingested", "rejected", "ingestion_failed", "pending"
DELIVERY_GROUPS = {
    INGESTED: mc.SUCCESS,
    REJECTED: mc.FAILURE,
    INGESTION_FAILED: mc.FAILURE,
    PENDING: mc.IN_PROGRESS,
}
DELIVERY_WORDS = {
    INGESTED: gettext_lazy("ingested"),
    REJECTED: gettext_lazy("rejected"),
    INGESTION_FAILED: gettext_lazy("ingestion failed"),
    PENDING: gettext_lazy("pending"),
}


def run_outcome(run, *, fetches_files):
    """One run's outcome, from its status and counts (a dict of FetchRun's values)."""
    from georiva.sources.models import FetchRun

    status = run["status"]
    if status == FetchRun.Status.COMPLETED:
        if fetches_files:
            if run["files_failed"]:
                return PARTIAL
            return WITH_DATA if run["files_fetched"] else NOTHING_NEW
        changed = run["harvest_indexed"] + run["harvest_updated"] + run["harvest_removed"]
        return WITH_DATA if changed else NOTHING_NEW
    return {
        FetchRun.Status.FAILED: FAILED,
        FetchRun.Status.INTERRUPTED: INTERRUPTED,
        FetchRun.Status.RUNNING: RUNNING,
        FetchRun.Status.CANCELLED: CANCELLED,
    }[status]


def _chains(runs):
    """Each retry chain in ``runs``, as its runs in order, the last the one it is judged by.

    A retry is counted with the run it retries; one retrying a run of an earlier month is that
    month's, and is not a chain here."""
    retries = defaultdict(list)
    for run in runs:
        if run["resumed_from_id"] is not None:
            retries[run["resumed_from_id"]].append(run)
    chains = []
    for run in runs:
        if run["resumed_from_id"] is not None:
            continue
        chain = [run]
        while retries.get(chain[-1]["pk"]):
            chain.append(max(retries[chain[-1]["pk"]], key=lambda r: (r["started_at"], r["pk"])))
        chains.append(chain)
    return chains


def _ensure(tallies, day):
    if day not in tallies:
        tallies[day] = mc.Tally()
    return tallies[day]


def _note_latest(tally, moment):
    tally.latest = moment if tally.latest is None else max(tally.latest, moment)


def pull_tallies(feed, real_feed, start, end):
    """Date → Tally for ``feed``'s runs that began in [start, end), and the hover's extras."""
    from georiva.ingestion.models import FileIngestion
    from georiva.sources.models import FetchRun

    fetches_files = real_feed.fetches_files
    runs = list(
        FetchRun.objects.filter(data_feed=feed, started_at__gte=start, started_at__lt=end + RETRY_TAIL)
        .order_by("started_at", "pk")
        .values(
            "pk",
            "resumed_from_id",
            "status",
            "started_at",
            "files_fetched",
            "files_failed",
            "harvest_indexed",
            "harvest_updated",
            "harvest_removed",
        )
    )
    tallies = {}
    extras = defaultdict(Counter)
    for chain in _chains(runs):
        first = chain[0]
        if first["started_at"] >= end:
            continue
        day = mc.utc_day(first["started_at"])
        tally = _ensure(tallies, day)
        outcome = run_outcome(chain[-1], fetches_files=fetches_files)
        tally.outcomes[outcome] += 1
        _note_latest(tally, first["started_at"])
        if len(chain) > 1 and RUN_GROUPS[outcome] in (mc.SUCCESS, mc.NOTHING, mc.PARTIAL):
            extras[day]["recovered"] += 1
        extras[day]["files"] += sum(run["files_fetched"] for run in chain)
        extras[day]["items"] += sum(run["harvest_indexed"] for run in chain)

    if fetches_files:
        ingestions = (
            FileIngestion.objects.filter(
                file_path__startswith=f"{feed.catalog.storage_prefix}/", created_at__gte=start, created_at__lt=end
            )
            .filter(status__in=[FileIngestion.Status.FAILED, FileIngestion.Status.COMPLETED])
            .annotate(day=TruncDate("created_at", tzinfo=mc.UTC))
            .values("day", "status")
            .annotate(n=Count("pk"))
            .order_by()
        )
        for row in ingestions:
            tally = tallies.get(row["day"])
            if tally is None:
                continue  # Files from runs of an earlier day, or none of this feed's runs: not a run's day.
            if row["status"] == FileIngestion.Status.FAILED:
                tally.ingest_failed += row["n"]
            else:
                tally.ingest_ok += row["n"]
    return tallies, extras


def _counts_line(tally, words, noun):
    """ "4 runs: 3 with data, 1 failed", in ``words``' order; ``noun(n)`` says "4 runs"."""
    parts = [f"{tally.outcomes[outcome]} {word}" for outcome, word in words.items() if tally.outcomes.get(outcome)]
    return f"{noun(sum(tally.outcomes.values()))}: " + ", ".join(parts)


def _runs(n):
    return ngettext("%(n)d run", "%(n)d runs", n) % {"n": n}


def _deliveries(n):
    return ngettext("%(n)d delivery", "%(n)d deliveries", n) % {"n": n}


def _pull_words(real_feed, extras):
    fetches_files = real_feed.fetches_files

    def words(day, tally):
        lines = [_counts_line(tally, RUN_WORDS, _runs)]
        extra = extras.get(day, Counter())
        if fetches_files:
            n = extra["files"]
            lines.append(ngettext("%(n)s file", "%(n)s files", n) % {"n": f"{n:,}"})
        else:
            n = extra["items"]
            lines.append(ngettext("%(n)s item indexed", "%(n)s items indexed", n) % {"n": f"{n:,}"})
        if extra["recovered"]:
            n = extra["recovered"]
            lines.append(_("%(n)d recovered after retry") % {"n": n})
        if tally.ingest_failed:
            n = tally.ingest_failed
            lines.append(ngettext("%(n)d file failed to ingest", "%(n)d files failed to ingest", n) % {"n": n})
        return lines

    return words


def _expected_runs(feed):
    """How many runs a day the schedule asks for: each collection's share at its own interval."""
    intervals = [link.effective_interval for link in feed.collection_links.all()] or [feed.interval_minutes]
    return sum(1440 / minutes for minutes in intervals if minutes)


def _urls(list_url):
    def month_url(first):
        return f"{list_url}?{urlencode({'view': 'calendar', 'month': first.strftime('%Y-%m')})}"

    def day_url(day):
        return f"{list_url}?{urlencode({'day': day.isoformat()})}"

    return month_url, day_url


def pull_month(request, feed, real_feed, list_url):
    """A pull or harvest feed's month, the one ``?month=`` names."""
    from georiva.sources.models import FetchRun

    now = timezone.now()
    today = mc.utc_day(now)
    earliest = mc.utc_day(feed.created) if feed.created else today
    first = mc.parse_month(request.GET.get("month"), earliest, today)
    start, end = mc.month_bounds(first)
    tallies, extras = pull_tallies(feed, real_feed, start, end)
    words = _pull_words(real_feed, extras)
    expected = _expected_runs(feed)
    intervals = [link.effective_interval for link in feed.collection_links.all()] or [feed.interval_minutes]
    interval = timedelta(minutes=min(intervals)) if feed.is_active and min(intervals) else None
    last_before = FetchRun.objects.filter(data_feed=feed, started_at__lt=start).aggregate(at=Max("started_at"))["at"]
    month_url, day_url = _urls(list_url)
    return mc.build_month(
        first,
        tallies=tallies,
        groups=RUN_GROUPS,
        now=now,
        begins=feed.created,
        earliest=earliest,
        expected=expected,
        interval=interval,
        missed_from=feed.created,
        last_before=last_before,
        words=words,
        missed_line=_("No runs (%(n)s expected)") % {"n": _expected_count(expected)},
        month_url=month_url,
        day_url=day_url,
    )


def _expected_count(expected):
    return f"{round(expected)}" if expected >= 1 else _("one every few days")


def push_month(request, feed, list_url):
    """A push feed's month, the one ``?month=`` names."""
    from georiva.ingestion.models import Delivery

    now = timezone.now()
    today = mc.utc_day(now)
    deliveries = Delivery.objects.filter(push_feed=feed)
    first_delivery = deliveries.aggregate(at=Min("received_at"))["at"]
    beginnings = [moment for moment in (first_delivery, feed.expected_since) if moment is not None]
    begins = min(beginnings) if beginnings else None
    earliest = mc.utc_day(begins) if begins else today
    first = mc.parse_month(request.GET.get("month"), earliest, today)
    start, end = mc.month_bounds(first)

    tallies = {}
    sizes = Counter()
    for delivery in (
        deliveries.filter(received_at__gte=start, received_at__lt=end)
        .with_outcome()
        .values("outcome", "received_at", "bytes")
    ):
        day = mc.utc_day(delivery["received_at"])
        tally = _ensure(tallies, day)
        tally.outcomes[delivery["outcome"]] += 1
        _note_latest(tally, delivery["received_at"])
        sizes[day] += delivery["bytes"] or 0

    def words(day, tally):
        lines = [_counts_line(tally, DELIVERY_WORDS, _deliveries)]
        if sizes[day]:
            lines.append(filesizeformat(sizes[day]))
        return lines

    interval = feed.expected_interval
    expected = timedelta(days=1) / interval if interval else None
    last_before = deliveries.filter(received_at__lt=start).aggregate(at=Max("received_at"))["at"]
    month_url, day_url = _urls(list_url)
    return mc.build_month(
        first,
        tallies=tallies,
        groups=DELIVERY_GROUPS,
        now=now,
        # Before its interval was set nothing was expected; before its first delivery nothing came.
        begins=begins,
        earliest=earliest,
        expected=expected,
        interval=interval,
        missed_from=feed.expected_since,
        last_before=last_before,
        words=words,
        missed_line=_("No deliveries (%(n)s expected)") % {"n": _expected_count(expected)} if expected else "",
        month_url=month_url,
        day_url=day_url,
    )
