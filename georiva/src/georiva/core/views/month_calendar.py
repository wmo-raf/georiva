"""A month calendar of days: one square a day, its colour how the day went, its strength how
busy it was against how busy it should have been. The shared piece; what one kind of thing
counts as a day's outcomes is its caller's (a feed's runs or deliveries: ``feed_calendar``).

A day's outcomes are a :class:`Tally`: how many of each outcome it had. Every outcome falls in
one of the groups below, and :func:`day_state` reads the groups only, so a new kind of thing
brings its own outcomes without changing how a day is judged. Days are UTC days.
"""

import calendar as _calendar
import math
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta

from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy

#: How a day went: a square's colour.
HEALTHY, MIXED, FAILED, NOTHING_NEW, MISSED, RUNNING, PLAIN = (
    "healthy",
    "mixed",
    "failed",
    "nothing_new",
    "missed",
    "running",
    "plain",
)

STATE_LABELS = {
    HEALTHY: gettext_lazy("Healthy"),
    MIXED: gettext_lazy("Mixed"),
    FAILED: gettext_lazy("Failed"),
    NOTHING_NEW: gettext_lazy("Ran, nothing new"),
    MISSED: gettext_lazy("Missed"),
    RUNNING: gettext_lazy("Running"),
}

#: The month line's order: the states a past day ends in.
SUMMARY_STATES = (HEALTHY, MIXED, NOTHING_NEW, FAILED, MISSED)

#: Outcome groups. A success with something to show; a success that found nothing; a success
#: with some failures (partial); a failure; still going; left out of the colour (cancelled).
SUCCESS, NOTHING, PARTIAL, FAILURE, IN_PROGRESS, IGNORED = (
    "success",
    "nothing",
    "partial",
    "failure",
    "in_progress",
    "ignored",
)

#: How many intensity steps a square has, the strongest meaning as many as expected.
LEVELS = 4

#: A run due this long after the interval is still on time: scheduler jitter, not a miss.
GRACE = timedelta(minutes=30)


@dataclass
class Tally:
    """One day's outcomes: how many of each, and what the hover says besides."""

    outcomes: Counter = field(default_factory=Counter)
    #: Files whose ingestion failed, and that were ingested, that day (a pull feed's).
    ingest_failed: int = 0
    ingest_ok: int = 0
    #: When the day's latest one began: the clock a missed day after it is measured from.
    latest: datetime | None = None

    def counted(self, groups):
        """How many outcomes there were, cancelled ones left out."""
        return sum(n for outcome, n in self.outcomes.items() if groups[outcome] != IGNORED)

    def in_group(self, groups, group):
        return sum(n for outcome, n in self.outcomes.items() if groups[outcome] == group)


def day_state(tally, groups):
    """How a day went, or None when it had nothing to judge (nothing, or only cancelled runs).

    Red when nothing succeeded; amber when something failed beside a success; grey when every
    run found nothing new; blue when all it has is still going; else green. Files that failed
    to ingest count as a failure: all of them, and the day is red."""
    if not tally.counted(groups):
        return None
    finished = tally.counted(groups) - tally.in_group(groups, IN_PROGRESS)
    if not finished:
        return RUNNING
    good = sum(tally.in_group(groups, group) for group in (SUCCESS, NOTHING, PARTIAL))
    if not good or (tally.ingest_failed and not tally.ingest_ok):
        return FAILED
    if tally.in_group(groups, FAILURE) or tally.in_group(groups, PARTIAL) or tally.ingest_failed:
        return MIXED
    if tally.in_group(groups, NOTHING) == finished:
        return NOTHING_NEW
    return HEALTHY


def level(count, expected):
    """A square's strength, 1 to :data:`LEVELS`: ``count`` against ``expected`` a day."""
    if not count or not expected:
        return 0
    return max(1, min(LEVELS, math.ceil(count * LEVELS / expected)))


@dataclass
class Day:
    date: date
    state: str
    #: 0 for none (a plain or missed day), else 1 to LEVELS.
    level: int = 0
    #: The hover: its first line, then the lines under it.
    title: str = ""
    lines: list = field(default_factory=list)
    #: Where clicking it goes: the day's list. None for a day with nothing to list.
    url: str | None = None
    today: bool = False

    @property
    def label(self):
        """What a screen reader says for the square."""
        return ". ".join([self.title, *self.lines]) if self.title else self.date.strftime("%-d %B")

    @property
    def mark(self):
        """The shape beside the colour: a cross on a failed day, a dot on a mixed one."""
        return {FAILED: "cross", MIXED: "dot"}.get(self.state, "")


@dataclass
class Month:
    first: date
    #: Monday-first weeks; a day outside the month is None.
    weeks: list
    summary: list
    #: How many days the month line is out of: those since the thing existed, up to today.
    counted_days: int
    prev_url: str | None
    next_url: str | None
    #: "4 a day", or "" when nothing is expected.
    expected_label: str
    #: What a missed day is judged against, or "" when no day can be missed.
    missed_note: str

    @property
    def title(self):
        return self.first.strftime("%B %Y")

    @property
    def weekdays(self):
        return [_calendar.day_abbr[i] for i in range(7)]


def parse_month(value, earliest, today):
    """The first of the month ``?month=YYYY-MM`` names, kept between ``earliest``'s and ``today``'s
    months; today's when it names none."""
    latest = today.replace(day=1)
    try:
        year, month = (int(part) for part in (value or "").split("-"))
        first = date(year, month, 1)
    except ValueError:
        return latest
    return max(earliest.replace(day=1), min(first, latest))


def parse_day(value):
    """The date ``?day=YYYY-MM-DD`` names, or None."""
    try:
        return date.fromisoformat(value) if value else None
    except ValueError:
        return None


def day_bounds(day):
    """The UTC instants a day starts and ends at."""
    start = datetime.combine(day, time.min, tzinfo=UTC)
    return start, start + timedelta(days=1)


def month_bounds(first):
    start = datetime.combine(first, time.min, tzinfo=UTC)
    following = (first.replace(day=28) + timedelta(days=4)).replace(day=1)
    return start, datetime.combine(following, time.min, tzinfo=UTC)


def utc_day(moment):
    return moment.astimezone(UTC).date()


def _shift(first, months):
    index = first.year * 12 + first.month - 1 + months
    return date(index // 12, index % 12 + 1, 1)


def build_month(
    first,
    *,
    tallies,
    groups,
    now,
    begins,
    earliest,
    expected,
    interval,
    missed_from,
    last_before,
    words,
    missed_line,
    month_url,
    day_url,
):
    """The month starting ``first``.

    ``tallies``: date → :class:`Tally`. ``groups``: outcome → group. ``begins``: when the thing
    began, its days before that plain; None for no beginning. ``earliest``: the first month to
    page back to. ``expected``: how many a day the schedule expects, or None for no schedule.
    ``interval``: how often one is due, for missed days, or None when no day can be missed;
    ``missed_from``: when it began being due, no day ending before it missed;
    ``last_before``: when the last one before the month began, which the first missed day is
    measured from. ``words(day, tally)`` is a day's hover lines and ``missed_line`` a missed day's;
    ``month_url(first)`` and ``day_url(date)`` the addresses its arrows and squares go to.
    """
    today = utc_day(now)
    begin_day = utc_day(begins) if begins else None
    counts = {day: tally.counted(groups) for day, tally in tallies.items()}
    in_month = [n for day, n in counts.items() if day.month == first.month and day.year == first.year]
    # No schedule: its busiest day that month is full strength.
    scale = expected or max(in_month, default=0)

    # The latest moment something happened, day by day, for the missed days after it.
    last = last_before
    days = {}
    for week in _calendar.Calendar(firstweekday=0).monthdatescalendar(first.year, first.month):
        for day in week:
            if day.month != first.month:
                continue
            _start, day_end = day_bounds(day)
            tally = tallies.get(day)
            before = (begin_day is not None and day < begin_day) or day > today
            state = day_state(tally, groups) if tally else None
            if state is not None:
                days[day] = Day(
                    day,
                    state,
                    level(counts[day], scale),
                    title=_("%(day)s · %(state)s") % {"day": day.strftime("%a %-d %b"), "state": STATE_LABELS[state]},
                    lines=words(day, tally),
                    url=day_url(day),
                    today=day == today,
                )
            elif (
                not before
                and tally is None
                and interval is not None
                and day_end <= now
                and (missed_from is None or day_end > missed_from)
                and _missed(last if last is not None else missed_from, interval, day_end)
            ):
                days[day] = Day(
                    day,
                    MISSED,
                    title=_("%(day)s · %(state)s") % {"day": day.strftime("%a %-d %b"), "state": STATE_LABELS[MISSED]},
                    lines=[missed_line],
                    today=day == today,
                )
            else:
                cancelled = tally is not None and not before
                days[day] = Day(day, PLAIN, url=day_url(day) if cancelled else None, today=day == today)
            if tally is not None and tally.latest is not None:
                # Anything that day, even cancelled, restarts the clock.
                last = tally.latest if last is None else max(last, tally.latest)

    weeks = [
        [days.get(day) if day.month == first.month else None for day in week]
        for week in _calendar.Calendar(firstweekday=0).monthdatescalendar(first.year, first.month)
    ]
    tally = Counter(day.state for day in days.values())
    counted_days = sum(1 for day in days if day <= today and (begin_day is None or day >= begin_day))
    return Month(
        first=first,
        weeks=weeks,
        summary=[{"state": state, "label": STATE_LABELS[state], "n": tally[state]} for state in SUMMARY_STATES],
        counted_days=counted_days,
        prev_url=month_url(_shift(first, -1)) if _shift(first, -1) >= earliest.replace(day=1) else None,
        next_url=month_url(_shift(first, 1)) if _shift(first, 1) <= today.replace(day=1) else None,
        expected_label=_expected_label(expected),
        missed_note=_missed_note(interval),
    )


def _missed(since, interval, day_end):
    """Whether one was due before ``day_end``, the last having come at ``since``."""
    return since is not None and since + interval + GRACE < day_end


def _expected_label(expected):
    if not expected:
        return ""
    if expected >= 1:
        return _("%(n)d a day, as expected") % {"n": round(expected)}
    return _("as many as expected")


def _missed_note(interval):
    from django.utils.timesince import timesince

    if interval is None:
        return ""
    now = datetime(2000, 1, 1, tzinfo=UTC)
    every = timesince(now - interval, now)
    return _(
        "A day is missed when one was due and none came, judged against today's interval, every %(every)s; "
        "earlier intervals aren't recorded."
    ) % {"every": every}
