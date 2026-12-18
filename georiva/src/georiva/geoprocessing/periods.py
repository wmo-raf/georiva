"""Periods of a collection's time resolution, one after another (ADR 0066 §9).

A product run for each arriving period may read a **lookback window**: the period
that arrived and the ones before it, N in all (a 3-dekad total reads three dekads).
A period is ``(start, end)``, ``end`` excluded, UTC.

A month, dekad or pentad is a calendar period (``slots``): the window of 1 June is
21–31 May, 1–10 June and 11–20 June, and reaches into the year before at its turn. A
year runs from 1 January. A period of hours or days is counted from the moment
itself: the window of a 06 UTC six-hourly step ends with the six hours from 06 UTC.
A resolution without a fixed period (seasonal, a climatology) has no window.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from . import slots

#: Resolutions whose period is a fixed span, counted from the moment.
_SPANS = {
    "hourly": timedelta(hours=1),
    "3hourly": timedelta(hours=3),
    "6hourly": timedelta(hours=6),
    "12hourly": timedelta(hours=12),
    "daily": timedelta(days=1),
}
ANNUAL = "annual"

Period = tuple[datetime, datetime]


def steppable(time_resolution: str) -> bool:
    """Whether a collection of ``time_resolution`` has periods a window can count back through."""
    if time_resolution in _SPANS or time_resolution == ANNUAL:
        return True
    return slots.of_time_resolution(time_resolution) is not None


def _utc(moment: datetime) -> datetime:
    return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)


def period_of(moment: datetime, time_resolution: str) -> Period:
    """The period ``moment`` is in."""
    moment = _utc(moment)
    if time_resolution in _SPANS:
        return moment, moment + _SPANS[time_resolution]
    if time_resolution == ANNUAL:
        return datetime(moment.year, 1, 1, tzinfo=UTC), datetime(moment.year + 1, 1, 1, tzinfo=UTC)
    resolution = slots.of_time_resolution(time_resolution)
    if resolution is None:
        raise ValueError(f"A collection of time resolution {time_resolution!r} has no periods to count")
    number = slots.index(moment, resolution)
    start = slots.start({"resolution": resolution, "index": number}, moment.year)
    if number == slots.COUNTS[resolution]:
        return start, slots.start({"resolution": resolution, "index": 1}, moment.year + 1)
    return start, slots.start({"resolution": resolution, "index": number + 1}, moment.year)


def _before(period: Period, time_resolution: str) -> Period:
    start = period[0]
    if time_resolution in _SPANS:
        return start - _SPANS[time_resolution], start
    return period_of(start - timedelta(microseconds=1), time_resolution)


def _after(period: Period, time_resolution: str) -> Period:
    end = period[1]
    if time_resolution in _SPANS:
        return end, end + _SPANS[time_resolution]
    return period_of(end, time_resolution)


def _count(count: int) -> int:
    if not isinstance(count, int) or isinstance(count, bool) or count < 1:
        raise ValueError(f"A window counts one period or more, not {count!r}")
    return count


def window(moment: datetime, count: int, time_resolution: str) -> list[Period]:
    """The ``count`` periods ending with the one ``moment`` is in, oldest first."""
    found = [period_of(moment, time_resolution)]
    for _ in range(_count(count) - 1):
        found.insert(0, _before(found[0], time_resolution))
    return found


def following(moment: datetime, count: int, time_resolution: str) -> list[Period]:
    """The ``count`` periods starting with the one ``moment`` is in: the last periods of each window of
    ``count`` that holds it."""
    found = [period_of(moment, time_resolution)]
    for _ in range(_count(count) - 1):
        found.append(_after(found[-1], time_resolution))
    return found


def holds(period: Period, moment: datetime) -> bool:
    """Whether ``moment`` is in ``period``."""
    return period[0] <= _utc(moment) < period[1]
