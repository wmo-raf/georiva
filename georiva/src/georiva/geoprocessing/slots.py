"""Calendar slots: the place a period holds in its year, whatever the year (ADR 0066 §17).

A **slot** is a month (1–12), a dekad (1–36: days 1–10, 11–20 and 21 to the end of
each month) or a pentad (1–72: days 1–5, …, 21–25 and 26 to the end) of the year. A
normal is computed per slot over a **baseline** of years (every 11–20 June of
1991–2020), and an anomaly is matched to its normal by slot, never by year.

A slot is written ``{"resolution": "dekad", "index": 17}``: the shape of an Item's
``georiva:slot`` property and of a slot variant's values. A baseline is the
inclusive years ``[1991, 2020]``.
"""

from __future__ import annotations

import calendar
from datetime import UTC, datetime, timedelta

import numpy as np

#: How many slots a year holds, by resolution.
COUNTS = {"month": 12, "dekad": 36, "pentad": 72}

#: A collection's ``time_resolution`` and the slot it is a period of.
_OF_TIME_RESOLUTION = {"monthly": "month", "dekadal": "dekad", "pentadal": "pentad"}

#: Slots per month, and the day each starts on.
_STARTS = {"month": (1,), "dekad": (1, 11, 21), "pentad": (1, 6, 11, 16, 21, 26)}


def _per_month(resolution: str) -> int:
    if resolution not in COUNTS:
        raise ValueError(f"A slot is a month, dekad or pentad, not {resolution!r}")
    return len(_STARTS[resolution])


def _of_day(day, resolution: str):
    """The slot of a day within its month (0-based), for a number or an array of days."""
    starts = np.asarray(_STARTS[resolution])
    return np.searchsorted(starts, day, side="right") - 1


def start_days(days, resolution: str) -> np.ndarray:
    """The day of its month each of ``days`` (day-of-month numbers) begins its slot on."""
    _per_month(resolution)
    return np.asarray(_STARTS[resolution])[_of_day(np.asarray(days), resolution)]


def within_month(moment: datetime, resolution: str) -> int:
    """The 1-based slot of ``moment`` in its month: a dekad 1–3, a pentad 1–6."""
    _per_month(resolution)
    return int(_of_day(moment.day, resolution)) + 1


def index(moment: datetime, resolution: str) -> int:
    """The 1-based slot of ``moment`` in its year."""
    per_month = _per_month(resolution)
    return (moment.month - 1) * per_month + int(_of_day(moment.day, resolution)) + 1


def indices(times, resolution: str) -> np.ndarray:
    """The 1-based slot of each of ``times`` (a pandas ``DatetimeIndex``)."""
    per_month = _per_month(resolution)
    return (np.asarray(times.month) - 1) * per_month + _of_day(np.asarray(times.day), resolution) + 1


def parse(slot) -> tuple[str, int]:
    """``(resolution, index)`` of a slot, refused when it is not one."""
    if not isinstance(slot, dict) or set(slot) != {"resolution", "index"}:
        raise ValueError(f"A slot is {{'resolution': ..., 'index': ...}}, not {slot!r}")
    resolution, number = slot["resolution"], slot["index"]
    _per_month(resolution)
    if not isinstance(number, int) or isinstance(number, bool) or not 1 <= number <= COUNTS[resolution]:
        raise ValueError(f"A {resolution} is numbered 1 to {COUNTS[resolution]}, not {number!r}")
    return resolution, number


def is_slot(value) -> bool:
    try:
        parse(value)
    except ValueError:
        return False
    return True


def start(slot, year: int) -> datetime:
    """The first moment of ``slot`` in ``year``, UTC."""
    resolution, number = parse(slot)
    month, within = divmod(number - 1, _per_month(resolution))
    return datetime(year, month + 1, _STARTS[resolution][within], tzinfo=UTC)


def every(resolution: str) -> list[dict]:
    """Every slot of a year at ``resolution``, in order."""
    _per_month(resolution)
    return [{"resolution": resolution, "index": i} for i in range(1, COUNTS[resolution] + 1)]


def of_time_resolution(time_resolution: str) -> str | None:
    """The slot a collection of ``time_resolution`` holds one period of, or ``None``."""
    return _OF_TIME_RESOLUTION.get(time_resolution)


def baseline_of(range_start: datetime, range_end: datetime) -> list[int]:
    """The years ``[first, last]`` a range ``[start, end)`` touches."""
    return [range_start.year, (range_end - timedelta(microseconds=1)).year]


def baseline_span(baseline) -> tuple[datetime, datetime]:
    """The first and last second of a baseline's years, UTC."""
    first, last = baseline
    return datetime(first, 1, 1, tzinfo=UTC), datetime(last, 12, 31, 23, 59, 59, tzinfo=UTC)


def label(slot, baseline=None) -> str:
    """``"Dekad 17 (Jun 11), 1991–2020"``."""
    resolution, number = parse(slot)
    begins = start(slot, 2001)
    if resolution == "month":
        text = calendar.month_name[begins.month]
    else:
        text = f"{resolution.capitalize()} {number} ({begins:%b} {begins.day})"
    if baseline:
        text = f"{text}, {baseline[0]}–{baseline[1]}"
    return text
