"""How a Timeseries store is laid out (ADR 0058) — pure arithmetic, no I/O.

A forecast Collection's store holds one array per Variable, dimensioned
``reference_time × step × y × x``. One chunk spans one whole run's steps, so a
point series over a run is one chunk read, and a run is written as whole
chunks. The spatial tile is what is left to choose: the largest square,
doubling from one cell, that keeps a chunk of float32 values within
:data:`MAX_CHUNK_BYTES` — so a chunk on a grid larger than its tile lands
between a quarter of that and all of it (about 2–8 MB, 5 MB for KMSA's
surface grid). A grid smaller than the tile is one tile.

A Collection without runs (observations, reanalysis, climatology outputs) is
stored ``time × y × x``, and one time chunk spans one calendar **period** — a
day, a month or a year, in UTC — so a period is written as whole chunks once
it has ended (:func:`period_has_ended`). Its time axis holds a fixed number of
**slots** per period, the most steps the Collection's cadence can put in one,
so chunk ``p`` is period ``p``; slots a period does not fill hold NaN.
:func:`period_layout` chooses the period from the cadence (#909).
"""

from __future__ import annotations

import calendar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

#: Bytes per value: the store holds float32, NaN for nodata.
VALUE_BYTES = 4

#: The most one chunk may hold, uncompressed.
MAX_CHUNK_BYTES = 8 * 1024 * 1024


def chunk_shape(*, steps: int, height: int, width: int) -> tuple[int, int, int, int]:
    """The chunk of a forecast store over a ``height × width`` grid whose runs
    have ``steps`` steps: ``(1, steps, tile_h, tile_w)``.

    >>> chunk_shape(steps=76, height=224, width=274)   # KMSA surface: about 5 MB
    (1, 76, 128, 128)
    """
    if min(steps, height, width) < 1:
        raise ValueError(f"A chunk needs at least one step and one cell, not {steps} × {height} × {width}.")
    side = 1
    while steps * (side * 2) ** 2 * VALUE_BYTES <= MAX_CHUNK_BYTES:
        side *= 2
    return (1, steps, min(side, height), min(side, width))


# ---------------------------------------------------------------------------
# Periods: a Collection without runs (#909)
# ---------------------------------------------------------------------------

#: The calendar periods a store's time chunk may span, longest first.
PERIODS = ("year", "month", "day")

#: The smallest tile side worth a long period: below it, a shorter period's
#: wider tile serves area series and map-sized windows better.
MIN_TILE = 32

#: The most steps one period can hold, for each cadence (``Collection.TimeResolution``)
#: and each period it may be stored by. A cadence absent from a period is never
#: stored by it. Where a cadence is loose, the bound is generous — slots a period
#: does not fill are NaN, which compresses to almost nothing.
SLOTS: dict[str, dict[str, int]] = {
    "sub_hourly": {"day": 1440},  # as often as every minute
    "hourly": {"year": 8784, "month": 744, "day": 24},
    "3hourly": {"year": 2928, "month": 248, "day": 8},
    "6hourly": {"year": 1464, "month": 124, "day": 4},
    "12hourly": {"year": 732, "month": 62, "day": 2},
    "daily": {"year": 366, "month": 31, "day": 1},
    "pentadal": {"year": 72, "month": 6},
    "dekadal": {"year": 36, "month": 3},
    "monthly": {"year": 12},
    "sub_seasonal": {"year": 366},  # issued as often as daily
    "seasonal": {"year": 12},  # rolling three-month seasons, one starting each month
    "annual": {"year": 1},
    "climatology": {"year": 366},  # a daily climatology at most
}


class NoPeriod(ValueError):
    """The Collection's cadence names no period its store could be chunked by."""


@dataclass(frozen=True)
class PeriodLayout:
    """How a store without runs is chunked: by ``period``, ``slots`` steps of it per chunk."""

    period: str
    slots: int
    chunk: tuple[int, int, int]


def _tile_side(extent: int) -> int:
    """The largest power-of-two square tile keeping ``extent`` steps of it within :data:`MAX_CHUNK_BYTES`."""
    side = 1
    while extent * (side * 2) ** 2 * VALUE_BYTES <= MAX_CHUNK_BYTES:
        side *= 2
    return side


def _period_chunk(slots: int, height: int, width: int) -> tuple[tuple[int, int, int], bool]:
    """The chunk of ``slots`` steps over the grid, and whether its tile is reasonable:
    the whole grid fits in one chunk, or the tile is at least :data:`MIN_TILE` square."""
    if slots * height * width * VALUE_BYTES <= MAX_CHUNK_BYTES:
        return (slots, height, width), True
    side = _tile_side(slots)
    return (slots, min(side, height), min(side, width)), side >= MIN_TILE


def period_layout(*, time_resolution: str | None, height: int, width: int) -> PeriodLayout:
    """The period a store of a ``time_resolution`` Collection over a ``height × width``
    grid is chunked by: the longest whose tile is reasonable, else the shortest.

    >>> period_layout(time_resolution="hourly", height=1000, width=1000)  # about 3 MB
    PeriodLayout(period='month', slots=744, chunk=(744, 32, 32))

    Raises NoPeriod for a cadence it does not know, a blank one included.
    """
    slots_by_period = SLOTS.get(time_resolution or "")
    if not slots_by_period:
        raise NoPeriod(
            f"No timeseries store period for the time resolution {time_resolution!r}: "
            "set the collection's time resolution."
        )
    if min(height, width) < 1:
        raise ValueError(f"A chunk needs at least one cell, not {height} × {width}.")
    candidates = [period for period in PERIODS if period in slots_by_period]
    for period in candidates:
        chunk, reasonable = _period_chunk(slots_by_period[period], height, width)
        if reasonable:
            return PeriodLayout(period, slots_by_period[period], chunk)
    period = candidates[-1]
    return PeriodLayout(period, slots_by_period[period], _period_chunk(slots_by_period[period], height, width)[0])


def period_start(moment: datetime, period: str) -> datetime:
    """The start of the ``period`` holding ``moment``, in UTC."""
    moment = moment.astimezone(UTC)
    if period == "year":
        return datetime(moment.year, 1, 1, tzinfo=UTC)
    if period == "month":
        return datetime(moment.year, moment.month, 1, tzinfo=UTC)
    if period == "day":
        return datetime(moment.year, moment.month, moment.day, tzinfo=UTC)
    raise ValueError(f"Unknown period {period!r}")


def period_end(start: datetime, period: str) -> datetime:
    """Where the ``period`` starting at ``start`` ends: the start of the next."""
    if period == "year":
        return start.replace(year=start.year + 1)
    if period == "month":
        return start + timedelta(days=calendar.monthrange(start.year, start.month)[1])
    if period == "day":
        return start + timedelta(days=1)
    raise ValueError(f"Unknown period {period!r}")


def period_has_ended(start: datetime, period: str, *, now: datetime, grace: timedelta) -> bool:
    """Whether the ``period`` starting at ``start`` may be written: its end, and
    ``grace`` for files arriving late, have passed (ADR 0058 §7)."""
    return now >= period_end(start, period) + grace
