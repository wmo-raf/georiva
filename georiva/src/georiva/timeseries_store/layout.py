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

An admin may override the tile, and a Collection without runs its period
(#915): :func:`check_tile` says whether an overriding tile can be used, and
what is unwise about it; :func:`retiled` puts a tile — the override, or the
automatic one — on a chunk shape, any chunk whose last two terms are the tile.
A forecast chunk's time extent, one run, is never the admin's to change.
"""

from __future__ import annotations

import calendar
import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

#: Bytes per value: the store holds float32, NaN for nodata.
VALUE_BYTES = 4

#: The most one chunk may hold, uncompressed.
MAX_CHUNK_BYTES = 8 * 1024 * 1024

MB = 1024 * 1024

#: The range a chunk is aimed at; an override outside :data:`FAR_FROM_TARGET` is warned about.
TARGET_CHUNK_MB = (4, 8)
#: Half the low end, twice the high end: a chunk this far off reads or writes noticeably slower.
FAR_FROM_TARGET = (2 * MB, 16 * MB)


class ChunkOverrideInvalid(ValueError):
    """An overriding tile or period that cannot be used."""


def chunk_shape(*, steps: int, height: int, width: int) -> tuple[int, int, int, int]:
    """The chunk of a forecast store over a ``height × width`` grid whose runs
    have ``steps`` steps: ``(1, steps, tile_h, tile_w)``.

    >>> chunk_shape(steps=76, height=224, width=274)   # KMSA surface: about 5 MB
    (1, 76, 128, 128)
    """
    if min(steps, height, width) < 1:
        raise ValueError(f"A chunk needs at least one step and one cell, not {steps} × {height} × {width}.")
    return (1, steps, *automatic_tile(steps, height=height, width=width))


def automatic_tile(time_extent: int, *, height: int, width: int) -> tuple[int, int]:
    """The largest power-of-two square tile keeping a chunk of ``time_extent``
    values per cell within :data:`MAX_CHUNK_BYTES`, clipped to the grid."""
    side = _tile_side(time_extent)
    return (min(side, height), min(side, width))


def retiled(shape, tile: tuple[int, int] | None, *, height: int, width: int) -> tuple[int, ...]:
    """``shape`` with its tile (its last two terms) replaced by ``tile`` — or,
    with no override, by the automatic tile for its time extent — clipped to
    the ``height × width`` grid. The time extent is kept as it is."""
    leading = tuple(int(term) for term in shape[:-2])
    if tile is None:
        tile = automatic_tile(math.prod(leading), height=height, width=width)
    return (*leading, min(int(tile[0]), height), min(int(tile[1]), width))


def check_tile(tile: tuple[int, int], *, time_extent: int | None, height: int | None, width: int | None) -> list[str]:
    """Whether ``tile`` can override a store's tile: raises
    :class:`ChunkOverrideInvalid` when it cannot, and returns warnings — empty
    when it is fine. ``time_extent`` is the values per cell one chunk holds
    (a run's steps, a period's slots); the grid and the time extent may not be
    known yet, and what is not known is not checked."""
    tile_height, tile_width = tile
    if tile_height < 1 or tile_width < 1:
        raise ChunkOverrideInvalid(f"A tile needs at least one cell each way, not {tile_height} × {tile_width}.")
    if height is not None and width is not None and (tile_height > height or tile_width > width):
        raise ChunkOverrideInvalid(f"A {tile_height} × {tile_width} tile is larger than the grid ({height} × {width}).")
    if not time_extent:
        return []
    size = time_extent * tile_height * tile_width * VALUE_BYTES
    low, high = FAR_FROM_TARGET
    if low <= size <= high:
        return []
    lowest, highest = TARGET_CHUNK_MB
    return [
        f"A {tile_height} × {tile_width} tile makes each chunk {size / MB:.2f} MB, far from the "
        f"{lowest}–{highest} MB aimed at: timeseries will read {'slower' if size > high else 'in many small pieces'}."
    ]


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


def period_layout(
    *,
    time_resolution: str | None,
    height: int,
    width: int,
    period: str | None = None,
    tile: tuple[int, int] | None = None,
) -> PeriodLayout:
    """The period a store of a ``time_resolution`` Collection over a ``height × width``
    grid is chunked by: the longest whose tile is reasonable, else the shortest.
    An admin's override (#915) may name the ``period`` — one the cadence can be
    stored by — and the ``tile``.

    >>> period_layout(time_resolution="hourly", height=1000, width=1000)  # about 3 MB
    PeriodLayout(period='month', slots=744, chunk=(744, 32, 32))

    Raises NoPeriod for a cadence it does not know, a blank one included, and
    ChunkOverrideInvalid for a ``period`` the cadence cannot be stored by.
    """
    slots_by_period = SLOTS.get(time_resolution or "")
    if not time_resolution:
        raise NoPeriod(
            "This collection has no time resolution, which its timeseries store is chunked by. "
            "Set it on the Timeseries tab of the collection's settings."
        )
    if not slots_by_period:
        raise NoPeriod(f"No timeseries store period for the time resolution {time_resolution!r}.")
    if min(height, width) < 1:
        raise ValueError(f"A chunk needs at least one cell, not {height} × {width}.")
    candidates = [candidate for candidate in PERIODS if candidate in slots_by_period]
    if period:
        if period not in slots_by_period:
            raise ChunkOverrideInvalid(
                f"A {time_resolution} collection cannot be stored by {period}: choose "
                f"{' or '.join(candidates)}, or leave it blank."
            )
        chosen = period
    else:
        chosen = next(
            (candidate for candidate in candidates if _period_chunk(slots_by_period[candidate], height, width)[1]),
            candidates[-1],
        )
    slots = slots_by_period[chosen]
    chunk = _period_chunk(slots, height, width)[0]
    if tile is not None:
        chunk = retiled(chunk, tile, height=height, width=width)
    return PeriodLayout(chosen, slots, chunk)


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
