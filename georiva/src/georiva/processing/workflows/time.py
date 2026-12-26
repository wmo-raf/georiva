"""GeoRiva's time processes (ADR 0066 §24): which time steps a cube keeps, to what period it is
aggregated, and, for a forecast run, a running total undone and a window of the run.

Each chooses time steps by their dates before any is read: a cube is lazy, and only
the steps chosen are read when it is computed.

A forecast's field at a step is labelled with the step's valid time; a sum or a
mean over a step holds the interval *ending* there. So a window of a run — 0–24 h,
24–48 h — holds the steps after its start up to and including its end.
"""

from __future__ import annotations

from typing import Literal

import numpy as np
import pandas as pd

from georiva.core.lead_times import lead_label
from georiva.core.time_statistic import PRECEDING_INTERVAL, SINCE_RESET, Declared
from georiva.geoprocessing import periods as calendar_periods
from georiva.geoprocessing import slots
from georiva.geoprocessing.temporal import SEASONS

from .load import TIME_RESOLUTION
from .processes import Field, Group, StatisticRule, UnitRule, process
from .refs import bounded_int

#: What ``filter_season`` keeps everything for.
ANNUAL = "annual"

#: The periods ``aggregate_period`` aggregates to, each with the ``Collection.time_resolution`` of what it gives.
PERIODS = {"pentad": "pentadal", "dekad": "dekadal", "month": "monthly", "year": "annual"}


def season_months(season) -> tuple[int, ...] | None:
    """The calendar months of ``season``: a named season's, or a list of months 1–12;
    ``None`` for ``"annual"``, every month."""
    if season == ANNUAL:
        return None
    if isinstance(season, str):
        if season not in SEASONS:
            raise ValueError(f"A season is one of {', '.join([*SEASONS, ANNUAL])}, or a list of months; not {season!r}")
        return SEASONS[season]
    if not isinstance(season, list | tuple) or not season:
        raise ValueError(f"A season is a name or a list of months 1–12, not {season!r}")
    if not all(bounded_int(m, 1, 12) for m in season):
        raise ValueError(f"Months are numbered 1 to 12, not {list(season)!r}")
    return tuple(season)


@process(
    label="Select months or season",
    group=Group.TIME,
    palette=True,
    units=UnitRule.SAME,
    version="1",
    fields={"season": Field.SEASON},
)
def filter_season(data, season: str | list = ANNUAL):
    """The time steps in the months of a season, of every year.

    ``season`` is a meteorological season (``DJF``, ``MAM``, ``JJA``, ``SON``), a list of
    months (``[10, 11, 12]``), or ``annual`` for every step. A season across the turn of
    the year keeps the months of each calendar year in it: December with the January
    and February of the same year.
    """
    chosen = season_months(season)
    if chosen is None:
        return data
    kept = data.isel(t=np.flatnonzero(np.isin(data.indexes["t"].month, chosen)))
    kept.attrs = dict(data.attrs)
    return kept


def period_starts(times: pd.DatetimeIndex, period: str) -> pd.DatetimeIndex:
    """The first day of the period each of ``times`` is in."""
    if period == "year":
        return pd.to_datetime({"year": times.year, "month": 1, "day": 1})
    if period == "month":
        return pd.to_datetime({"year": times.year, "month": times.month, "day": 1})
    if period in ("dekad", "pentad"):
        days = slots.start_days(times.day, period)
        return pd.to_datetime({"year": times.year, "month": times.month, "day": days})
    raise ValueError(f"A period is one of {', '.join(PERIODS)}, not {period!r}")


#: How ``aggregate_period`` reduces each period's steps.
REDUCERS = ("mean", "sum", "min", "max")


@process(
    label="Aggregate to a period",
    group=Group.TIME,
    palette=True,
    units=UnitRule.SAME,
    statistic=StatisticRule.REDUCER,
    version="1",
)
def aggregate_period(
    data,
    period: Literal["pentad", "dekad", "month", "year"],
    reducer: Literal["mean", "sum", "min", "max"] = "mean",
):
    """One time step per period: the mean, sum, minimum or maximum of its steps, missing values left out.

    ``period`` is ``pentad`` (days 1–5, …, 26 to the end of the month), ``dekad`` (days
    1–10, 11–20, 21 to the end), ``month`` or ``year``; each period's step is dated at
    its start. A period none of whose steps holds a value has none.

    The reducer is named, not a callback as ``reduce_dimension``'s is: the graph parser
    computes a callback once and keeps its result, which would give every period the
    first one's.
    """
    import xarray as xr

    if period not in PERIODS:
        raise ValueError(f"A period is one of {', '.join(PERIODS)}, not {period!r}")
    if reducer not in REDUCERS:
        raise ValueError(f"A period is reduced by one of {', '.join(REDUCERS)}, not {reducer!r}")
    starts = pd.DatetimeIndex(period_starts(data.indexes["t"], period))
    periods = starts.unique().sort_values()
    reduced = []
    for start in periods:
        steps = data.isel(t=np.flatnonzero(starts == start))
        value = getattr(steps, reducer)("t", skipna=True)
        if reducer == "sum":
            value = value.where(steps.notnull().any("t"))
        reduced.append(value)
    result = xr.concat(reduced, dim=pd.DatetimeIndex(periods, name="t"))
    result = result.transpose("t", *[d for d in data.dims if d != "t"])
    result.attrs = {**data.attrs, TIME_RESOLUTION: PERIODS[period]}
    return result


def _follows(times: pd.DatetimeIndex, time_resolution: str) -> np.ndarray:
    """Whether each of ``times`` but the first is in the period right after the one before it."""
    return np.array(
        [
            calendar_periods.holds(calendar_periods.window(time, 2, time_resolution)[0], before)
            for before, time in zip(times[:-1], times[1:], strict=True)
        ],
        dtype=bool,
    )


@process(
    label="Totals over a window",
    group=Group.TIME,
    palette=True,
    units=UnitRule.SAME,
    version="2",
    fields={"size": Field.LOOKBACK},
)
def rolling_sum(data, size: int):
    """Each time step's total with the steps before it, over a window of consecutive steps.

    ``size`` is how many steps the window holds, the step itself among them. A 3-dekad
    total is each dekad's rain with the two dekads before it's. A step with fewer than
    ``size`` steps up to it has no total, nor has a step whose window reaches across a
    missing period, nor a place missing a value in any step of the window. Periods are
    those of the data's time resolution; where it has none of a fixed length, as the
    steps of a forecast run, steps are counted as they come. A product run for each
    arriving period reads the steps it totals as its lookback window.
    """
    import xarray as xr

    if not bounded_int(size, 1):
        raise ValueError(f"A total is over one time step or more, not {size!r}")
    if "t" not in data.dims:
        raise ValueError("Totals over a window take data over time (t)")
    # The window's steps side by side, summed as they are: a moving sum that adds and takes
    # away as it goes leaves a dry spell a hair below nothing.
    windows = data.rolling(t=size).construct("window")
    total = windows.sum("window", skipna=False)
    time_resolution = data.attrs.get(TIME_RESOLUTION) or ""
    if size > 1 and calendar_periods.steppable(time_resolution):
        follows = pd.Series(_follows(data.indexes["t"], time_resolution), dtype=float)
        whole = np.concatenate([[False], follows.rolling(size - 1).sum().to_numpy() == size - 1])
        total = total.where(xr.DataArray(whole[: data.sizes["t"]], dims="t", coords={"t": data["t"]}))
    total = total.transpose(*data.dims)
    total.attrs = dict(data.attrs)
    return total


#: What ``window_statistic`` reduces a window by.
STATISTICS = ("sum", "mean", "max", "min")


def _after_reset(data, reset_hours: int):
    """Which steps of ``data``, one forecast run, are the first since its total last reset, every
    ``reset_hours`` from the run's start. Raises where the run lacks a step a total reset at, and
    the step after it cannot be told from the total before."""
    import xarray as xr

    from .load import _instant

    reference_time = data.attrs.get("reference_time")
    if not reference_time or not reset_hours:
        raise ValueError("Undo running total takes one forecast run of a total that resets, and how often it does")
    run = pd.Timestamp(_instant(reference_time)).tz_convert(None)
    leads = [time - run for time in data.indexes["t"]]
    every, start = pd.Timedelta(hours=reset_hours), pd.Timedelta(0)
    first = []
    for before, lead in zip([start, *leads], leads, strict=False):
        # The reset this step's total began at: the last one before it, not at it.
        reset = max(start, -(-lead // every) * every - every)
        if before < reset:
            hours = [lead_label(at) for at in (lead, reset)]
            raise ValueError(
                f"Undo running total cannot tell what fell up to {hours[0]}: the run holds no step at {hours[1]}, "
                "where its total last reset"
            )
        first.append(before == reset)
    return xr.DataArray(first, dims="t", coords={"t": data["t"]})


@process(
    label="Undo running total",
    group=Group.TIME,
    palette=True,
    units=UnitRule.SAME,
    statistic=StatisticRule.INTERVAL,
    version="1",
)
def deaccumulate(data):
    """What fell, or was gained, over each step: a running total, undone.

    The total is since the run's start, or since its last reset where it starts again
    every so many hours. Each step holds its total less the total at the step before;
    the first step, and the first after a reset, its own total, which began at nothing.
    Load the run from its start, so the first step is the run's own first. A run without
    the step a total reset at is refused: what fell before it is not known.
    """
    declared = Declared(
        data.attrs.get("time_statistic") or "",
        data.attrs.get("statistic_window") or "",
        data.attrs.get("statistic_reset_hours"),
    )
    if not declared.is_running_total:
        raise ValueError(
            "Undo running total takes a running total since the run's start or since its last reset; "
            f"this data is {declared.window or 'not a total'}"
        )
    if "t" not in data.dims:
        raise ValueError("Undo running total takes data over time (t)")
    previous = data.shift(t=1, fill_value=0)
    if declared.window == SINCE_RESET:
        previous = previous.where(~_after_reset(data, declared.reset_hours), 0)
    amounts = data - previous
    amounts.attrs = {**data.attrs, "statistic_window": PRECEDING_INTERVAL}
    amounts.attrs.pop("statistic_reset_hours", None)
    return amounts.transpose(*data.dims)


@process(
    label="Over a forecast window",
    group=Group.TIME,
    palette=True,
    units=UnitRule.SAME,
    statistic=StatisticRule.ARGUMENT,
    version="1",
    fields={"window": Field.GIVEN},
    choices={"statistic": {"sum": "Total", "mean": "Mean", "max": "Highest", "min": "Lowest"}},
)
def window_statistic(data, window: list, statistic: Literal["sum", "mean", "max", "min"] = "max"):
    """The sum, mean, highest or lowest value of each place over the steps of one forecast window.

    ``window`` is ``[start, end]``: the steps after its start up to and including its
    end, each holding what happened over the interval ending at it. ``statistic`` is
    sum, mean, max or min; sum what a running total undone holds.
    """
    from .load import _instant

    if statistic not in STATISTICS:
        raise ValueError(f"A window's statistic is one of {', '.join(STATISTICS)}, not {statistic!r}")
    ends = list(getattr(window, "root", window) or [])
    if len(ends) != 2:
        raise ValueError(f"A window is [start, end], not {window!r}")
    start, end = (np.datetime64(_instant(e).replace(tzinfo=None), "ns") for e in ends)
    times = data["t"].values
    chosen = data.isel(t=np.flatnonzero((times > start) & (times <= end)))
    if chosen.sizes["t"] == 0:
        raise ValueError(f"The window {ends[0]} to {ends[1]} holds no time step of the data")
    # A sum of nothing is no value, not nought: a place missing every step stays missing.
    extra = {"min_count": 1} if statistic == "sum" else {}
    reduced = getattr(chosen, statistic)("t", skipna=True, keep_attrs=True, **extra)
    reduced.attrs = dict(data.attrs)
    return reduced
