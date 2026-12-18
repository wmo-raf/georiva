"""GeoRiva's time processes (ADR 0066 §24): which time steps a cube keeps, and to what period it is aggregated.

Both choose time steps by their dates before any is read: a cube is lazy, and only
the steps chosen are read when it is computed.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from georiva.geoprocessing import slots
from georiva.geoprocessing.temporal import SEASONS

from .processes import Group, UnitRule, process

#: What ``filter_season`` keeps everything for.
ANNUAL = "annual"

#: The periods ``aggregate_period`` aggregates to.
PERIODS = ("pentad", "dekad", "month", "year")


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
    if not all(isinstance(m, int) and not isinstance(m, bool) and 1 <= m <= 12 for m in season):
        raise ValueError(f"Months are numbered 1 to 12, not {list(season)!r}")
    return tuple(season)


@process(label="Select months or season", group=Group.TIME, palette=True, units=UnitRule.SAME, version="1")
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


@process(label="Aggregate to a period", group=Group.TIME, palette=True, units=UnitRule.SAME, version="1")
def aggregate_period(data, period: str, reducer: str = "mean"):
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
    result.attrs = dict(data.attrs)
    return result
