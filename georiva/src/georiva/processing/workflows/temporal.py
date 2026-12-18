"""GeoRiva's Time processes for a forecast run (ADR 0066 §9, §24).

A forecast's field at a step is labelled with the step's valid time; a sum or a
mean over a step holds the interval *ending* there. So a window of a run — 0–24 h,
24–48 h — holds the steps after its start up to and including its end.
"""

from __future__ import annotations

from typing import Literal

import numpy as np

from .processes import Group, UnitRule, process

STATISTICS = ("sum", "mean", "max", "min")


@process(label="Undo running total", group=Group.TIME, palette=True, units=UnitRule.SAME, version="1")
def deaccumulate(data):
    """What fell, or was gained, over each step: a running total since the run's start, undone.

    Each step holds its total less the total at the step before; the first step, the
    total since the run's start, when the total was nothing. Load the run from its
    start, so the first step is the run's own first.
    """
    if data.attrs.get("statistic_window") != "run_start":
        raise ValueError(
            "Undo running total takes a running total since the run's start; "
            f"this data is {data.attrs.get('statistic_window') or 'not a total'}"
        )
    if "t" not in data.dims:
        raise ValueError("Undo running total takes data over time (t)")
    previous = data.shift(t=1, fill_value=0)
    amounts = data - previous
    amounts.attrs = {**data.attrs, "statistic_window": "preceding_interval"}
    return amounts.transpose(*data.dims)


@process(label="Over a forecast window", group=Group.TIME, palette=True, units=UnitRule.SAME, version="1")
def window_statistic(data, window: list, statistic: Literal["sum", "mean", "max", "min"] = "max"):
    """The ``statistic`` of each place over the steps of one forecast ``window``.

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
