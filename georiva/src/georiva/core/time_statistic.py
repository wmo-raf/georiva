"""
What a source says of a field's time statistic (#818, ADR 0051).

A field is either a value at its time (`instant`) or a statistic — a sum,
mean, maximum or minimum — over a window: since its run started, since it last
reset (every so many hours of the run), or over the interval before each step. A Variable declares which
(`Variable.time_statistic`, `Variable.statistic_window` and
`Variable.statistic_reset_hours`); the source sets it when the Variable is
created, from what it says here. Each reader returns `None` where its source
says nothing it understands: no declaration, not `instant`.

Pure: no Django, no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass

INSTANT_STATISTIC = "instant"
RUN_START = "run_start"
PRECEDING_INTERVAL = "preceding_interval"
#: Since the last reset, which comes every `reset_hours` of the run: NOAA's GFS and GEFS total rain from
#: +0h to +6h, then start again (#1037).
SINCE_RESET = "since_reset"


@dataclass(frozen=True)
class Declared:
    """A time statistic and its window. The window is empty for `instant`, and
    for a statistic whose source does not say what it is over."""

    statistic: str
    window: str = ""
    #: How many hours of the run come between resets, for `since_reset` only.
    reset_hours: int | None = None

    @property
    def is_instant(self) -> bool:
        return self.statistic == INSTANT_STATISTIC

    def fields(self) -> dict[str, str | int | None]:
        """The Variable fields this declaration sets."""
        return {
            "time_statistic": self.statistic,
            "statistic_window": self.window,
            "statistic_reset_hours": self.reset_hours,
        }

    @property
    def window_unstated(self) -> bool:
        """Whether it is a statistic over a window its source does not name."""
        return not self.is_instant and not self.window

    @property
    def is_running_total(self) -> bool:
        """Whether its steps each hold what the step before held and more, so
        that adding them up counts the same rain many times: a difference
        between steps says what each added. Of what resets, a sum only: a mean's
        steps do not differ by what fell."""
        return self.window == RUN_START or (self.window == SINCE_RESET and self.statistic == "sum")

    def agrees_with(self, said: Declared | None) -> bool:
        """Whether what a source `said` agrees with this. One that says nothing
        agrees, and one that names no window agrees with any."""
        if said is None:
            return True
        if said.window_unstated:
            return said.statistic == self.statistic
        return said == self

    def __str__(self) -> str:
        if self.is_instant:
            return self.statistic
        if self.window_unstated:
            return f"{self.statistic} (window not stated)"
        every = f", every {self.reset_hours} h" if self.reset_hours else ""
        return f"{self.statistic} ({self.window.replace('_', ' ')}{every})"


INSTANT = Declared(INSTANT_STATISTIC)

#: ecCodes' `stepType` — and the dynamical.org stores' `step_type`, which copies it — as a statistic.
_STEP_TYPES = {"accum": "sum", "avg": "mean", "max": "max", "min": "min"}

#: CF `cell_methods` methods over time, as a statistic.
_CELL_METHODS = {"sum": "sum", "mean": "mean", "maximum": "max", "minimum": "min"}

_CELL_METHOD_TIME = re.compile(r"\btime\s*:\s*(\w+)")


def from_store_array(path: str, attrs: Mapping) -> Declared | None:
    """An Upstream store array's declaration: its `step_type`, with its window
    from its name (AIFS ends a running total's in `_run_total`) or its
    `comment`. `accum` says a field is a sum and not what over, so where neither
    names it the window is left unstated, for a person to give: guessed, a total
    that resets every few hours was read as each step's own (#1037)."""
    step_type = str(attrs.get("step_type") or "")
    if step_type == "instant":
        return INSTANT
    statistic = _STEP_TYPES.get(step_type)
    if statistic is None:
        return None
    comment = str(attrs.get("comment") or "").lower()
    since_start = "_run_total" in path.lower() or "initialization time" in comment or "since the start" in comment
    if since_start:
        return Declared(statistic, RUN_START)
    return Declared(statistic) if statistic == "sum" else Declared(statistic, PRECEDING_INTERVAL)


def from_grib_step_type(step_type: str | None) -> Declared | None:
    """A GRIB message's declaration, from cfgrib's `GRIB_stepType`. GRIB's
    stepType does not say where an accumulation's window starts; a forecast's
    (ECMWF `tp`, `ssrd`) runs from its start, and is taken to. An average or
    an extreme is over the interval before its step."""
    if step_type == "instant":
        return INSTANT
    statistic = _STEP_TYPES.get(step_type or "")
    if statistic is None:
        return None
    return Declared(statistic, RUN_START if statistic == "sum" else PRECEDING_INTERVAL)


def from_cell_methods(cell_methods: str | None) -> Declared | None:
    """A NetCDF variable's declaration, from its CF `cell_methods` over time.
    A CF statistic is over the cell's own interval: the one before its time."""
    found = _CELL_METHOD_TIME.search(cell_methods or "")
    if found is None:
        return None
    method = found.group(1)
    if method == "point":
        return INSTANT
    statistic = _CELL_METHODS.get(method)
    return Declared(statistic, PRECEDING_INTERVAL) if statistic else None
