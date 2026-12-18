"""The names a product's graph and arguments use, shared by every part of :mod:`georiva.processing.products`."""

from __future__ import annotations

from datetime import timedelta

#: The argument a fixed product's range is in, and the graph parameter it is read as.
RANGE = "range"


#: A per-run unit's run and window, as the graph's parameters read them; and how many days of windows.
RUN = "run"


WINDOW = "window"


DAYS = "days"


DEFAULT_DAYS = 5


WINDOW_HOURS = 24


#: The process a running total is undone with, and the one summing it over a window.
UNDO_RUNNING_TOTAL = "deaccumulate"


WINDOW_STATISTIC = "window_statistic"


#: What a variant becomes: Items in the product's one output collection, or a collection each.
VARIANT_ITEMS = "items"


VARIANT_COLLECTIONS = "collections"


#: The parameter a per-arrival product's arriving input is loaded by: one period's instant.
PERIOD = "period"


#: How long a period's instant is: an arriving input is loaded over ``[time, time + this)``.
PERIOD_INSTANT = timedelta(seconds=1)


#: The argument saying how many periods a per-arrival product's arriving input is read over, its own the
#: last (1 when it names none); and the most it may.
LOOKBACK = "lookback"


MAX_LOOKBACK = 120


#: The processes whose ``slot`` names the calendar slot they read; an input load is read for that slot only.
SLOT_PROCESSES = ("slot_normal", "spi_fit")


#: The processes matching each period to its calendar slot in these inputs: each is read for that slot only.
SLOT_MATCHING = {"slot_anomaly": ("normal",), "spi": ("alpha", "beta", "prob_zero")}


#: The format of an output of areas.
GEOJSON = "geojson"


#: The dimension a result of several fields holds them along (openEO's), each written as a Variable.
BANDS = "bands"
