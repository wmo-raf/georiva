"""GeoRiva's climate processes (ADR 0066 §17, §24): what a normal and an anomaly are made with.

A normal is computed per **calendar slot** (``georiva.geoprocessing.slots``): one
value per place for every 11–20 June of a baseline, not one per year. The slot is a
variant of the product, so each slot is one unit and one output Item.

An anomaly compares each period with the normal of its own slot. A normal collection
is loaded with a ``slot`` coordinate (its Items' ``georiva:slot``) and the slots'
resolution in ``slot_resolution``: the match is on the slot, never on the year the
normal's Item is filed under.
"""

from __future__ import annotations

import numpy as np

from georiva.geoprocessing import slots

from .processes import Field, Group, Kind, UnitRule, process


@process(
    label="Calendar normal",
    group=Group.CLIMATE,
    palette=True,
    units=UnitRule.SAME,
    version="1",
    fields={"slot": Field.SLOT},
    labels={"slot": "Calendar slot", "min_count": "Fewest values for a normal"},
)
def slot_normal(data, slot: dict, min_count: int = 1):
    """The mean of each place over the time steps of one calendar slot.

    ``slot`` is a month, dekad or pentad of the year (``{"resolution": "dekad",
    "index": 17}``); the time steps in it are chosen by their dates before any is
    read. A place with fewer than ``min_count`` values, missing ones not counted, has
    no normal: a mean of too few years is a weak reference to compare against.
    """
    resolution, _ = slots.parse(slot)
    times = data.indexes["t"]
    chosen = np.flatnonzero(slots.indices(times, resolution) == slot["index"])
    selected = data.isel(t=chosen)
    count = selected.notnull().sum("t")
    normal = selected.mean("t", skipna=True).where(count >= max(int(min_count), 1))
    normal.attrs = dict(data.attrs)
    return normal


#: The coordinate and attribute ``load_collection`` gives a collection of calendar-slot Items.
SLOT_COORD = "slot"
SLOT_RESOLUTION = "slot_resolution"


@process(
    label="Anomaly against a normal",
    group=Group.CLIMATE,
    palette=True,
    accepts=Kind.RASTER,
    units=UnitRule.DIFFERENCE,
    version="1",
    fields={"normal": Field.STEP},
    labels={"relative": "Relative: a fraction of the normal"},
)
def slot_anomaly(data, normal, relative: bool = False):
    """Each period's departure from the normal of its own calendar slot.

    ``normal`` is a collection of calendar-slot normals (a ``slot_normal`` product's
    output); each time step of ``data`` is compared with the normal whose slot holds
    it, whatever year that normal is filed under, and only that normal is read. The
    anomaly is ``data - normal``, in the difference unit of the data's unit; with
    ``relative`` it is ``(data - normal) / normal``, without a unit, and has no value
    where the normal is zero.
    """
    from georiva.core.unit_utils import difference_unit
    from georiva.geoprocessing.algebra import safe_divide

    if SLOT_COORD not in normal.coords or not normal.attrs.get(SLOT_RESOLUTION):
        raise ValueError("The normal is not a collection of calendar slot normals: it has no slot to match on")
    units = data.attrs.get("units")
    if normal.attrs.get("units") != units:
        raise ValueError(f"The normal is in {normal.attrs.get('units')!r}, the data in {units!r}: one unit, please")
    resolution = normal.attrs[SLOT_RESOLUTION]
    held = [int(i) for i in np.asarray(normal[SLOT_COORD].values)]
    wanted = slots.indices(data.indexes["t"], resolution)
    positions = []
    for index in wanted:
        if int(index) not in held:
            slot = slots.label({"resolution": resolution, "index": int(index)})
            raise ValueError(f"The normal has no {slot}")
        positions.append(held.index(int(index)))
    matched = normal.isel(t=positions).drop_vars(SLOT_COORD).assign_coords(t=data["t"])
    difference = data - matched
    if relative:
        result = safe_divide(difference, matched)
        result.attrs = {**data.attrs, "units": "dimensionless"}
    else:
        result = difference
        result.attrs = {**data.attrs, "units": difference_unit(units)}
    return result


def decimal_years(times) -> np.ndarray:
    """Each of ``times`` (a pandas ``DatetimeIndex``) as a year and the fraction of it gone: 1 July 2001 is 2001.496."""
    import pandas as pd

    starts = pd.to_datetime({"year": times.year, "month": 1, "day": 1})
    ends = pd.to_datetime({"year": times.year + 1, "month": 1, "day": 1})
    gone = (times - pd.DatetimeIndex(starts)) / (pd.DatetimeIndex(ends) - pd.DatetimeIndex(starts))
    return np.asarray(times.year, dtype="float64") + np.asarray(gone, dtype="float64")


@process(label="Linear trend", group=Group.CLIMATE, palette=True, units=UnitRule.DIFFERENCE, version="1")
def linear_trend(data):
    """The change of each place per year: the slope of a straight line fitted to its values over time.

    The line is fitted by least squares against each step's date, in years, missing
    values left out. A trend of the years' means is fitted to a cube aggregated to
    years first; a trend of the months themselves, to a monthly cube. Its unit is a
    difference of the input's, per year.
    """
    from georiva.core.unit_utils import difference_unit

    dated = data.assign_coords(t=decimal_years(data.indexes["t"]))
    if dated.chunks is not None:
        dated = dated.chunk({"t": -1})
    slope = dated.polyfit(dim="t", deg=1, skipna=True).polyfit_coefficients.sel(degree=1, drop=True)
    slope.attrs = {**data.attrs, "units": difference_unit(data.attrs.get("units", ""))}
    slope.name = data.name
    return slope
