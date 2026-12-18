"""GeoRiva's climate processes (ADR 0066 §17, §24): what a normal and an anomaly are made with.

A normal is computed per **calendar slot** (``georiva.geoprocessing.slots``): one
value per place for every 11–20 June of a baseline, not one per year. The slot is a
variant of the product, so each slot is one unit and one output Item.
"""

from __future__ import annotations

import numpy as np

from georiva.geoprocessing import slots

from .processes import Group, UnitRule, process


@process(label="Calendar normal", group=Group.CLIMATE, palette=True, units=UnitRule.SAME, version="1")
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
