"""GeoRiva's Areas processes: where a field is above or below levels, as polygons (ADR 0066 §18, §20).

``contour_areas`` turns one field into :class:`Areas` — a polygon per level, in one
direction — and ``clean_polygons`` makes them fit to hand to a person. Nothing here
knows what the field is: rainfall over 50 mm, an index under −1.5 and a temperature
over 35 °C are all areas above or below a level.

An :class:`Areas` keeps the field it was drawn from, so whatever is done to its
polygons, what is inside them can still be said: its summary gives, per level, the
polygon count, the total area, the largest and smallest value inside and whether it
is empty (§15). It is written as one GeoJSON document with a feature per level.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Literal

import numpy as np
from shapely.geometry import mapping

from georiva.geoprocessing import areas as geometry

from .processes import Field, Group, Kind, UnitRule, process


@dataclass(frozen=True)
class Level:
    level: float
    shape: object  # a shapely MultiPolygon


@dataclass(frozen=True)
class Areas:
    """A product's vector result: a polygon per level, and the field they were drawn from."""

    levels: tuple
    direction: str
    #: The ``y, x`` field they were drawn on, computed: what is inside the polygons is read from it.
    source: object = field(repr=False, compare=False)
    attrs: dict = field(default_factory=dict)
    #: ``(west, south, east, north)`` of what they were clipped to; ``None`` for areas of the whole field.
    within: tuple | None = None

    def compute(self):
        return self

    @property
    def units(self) -> str:
        return self.attrs.get("units", "")

    def level_summary(self, level: Level) -> dict:
        x, y = self.source["x"].values, self.source["y"].values
        largest, smallest = geometry.extremes_inside(self.source.values, x, y, level.shape)
        polygons = 0 if level.shape.is_empty else len(level.shape.geoms)
        return {
            "level": level.level,
            "polygons": polygons,
            "area_km2": round(geometry.area_km2(level.shape), 3),
            "max": largest,
            "min": smallest,
            "empty": polygons == 0,
        }

    def summary(self) -> dict:
        """What the areas hold, per level, for the output event (ADR 0066 §15)."""
        levels = [self.level_summary(level) for level in self.levels]
        return {
            "direction": self.direction,
            "units": self.units,
            "levels": levels,
            "empty": all(level["empty"] for level in levels),
        }

    def feature_collection(self) -> dict:
        """The GeoJSON document: one feature per level, its summary in its properties."""
        features = []
        for level in self.levels:
            properties = {**self.level_summary(level), "direction": self.direction, "units": self.units}
            features.append({"type": "Feature", "geometry": mapping(level.shape), "properties": properties})
        return {"type": "FeatureCollection", "features": features}

    def bounds(self) -> list[float]:
        """``[west, south, east, north]`` of what they were drawn over: the field, or the part of it inside what
        they were clipped to. Not of the areas themselves: a dry day covers its country too."""
        x, y = self.source["x"].values, self.source["y"].values
        dx = abs(x[1] - x[0]) if len(x) > 1 else 0.0
        dy = abs(y[1] - y[0]) if len(y) > 1 else 0.0
        whole = float(x.min() - dx / 2), float(y.min() - dy / 2), float(x.max() + dx / 2), float(y.max() + dy / 2)
        return list(_overlap(whole, self.within) or whole)

    def clipped(self, boundary) -> Areas:
        """These areas inside ``boundary`` (a shapely geometry)."""
        return replace(
            self,
            levels=tuple(Level(lv.level, geometry.clean(lv.shape, clip=boundary)) for lv in self.levels),
            within=self._within(boundary),
        )

    def _within(self, boundary) -> tuple:
        """The box they are inside once clipped to ``boundary`` too."""
        return _overlap(self.within, boundary.bounds) or tuple(boundary.bounds)


def _overlap(one, other) -> tuple | None:
    """The box two boxes share; the other where one is ``None``, and ``None`` where they share none."""
    if one is None or other is None:
        return one or other
    west, south, east, north = (
        max(one[0], other[0]),
        max(one[1], other[1]),
        min(one[2], other[2]),
        min(one[3], other[3]),
    )
    return (west, south, east, north) if west < east and south < north else None


def _numbers(levels) -> list[float]:
    values = list(getattr(levels, "root", levels) or [])
    if not values:
        raise ValueError("Name at least one level")
    try:
        numbers = [float(getattr(v, "root", v)) for v in values]
    except (TypeError, ValueError) as e:
        raise ValueError(f"Each level is a number, not {levels!r}") from e
    return [int(n) if n.is_integer() else n for n in numbers]


@process(
    label="Areas above or below thresholds",
    group=Group.AREAS,
    palette=True,
    accepts=Kind.RASTER,
    produces=Kind.VECTOR,
    units=UnitRule.SAME,
    version="2",
    fields={"levels": Field.LEVELS},
    choices={
        "direction": {"above": "Above (at or above the level)", "below": "Below (at or below the level)"},
        "outline": {"smooth": "Smooth (between cell centres)", "cells": "Whole cells"},
    },
    help_texts={
        "outline": (
            "Smooth suits continuous data, such as rainfall or temperature. Choose whole cells for classes and "
            "counts, such as alert classes. If a clean-up step follows, set its gaps, smallest part and simplifying "
            "to 0 to keep exactly those cells: closing gaps adds cells that are not at the level, and the other two "
            "lose the smallest areas."
        )
    },
)
def contour_areas(
    data,
    levels: list,
    direction: Literal["above", "below"] = "above",
    outline: Literal["smooth", "cells"] = "smooth",
):
    """The areas where one field is above (or below) each of the levels chosen.

    ``levels`` are the thresholds, one area each. ``direction`` is ``above`` (at or above
    the level) or ``below`` (at or below it). A missing value is outside every area.

    ``outline`` is how an area's edge is drawn. ``smooth``: the field is contoured along
    the level, between cell centres, so the edge follows the values rather than the cells.
    ``cells``: the area is the cells at or above (or below) the level, whole, for classes
    and counts, which have nothing between one value and the next. It is chosen, never told
    from the data: a rainfall field may hold only whole numbers one day.
    """
    if "t" in data.dims and data.sizes["t"] == 1:
        # One period, as a product run for each arriving period reads it: that period's field.
        data = data.isel(t=0, drop=True)
    if set(data.dims) != {"y", "x"}:
        raise ValueError(f"Areas are drawn on one field (y, x), not {tuple(data.dims)}: reduce over time first")
    if direction not in geometry.DIRECTIONS:
        raise ValueError(f"The direction is above or below, not {direction!r}")
    if outline not in geometry.OUTLINES:
        raise ValueError(f"The outline is {' or '.join(geometry.OUTLINES)}, not {outline!r}")
    draw = geometry.whole_cells if outline == geometry.CELLS else geometry.contour
    source = data.transpose("y", "x").compute()
    x, y = source["x"].values, source["y"].values
    values = np.asarray(source.values, dtype="float64")
    levels = tuple(Level(lv, draw(values, x, y, lv, direction)) for lv in _numbers(levels))
    return Areas(levels=levels, direction=direction, source=source, attrs=dict(data.attrs))


@process(
    label="Clean up polygons",
    group=Group.AREAS,
    palette=True,
    accepts=Kind.VECTOR,
    produces=Kind.VECTOR,
    units=UnitRule.SAME,
    version="2",
    takes_run=True,
    labels={
        "close_km": "Close gaps narrower than (km)",
        "min_area_km2": "Drop parts smaller than (km²)",
        "simplify_km": "Simplify outlines within (km)",
        "holes": "Keep holes",
        "clip": "Clip to the catalog's boundary",
    },
)
def clean_polygons(
    run,
    data,
    close_km: float = 0.0,
    min_area_km2: float = 0.0,
    simplify_km: float = 0.0,
    holes: bool = True,
    clip: bool = True,
):
    """Areas made fit to hand to a person, at every level.

    Gaps narrower than ``close_km`` are closed, holes removed unless ``holes``,
    outlines simplified within ``simplify_km``, the result made valid and, with
    ``clip``, clipped to the boundary of the catalog the product writes to; parts
    smaller than ``min_area_km2`` are dropped.
    """
    if not isinstance(data, Areas):
        raise ValueError("Clean up polygons takes areas: draw them with 'Areas above or below thresholds' first")
    boundary = getattr(run, "boundary", None) if clip else None
    cleaned = tuple(
        Level(
            level.level,
            geometry.clean(
                level.shape,
                close=geometry.degrees(close_km),
                min_area_km2=float(min_area_km2),
                simplify=geometry.degrees(simplify_km),
                holes=bool(holes),
                clip=boundary,
            ),
        )
        for level in data.levels
    )
    return replace(data, levels=cleaned, within=data._within(boundary) if boundary is not None else data.within)
