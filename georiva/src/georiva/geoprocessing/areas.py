"""Areas where a field is above or below a level, as polygons (ADR 0066 §20).

Pure: arrays and shapely geometries in, geometries and numbers out; no Django, no
storage. Coordinates are a regular grid's cell centres (``x`` west to east, ``y``
in row order, either way up), in degrees of longitude and latitude.

:func:`contour` follows the continuous field along the level, interpolating between
cell centres (marching squares), not cell by cell, so an area's edge is not a
staircase. :func:`whole_cells` is for classes and counts, which have nothing between
one value and the next for a line to follow: the area is the cells themselves.
:func:`clean` then makes the polygons fit to hand to a person: close
narrow gaps, drop specks, remove holes, simplify, clip, make valid.
"""

from __future__ import annotations

import math

import numpy as np
from shapely import STRtree, contains_xy, make_valid
from shapely.geometry import GeometryCollection, MultiPolygon, Point, Polygon
from shapely.ops import unary_union

ABOVE, BELOW = "above", "below"
DIRECTIONS = (ABOVE, BELOW)

SMOOTH, CELLS = "smooth", "cells"
OUTLINES = (SMOOTH, CELLS)

#: The mean Earth radius, km (IUGG): areas are on the sphere, close enough for warning areas.
EARTH_RADIUS_KM = 6371.0088


def contour(field, x, y, level: float, direction: str = ABOVE) -> MultiPolygon:
    """The area where ``field`` is at or above ``level`` (``above``), or at or below it (``below``).

    ``field`` is ``(len(y), len(x))``. A missing value (NaN) is outside; an area
    reaching the grid's edge is closed along it, half a cell out. A cell equal to the
    level is inside: the line is drawn a millionth of the field's spread short of it
    (:func:`_just_under`), so it passes just outside that cell's centre.
    """
    values, level = _upwards(field, level, direction)
    finite = np.isfinite(values)
    if not finite.any():
        return MultiPolygon()
    lowest, highest = float(values[finite].min()), float(values[finite].max())
    level = _just_under(level, highest - lowest)
    if highest <= level:
        return MultiPolygon()
    # Outside: a value as far below the level as the highest is above it, so an edge
    # with the outside falls about half way to the next cell centre.
    outside = level - (highest - level)
    padded = np.pad(np.where(finite, values, outside), 1, constant_values=outside)

    from skimage.measure import find_contours

    x, y = np.asarray(x, dtype="float64"), np.asarray(y, dtype="float64")
    xs = _padded_axis(x)
    ys = _padded_axis(y)
    rings = []
    for line in find_contours(padded, level):
        rows, cols = line[:, 0], line[:, 1]
        coords = np.column_stack([np.interp(cols, np.arange(len(xs)), xs), np.interp(rows, np.arange(len(ys)), ys)])
        if len(coords) >= 4:
            polygon = Polygon(coords)
            if polygon.area > 0:
                rings.append(polygon)
    return _nest(rings)


def whole_cells(field, x, y, level: float, direction: str = ABOVE) -> MultiPolygon:
    """The cells of ``field`` at or above ``level`` (``above``), or at or below it (``below``), whole.

    Takes what :func:`contour` does. A cell reaches half way to its neighbours' centres,
    and as far out at the grid's edge; a missing value (NaN) is outside. Cells sharing a
    side are one polygon, cells touching only at a corner are two.
    """
    values, level = _upwards(field, level, direction)
    # Compared as the 32-bit values fields are stored as: 0.7 is stored as 0.69999999, and is at 0.7.
    inside = np.isfinite(values) & (values.astype("float32") >= np.float32(level))
    if not inside.any():
        return MultiPolygon()

    from rasterio.features import shapes

    xs = _cell_edges(np.asarray(x, dtype="float64"))
    ys = _cell_edges(np.asarray(y, dtype="float64"))

    def placed(ring):
        # Outlined in columns and rows of cell corners, then put where those corners are.
        corners = np.asarray(ring).astype(int)
        return np.column_stack([xs[corners[:, 0]], ys[corners[:, 1]]])

    polygons = []
    for outline, _value in shapes(inside.astype("uint8"), mask=inside, connectivity=4):
        shell, *holes = outline["coordinates"]
        # A ring may touch itself at a corner, which is not valid as it stands.
        polygons.append(make_valid(Polygon(placed(shell), [placed(hole) for hole in holes])))
    return _polygonal(unary_union(polygons))


def _upwards(field, level: float, direction: str) -> tuple[np.ndarray, float]:
    """``field`` and ``level`` such that the area is where the field is at or above the level: both negated
    for ``below``."""
    if direction not in DIRECTIONS:
        raise ValueError(f"A direction is {' or '.join(DIRECTIONS)}, not {direction!r}")
    values = np.asarray(field, dtype="float64")
    return (-values, -float(level)) if direction == BELOW else (values, float(level))


def _just_under(level: float, spread: float) -> float:
    """``level`` lowered by a millionth of the field's ``spread``, and by no less than what a 32-bit value
    of it may be rounded by (0.7 is stored as 0.69999999): a contour at the level itself leaves out the
    cells equal to it."""
    return level - (max(spread * 1e-6, abs(level) * 2.0**-23) or 1e-6)


def _padded_axis(axis: np.ndarray) -> np.ndarray:
    step = axis[1] - axis[0] if len(axis) > 1 else 1.0
    return np.concatenate([[axis[0] - step], axis, [axis[-1] + step]])


def _cell_edges(axis: np.ndarray) -> np.ndarray:
    """The edges of the cells centred on ``axis``, one more than there are cells."""
    padded = _padded_axis(axis)
    return (padded[:-1] + padded[1:]) / 2


def _nest(rings: list[Polygon]) -> MultiPolygon:
    """Polygons from closed rings of one level: a ring inside an odd number of others is a hole."""
    if not rings:
        return MultiPolygon()
    tree = STRtree(rings)
    depth, parent = [], []
    for i, ring in enumerate(rings):
        # Rings of one level never cross: one vertex says which others hold the whole ring.
        point = Point(ring.exterior.coords[0])
        holders = [j for j in tree.query(point, predicate="intersects") if j != i and rings[j].contains(point)]
        depth.append(len(holders))
        parent.append(min(holders, key=lambda j: rings[j].area) if holders else None)
    holes: dict[int, list] = {}
    for i, d in enumerate(depth):
        if d % 2 == 1:
            holes.setdefault(parent[i], []).append(rings[i].exterior.coords)
    shells = [Polygon(rings[i].exterior.coords, holes.get(i, [])) for i, d in enumerate(depth) if d % 2 == 0]
    return _polygonal(unary_union([make_valid(s) for s in shells]))


def _polygonal(geometry) -> MultiPolygon:
    """The polygons of ``geometry``, as one MultiPolygon (empty when it has none)."""
    if geometry is None or geometry.is_empty:
        return MultiPolygon()
    if isinstance(geometry, Polygon):
        return MultiPolygon([geometry])
    if isinstance(geometry, MultiPolygon):
        return geometry
    if isinstance(geometry, GeometryCollection):
        parts = [p for g in geometry.geoms for p in _polygonal(g).geoms]
        return MultiPolygon(parts) if parts else MultiPolygon()
    return MultiPolygon()


def clean(
    geometry,
    *,
    close: float = 0.0,
    min_area_km2: float = 0.0,
    simplify: float = 0.0,
    holes: bool = True,
    clip=None,
) -> MultiPolygon:
    """``geometry`` made fit to hand to a person.

    In order: gaps narrower than ``close`` (degrees) are closed, holes removed
    unless ``holes``, outlines simplified within ``simplify`` (degrees), the result made
    valid and clipped to ``clip`` (a geometry, or ``None``), and parts smaller than
    ``min_area_km2`` dropped.
    """
    shape = _polygonal(geometry)
    if shape.is_empty:
        return shape
    if close > 0:
        # Grown by half the width and shrunk back: the two sides of a narrower gap meet.
        shape = _polygonal(shape.buffer(close / 2).buffer(-close / 2))
    if not holes:
        shape = MultiPolygon([Polygon(p.exterior.coords) for p in shape.geoms])
    if simplify > 0:
        shape = _polygonal(shape.simplify(simplify, preserve_topology=True))
    shape = _polygonal(make_valid(unary_union(list(shape.geoms)))) if not shape.is_empty else shape
    if clip is not None and not shape.is_empty:
        shape = _polygonal(make_valid(shape.intersection(clip)))
    if min_area_km2 > 0:
        kept = [p for p in shape.geoms if area_km2(p) >= min_area_km2]
        shape = MultiPolygon(kept) if kept else MultiPolygon()
    return shape


def _ring_area_km2(coords) -> float:
    """A ring's area on the sphere (the spherical excess, as many web maps measure it)."""
    points = np.radians(np.asarray(coords, dtype="float64"))
    if len(points) < 3:
        return 0.0
    lon, lat = points[:, 0], points[:, 1]
    total = np.sum((np.roll(lon, -1) - lon) * (2 + np.sin(lat) + np.sin(np.roll(lat, -1))))
    return abs(total) * EARTH_RADIUS_KM**2 / 2


def area_km2(geometry) -> float:
    """The area of ``geometry`` (lon/lat degrees) in km², holes not counted."""
    total = 0.0
    for polygon in _polygonal(geometry).geoms:
        total += _ring_area_km2(polygon.exterior.coords)
        total -= sum(_ring_area_km2(hole.coords) for hole in polygon.interiors)
    return max(total, 0.0)


def extremes_inside(field, x, y, geometry) -> tuple[float | None, float | None]:
    """``(largest, smallest)`` value of the cells whose centres are inside ``geometry``; ``(None, None)`` for none."""
    shape = _polygonal(geometry)
    if shape.is_empty:
        return None, None
    xx, yy = np.meshgrid(np.asarray(x, dtype="float64"), np.asarray(y, dtype="float64"))
    values = np.asarray(field, dtype="float64")
    inside = contains_xy(shape, xx, yy) & np.isfinite(values)
    if not inside.any():
        return None, None
    chosen = values[inside]
    return float(chosen.max()), float(chosen.min())


def degrees(km: float) -> float:
    """A distance along the ground, km, as degrees: what :func:`clean` takes, at the equator."""
    return float(km) / (math.pi * EARTH_RADIUS_KM / 180)
