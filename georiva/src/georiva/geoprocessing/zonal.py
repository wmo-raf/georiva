"""
Zonal statistics over an in-memory raster array.

Pure compute: takes a numpy array + affine transform + CRS and a set of
geometries (GeoJSON or shapely, in EPSG:4326), and returns per-geometry stats. No Django
models — callers build the geometries (e.g. from AdminBoundary) and own that
adapter layer.
"""

from __future__ import annotations

import json
import logging
import math

import numpy as np
import shapely
from rasterio.crs import CRS as RasterioCRS
from rasterio.warp import transform_geom
from shapely.geometry import mapping, shape
from shapely.geometry.base import BaseGeometry

logger = logging.getLogger(__name__)

_CRS_4326 = RasterioCRS.from_epsg(4326)

EMPTY_STATS = {
    "mean": None,
    "min": None,
    "max": None,
    "sum": None,
    "std": None,
    "count": None,
}


def reproject_geometry(geom: dict, dst_crs, src_crs=_CRS_4326) -> dict:
    """Reproject a GeoJSON geometry from ``src_crs`` (default EPSG:4326) to ``dst_crs``."""
    dst = RasterioCRS.from_user_input(dst_crs)
    if dst == src_crs:
        return geom
    out = transform_geom(src_crs, dst, geom)
    if isinstance(out, str):  # older rasterio returns a JSON string
        out = json.loads(out)
    return out


def _covering_window(transform, shape, bounds) -> tuple[slice, slice] | None:
    """
    The rows and columns of a ``shape`` grid that can hold a cell inside
    ``bounds`` (in the grid's CRS), or None when it lies off the grid. A cell
    wider on each side than it need be, so rounding cannot lose an edge cell.
    """
    left, bottom, right, top = bounds
    corners = [~transform * corner for corner in ((left, bottom), (left, top), (right, bottom), (right, top))]
    cols = [col for col, _ in corners]
    rows = [row for _, row in corners]

    height, width = shape
    row_from, row_to = max(math.floor(min(rows)) - 1, 0), min(math.ceil(max(rows)) + 1, height)
    col_from, col_to = max(math.floor(min(cols)) - 1, 0), min(math.ceil(max(cols)) + 1, width)
    if row_from >= row_to or col_from >= col_to:
        return None
    return slice(row_from, row_to), slice(col_from, col_to)


#: The most cells tested against a geometry at once. Their coordinates take 16
#: bytes each, so a fine grid under a large country is worked through in blocks.
_CELLS_PER_BLOCK = 1_000_000


def _cells_inside(data: np.ndarray, transform, geom, rows: slice, cols: slice) -> np.ndarray:
    """
    The values of ``data`` in the window ``rows`` × ``cols`` whose cell centre
    lies inside ``geom``, row by row.

    The centres are tested with shapely rather than the geometry burned with
    ``rasterio.features``: that sets up a GDAL environment for every geometry,
    AWS session included, at several milliseconds each whatever its size.
    """
    col_centres = np.arange(cols.start, cols.stop) + 0.5
    block = max(_CELLS_PER_BLOCK // len(col_centres), 1)
    found = []
    for start in range(rows.start, rows.stop, block):
        stop = min(start + block, rows.stop)
        col, row = np.meshgrid(col_centres, np.arange(start, stop) + 0.5)
        x = transform.a * col + transform.b * row + transform.c
        y = transform.d * col + transform.e * row + transform.f
        found.append(data[start:stop, cols][shapely.contains_xy(geom, x, y)])
    return np.concatenate(found)


def _cell_of(data: np.ndarray, transform, geom) -> float | None:
    """The value of the one cell that ``geom`` lies in, by a point inside it;
    None where that cell is off the grid or has no value."""
    inside = shapely.point_on_surface(geom)
    col, row = (math.floor(at) for at in ~transform * (inside.x, inside.y))
    height, width = data.shape
    if not (0 <= row < height and 0 <= col < width) or not np.isfinite(data[row, col]):
        return None
    return float(data[row, col])


def mask_and_aggregate(data: np.ndarray, transform, geom, *, label=None) -> dict:
    """
    Aggregate the cells of ``data`` whose centre lies inside ``geom``, NaN left
    out. ``geom`` is a shapely geometry in the grid's CRS.

    Only the window the geometry covers is looked at, so the cost follows the
    geometry's size and not the grid's.

    A geometry too small for the grid, holding no cell centre, is given the
    value of the cell it lies in as its mean, min and max, with a ``count`` of 0
    to tell it by and no sum or std: no cell is its own (#985).

    Returns all-None stats if the geometry is None or empty, is off the grid, or
    has only cells without a value.
    """
    if geom is None or geom.is_empty:
        return dict(EMPTY_STATS)

    try:
        window = _covering_window(transform, data.shape, geom.bounds)
        if window is None:
            return dict(EMPTY_STATS)
        shapely.prepare(geom)  # kept on the geometry, so done once for one that is reused
        cells = _cells_inside(data, transform, geom, *window)
        if len(cells) == 0:
            value = _cell_of(data, transform, geom)
            if value is None:
                return dict(EMPTY_STATS)
            return {**EMPTY_STATS, "mean": value, "min": value, "max": value, "count": 0}

        valid = cells[np.isfinite(cells)]

        if len(valid) == 0:
            return dict(EMPTY_STATS)

        return {
            "mean": float(np.mean(valid)),
            "min": float(np.min(valid)),
            "max": float(np.max(valid)),
            "sum": float(np.sum(valid)),
            "std": float(np.std(valid)),
            "count": int(len(valid)),
        }
    except Exception as exc:
        logger.warning("Zonal mask failed for %s: %s", label, exc)
        return dict(EMPTY_STATS)


def zonal_stats_from_array(data, transform, crs, geometries) -> list[dict]:
    """
    Compute zonal statistics for many geometries against one 2-D array.

    Parameters
    ----------
    data : np.ndarray
        2-D float array with NaN for nodata.
    transform : affine.Affine
        Pixel → geographic transform.
    crs : str
        Raster CRS (WKT or EPSG string).
    geometries : iterable of (key, geom)
        ``key`` is any identifier echoed back on the result; ``geom`` is a
        GeoJSON geometry dict or a shapely geometry, in EPSG:4326 (or None).

    Returns
    -------
    list[dict]
        One dict per geometry: ``{"key": key, mean, min, max, sum, std, count}``,
        ``count`` 0 for one too small for the grid (:func:`mask_and_aggregate`).
    """
    geometries = list(geometries)
    if not geometries:
        return []

    raster_crs = RasterioCRS.from_user_input(crs)
    data = np.asarray(data, dtype=np.float32)

    results = []
    for key, geom in geometries:
        try:
            if geom is not None and not isinstance(geom, BaseGeometry):
                geom = shape(geom)
            if geom is not None and raster_crs != _CRS_4326:
                geom = shape(reproject_geometry(mapping(geom), raster_crs))
        except Exception as exc:
            logger.warning("Failed to prepare geometry %s: %s", key, exc)
            geom = None
        stats = mask_and_aggregate(data, transform, geom, label=key)
        stats["key"] = key
        results.append(stats)

    return results
