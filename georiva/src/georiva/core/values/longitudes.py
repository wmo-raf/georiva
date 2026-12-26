"""A map kept on longitudes 0..360, read as one from 180 west (#1077).

Every place a value is asked for is in -180..180, so on a grid from 0 to 360 everything west of
Greenwich would be off its edge. Such a raster is read through :class:`_From180West`, which has its
columns in order from 180 west. The order is ingestion's own, :func:`georiva.formats.grid.recentred`,
so an Upstream's grid is laid out as the same grid is when it is ingested from a file.

The tile server lays the same grids out by the same rule, in its own copy
(``titiler-app/app/longitudes.py``): the two must answer the same place alike.
"""

from __future__ import annotations

import numpy as np
from affine import Affine

from georiva.formats.base import UnsupportedGridError
from georiva.formats.grid import recentred, require_degrees
from georiva.geoprocessing.placement import is_lon_lat

#: Why a grid across the 180° line is refused, for an operator, after what it is said of (:func:`why_cells_misplaced`).
CROSSES_180 = (
    "its map crosses the 180° line without going all the way round the globe, "
    "and GeoRiva cannot read the part past the line yet"
)


def from_180_west(src):
    """``src``, an open raster, with its columns from 180 west where it keeps them otherwise; itself
    where it does not, or where its columns cannot be put so (:func:`why_cells_misplaced`)."""
    laid_out = laid_out_from_180_west(src.transform, src.crs, src.width, src.height)
    return _From180West(src, *laid_out) if laid_out else src


def laid_out_from_180_west(grid: Affine, crs, width: int, height: int) -> tuple[np.ndarray, Affine] | None:
    """``(columns, transform)`` of a grid as :func:`from_180_west` reads it: which of its columns goes in each
    place, and where they then are. None for one read as it is stored. ``crs`` is a rasterio ``CRS`` or None."""
    cells = _in_degrees(grid, crs, width, height)
    if cells is None or cells[1][-1] <= 180:
        return None
    latitudes, longitudes = cells
    try:
        require_degrees(latitudes, longitudes, "latitude", "longitude", "")
        columns, placed = recentred(longitudes, "longitude")
    except UnsupportedGridError:
        return None
    if placed[0] == longitudes[0]:
        return None
    return columns, Affine(grid.a, 0.0, placed[0] - grid.a / 2, 0.0, grid.e, grid.f)


def why_cells_misplaced(latitudes: np.ndarray, longitudes: np.ndarray) -> str:
    """Why places west of Greenwich, or past 180, would be missed on a grid of these cell centres,
    for an operator, after what it is said of; empty where every place on it is read."""
    try:
        require_degrees(latitudes, longitudes, "latitude", "longitude", "")
    except UnsupportedGridError:
        return "its map is not placed in degrees of latitude and longitude, so GeoRiva cannot tell where it is"
    try:
        recentred(longitudes, "longitude")
    except UnsupportedGridError:
        return CROSSES_180
    return ""


def why_raster_misplaced(src) -> str:
    """:func:`why_cells_misplaced`, of an open raster; empty for one on a projected grid, or that says no CRS."""
    cells = _in_degrees(src.transform, src.crs, src.width, src.height) if src.crs is not None else None
    return why_cells_misplaced(*cells) if cells is not None else ""


def _in_degrees(grid: Affine, crs, width: int, height: int) -> tuple[np.ndarray, np.ndarray] | None:
    """The latitudes and longitudes its cells are centred on, as stored; None for a grid in other
    coordinates, or a turned one."""
    if (crs is not None and not is_lon_lat(crs)) or grid.a <= 0 or grid.b or grid.d:
        return None
    return _centres(grid.f, grid.e, height), _centres(grid.c, grid.a, width)


def _centres(edge: float, cell: float, count: int) -> np.ndarray:
    return edge + (np.arange(count) + 0.5) * cell


class _From180West:
    """An open raster's ``columns`` in that order, offering the part of a rasterio dataset a session reads through."""

    def __init__(self, src, columns: np.ndarray, transform: Affine):
        self._src = src
        self._columns = columns
        self.transform = transform
        self.crs, self.height, self.width = src.crs, src.height, len(columns)
        self.nodata, self.scales, self.offsets = src.nodata, src.scales, src.offsets
        self.mask_flag_enums, self.colorinterp = src.mask_flag_enums, src.colorinterp

    def read(self, band: int, window=None) -> np.ndarray:
        return self._in_order(self._src.read, band, window)

    def read_masks(self, band: int, window=None) -> np.ndarray:
        return self._in_order(self._src.read_masks, band, window)

    def _in_order(self, read, band: int, window) -> np.ndarray:
        """What ``read`` gives of the cells under ``window``: only the blocks under them are fetched, on each side of
        where the file's own first column falls."""
        from rasterio.windows import Window

        row, rows, col, cols = 0, self.height, 0, self.width
        if window is not None:
            row, rows, col, cols = (int(n) for n in (window.row_off, window.height, window.col_off, window.width))
        columns = self._columns[col : col + cols]
        runs = np.split(columns, np.flatnonzero(np.diff(columns) != 1) + 1)
        parts = [read(band, window=Window(int(run[0]), row, len(run), rows)) for run in runs]
        return parts[0] if len(parts) == 1 else np.hstack(parts)

    def window_transform(self, window) -> Affine:
        from rasterio.windows import transform

        return transform(window, self.transform)

    def index(self, x: float, y: float) -> tuple[int, int]:
        from rasterio.transform import rowcol

        east = self.transform.c + self.width * self.transform.a
        if east < x <= 180:
            # The cell centred on 180 is laid out first: its western half is just short of 180 east.
            x -= 360
        row, col = rowcol(self.transform, x, y)
        return int(row), int(col)
