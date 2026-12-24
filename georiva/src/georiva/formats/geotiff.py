"""
GeoTIFF Format Plugin (Lazy-first)

Two jobs:
1. List variables (bands) in a GeoTIFF file.
2. Open a band lazily for streaming stats or materialized extraction.

Design:
- Variables are exposed as "band_1", "band_2", ..., "band_N".
- Band index is derived from the variable name.
- open_variable() reads with rasterio, a block of cells at a time as dask asks for them.
  extract_variable() is the base's, which reads through it.
- Values are what the band declares them to be: its nodata value and the cells the file's mask
  or alpha band hides are NaN, and its scale and offset are applied.
- Timestamps are parsed from the filename.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import dask.array as da
import numpy as np
import rasterio
import xarray as xr
from rasterio.windows import Window

from georiva.core.storage.filename import parse_filename, split_valid_time
from georiva.formats.mask import hidden_cells
from georiva.geoprocessing.placement import crs_name, is_geographic
from georiva.utils.path import PathLike

from .base import BaseFormatPlugin, NotInFileError, UnsupportedGridError, VariableInfo
from .grid import REPROJECT_ADVICE, SPACING_TOLERANCE_CELLS, recentred, require_degrees, stored_window

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _Layout:
    """How a file's grid is handed out: north up, and west to east within -180..180."""

    bounds: tuple[float, float, float, float]  # of the whole grid
    resolution: tuple[float, float]
    crs: str
    south_up: bool
    #: The file's column that goes in each place, west to east.
    columns: np.ndarray
    height: int

    @property
    def width(self) -> int:
        return len(self.columns)

    def cut(self, window) -> tuple[tuple[float, float, float, float], np.ndarray, slice]:
        """``(bounds, the file's columns, the file's rows)`` of ``window``, or of the whole grid."""
        if not window:
            return self.bounds, self.columns, slice(0, self.height)
        x_off, row, w, h = stored_window(window, self.width, self.height, south_up=self.south_up)
        y_off = self.height - row - h if self.south_up else row
        (west, _, _, north), (x_res, y_res) = self.bounds, self.resolution
        bounds = (
            west + x_off * x_res,
            north - (y_off + h) * y_res,
            west + (x_off + w) * x_res,
            north - y_off * y_res,
        )
        return bounds, self.columns[x_off : x_off + w], slice(row, row + h)


class GeoTIFFFormatPlugin(BaseFormatPlugin):
    name = "geotiff"
    display_name = "GeoTIFF"
    extensions = [".tif", ".tiff", ".geotiff"]
    time_from_filename = True

    def can_handle(self, file_path: PathLike) -> bool:
        file_path = Path(file_path)
        if file_path.suffix.lower() in self.extensions:
            return True
        try:
            with open(file_path, "rb") as f:
                magic = f.read(4)
                return magic[:2] in (b"II", b"MM")
        except Exception:
            return False

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def list_variables(self, file_path: PathLike) -> list[dict]:
        """
        List all bands in the GeoTIFF file.

        Returns a list of dicts, each containing:
            - name: "band_1", "band_2", etc. (use in open_variable)
            - long_name: band description or "Band N"
            - units: band units
            - dimensions: always ["y", "x"]
            - shape: (height, width)
            - dtype: data type string
            - band_index: 1-based band number
        """
        file_path = Path(file_path)
        results: list[dict] = []

        try:
            with rasterio.open(file_path) as src:
                descriptions = list(getattr(src, "descriptions", []) or [])
                units = list(getattr(src, "units", []) or [])

                for i in range(1, src.count + 1):
                    desc = descriptions[i - 1] if i - 1 < len(descriptions) else None
                    unit = units[i - 1] if i - 1 < len(units) else ""

                    results.append(
                        {
                            "name": f"band_{i}",
                            "long_name": desc or f"Band {i}",
                            "units": unit or "",
                            "dimensions": ["y", "x"],
                            "shape": (src.height, src.width),
                            "dtype": str(src.dtypes[i - 1]),
                            "band_index": i,
                        }
                    )
        except Exception as e:
            self.logger.error(f"Failed to list variables in {file_path}: {e}")

        return results

    def get_timestamps(self, file_path: PathLike, variable_name: str = "", **kwargs) -> list[datetime]:
        """Extract timestamps from the filename. Same for all bands."""
        file_path = Path(file_path)
        dt = self._parse_timestamp_from_filename(file_path.name)
        return [dt] if dt else []

    def holds(self, file_path: PathLike, variable_name: str, **kwargs) -> bool:
        with rasterio.open(file_path) as src:
            return 1 <= self._parse_band_index(variable_name) <= src.count

    @contextmanager
    def open_variable(
        self,
        file_path: PathLike,
        variable_name: str,
        *,
        timestamp: datetime | None = None,
        window: tuple[int, int, int, int] | None = None,
        **kwargs,
    ) -> Generator[VariableInfo, None, None]:
        """
        Open a GeoTIFF band lazily.

        The returned DataArray is dask-backed: no pixel data is read until
        you call .compute() or access .values, and then a block at a time.
        """
        file_path = Path(file_path)
        band = self._parse_band_index(variable_name)

        with rasterio.open(file_path) as src:
            self._require_band(src, band)
            layout = self._layout(src)
            unit, long_name = src.units[band - 1] or "", src.descriptions[band - 1] or ""
            driver, dtype = src.driver, str(src.dtypes[band - 1])

        bounds, columns, rows = layout.cut(window)
        data = xr.DataArray(self._lazy_cells(file_path, band, columns, rows), dims=("y", "x"))

        valid_time = timestamp
        if valid_time is None:
            ts = self.get_timestamps(file_path)
            valid_time = ts[0] if ts else datetime.now(UTC)

        yield VariableInfo(
            data=data,
            bounds=bounds,
            crs=layout.crs,
            width=data.sizes["x"],
            height=data.sizes["y"],
            resolution=layout.resolution,
            timestamp=valid_time,
            variable_name=variable_name,
            units=unit,
            needs_flip=layout.south_up,
            metadata={
                "source_file": str(file_path),
                "long_name": long_name,
                "band_index": band,
                "driver": driver,
                "dtype": dtype,
                "full_width": layout.width,
                "full_height": layout.height,
            },
        )

    def get_metadata_for_variable(
        self,
        file_path: PathLike,
        variable_name: str,
        *,
        timestamp: datetime | None = None,
        **kwargs,
    ) -> dict:
        """Override: use rasterio directly — faster than opening xarray."""
        file_path = Path(file_path)
        band = self._parse_band_index(variable_name)

        with rasterio.open(file_path) as src:
            self._require_band(src, band)
            layout = self._layout(src)
            return {
                "width": layout.width,
                "height": layout.height,
                "bounds": layout.bounds,
                "crs": layout.crs,
            }

    # ------------------------------------------------------------------
    # Internal: band resolution
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_band_index(variable_name: str) -> int:
        """Extract band index from variable name like 'band_3'. Defaults to 1."""
        if variable_name.startswith("band_"):
            try:
                return int(variable_name.split("_", 1)[1])
            except (ValueError, IndexError):
                pass
        return 1

    @staticmethod
    def _require_band(src, band: int) -> None:
        if not 1 <= band <= src.count:
            raise NotInFileError(f"Band {band} not found (file has {src.count} bands)")

    # ------------------------------------------------------------------
    # Internal: spatial helpers
    # ------------------------------------------------------------------

    #: Cells a side of the blocks a band is read in.
    _BLOCK = 2048

    @classmethod
    def _lazy_cells(cls, file_path: Path, band: int, columns: np.ndarray, rows: slice) -> da.Array:
        """The values of ``band`` in ``rows`` and ``columns``, as the file orders its rows. Each block
        opens the file for itself, so that threads may read them side by side."""
        shape = (rows.stop - rows.start, len(columns))

        def read(block_info=None):
            (top, bottom), (left, right) = block_info[None]["array-location"]
            with rasterio.open(file_path) as src:
                return cls._cells(src, band, columns[left:right], slice(rows.start + top, rows.start + bottom))

        return da.map_blocks(
            read,
            chunks=da.core.normalize_chunks((cls._BLOCK, cls._BLOCK), shape),
            dtype=np.float64,
            meta=np.empty((0, 0), dtype=np.float64),
        )

    @classmethod
    def _cells(cls, src, band: int, columns: np.ndarray, rows: slice) -> np.ndarray:
        """The values of ``band``: NaN where the file holds its nodata value, which is of the cells as
        stored, or hides a cell, and the rest by the scale and offset the band declares."""

        def read(method, number):
            return cls._read_columns(method, number, columns, rows)

        stored = read(src.read, band)
        cells = stored.astype(np.float64)
        nodata, scale, offset = src.nodatavals[band - 1], src.scales[band - 1], src.offsets[band - 1]
        if scale != 1.0 or offset != 0.0:
            cells = cells * scale + offset
        if nodata is not None:
            cells[stored == nodata] = np.nan
        if (hidden := hidden_cells(src, band, read)) is not None:
            cells[hidden] = np.nan
        return cells

    @staticmethod
    def _read_columns(method, band: int, columns: np.ndarray, rows: slice) -> np.ndarray:
        """What ``method`` reads of ``band`` in ``rows`` and ``columns``: a read for each run of neighbours among the
        columns, which are two for a window across Greenwich in a grid stored from it."""
        height = rows.stop - rows.start
        runs = np.split(columns, np.flatnonzero(np.diff(columns) != 1) + 1)
        return np.hstack([method(band, window=Window(run[0], rows.start, len(run), height)) for run in runs])

    @classmethod
    def _layout(cls, src) -> _Layout:
        """How ``src``'s grid is handed out: as it is placed, but one in degrees reaching past 180 recentred."""
        bounds, resolution, crs, south_up = cls._spatial_from_rasterio(src)
        columns = np.arange(src.width)
        if is_geographic(crs):
            (west, south, _, _), (x_res, y_res) = bounds, resolution
            lons = west + (columns + 0.5) * x_res
            lats = south + (np.arange(src.height) + 0.5) * y_res
            require_degrees(lats, lons, "y", "x", "as gdal_edit.py -a_srs does")
            columns, placed = recentred(lons, "x")
            if placed[0] != lons[0]:
                west = float(placed[0] - x_res / 2)
                bounds = (west, south, west + len(columns) * x_res, bounds[3])
        return _Layout(bounds, resolution, crs, south_up, columns, src.height)

    @staticmethod
    def _spatial_from_rasterio(src) -> tuple[tuple[float, float, float, float], tuple[float, float], str, bool]:
        """
        Extract bounds, resolution, CRS, and flip flag from a rasterio source:
        its grid as the file places it.

        Returns: (bounds, resolution, crs, needs_flip), the bounds as (west,
        south, east, north) for a file stored south up too, whose own top and
        bottom rasterio gives the other way round.
        """
        transform = src.transform
        # A skew that carries the grid's far corner off its axes; less than the tolerance is rounding in the header.
        skewed = abs(transform.b * src.height) > SPACING_TOLERANCE_CELLS * abs(transform.a) or abs(
            transform.d * src.width
        ) > SPACING_TOLERANCE_CELLS * abs(transform.e)
        if skewed or transform.a < 0:
            raise UnsupportedGridError(
                f"The raster is rotated or stored east to west (its geotransform is {tuple(transform)[:6]}), "
                f"so its cells cannot be placed. {REPROJECT_ADVICE}"
            )
        needs_flip = transform.e > 0

        left, bottom, right, top = src.bounds
        bounds = (float(left), float(min(bottom, top)), float(right), float(max(bottom, top)))

        resolution = (float(abs(transform.a)), float(abs(transform.e)))
        crs = crs_name(src.crs)

        return bounds, resolution, crs, needs_flip

    # ------------------------------------------------------------------
    # Internal: time handling
    # ------------------------------------------------------------------

    # Whole numbers only: a time cut out of a longer number would drop its hour, or be no time.
    _TIMESTAMP_PATTERNS = [
        (r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})", "%Y-%m-%dT%H:%M:%S"),
        (r"(\d{4}-\d{2}-\d{2})", "%Y-%m-%d"),
        (r"(?<!\d)(\d{8})[_T](\d{6})(?!\d)", "%Y%m%d%H%M%S"),
        (r"(?<!\d)(\d{8})[_T](\d{4})(?!\d)", "%Y%m%d%H%M"),
        (r"(?<!\d)(\d{14})(?!\d)", "%Y%m%d%H%M%S"),
        (r"(?<!\d)(\d{12})(?!\d)", "%Y%m%d%H%M"),
        (r"(?<!\d)(\d{10})(?!\d)", "%Y%m%d%H"),
        (r"(?<!\d)(\d{8})(?!\d)", "%Y%m%d"),
    ]

    @classmethod
    def _parse_timestamp_from_filename(cls, filename: str) -> datetime | None:
        """The valid time a name states, by the usual ways of writing one. The GR-- prefix is the
        run's time, never the valid time; a VT-- prefix is the valid time."""
        stated, name = split_valid_time(parse_filename(filename)["original_name"])
        if stated is not None:
            return stated.replace(tzinfo=None)
        for pattern, fmt in cls._TIMESTAMP_PATTERNS:
            match = re.search(pattern, name)
            if not match:
                continue
            try:
                return datetime.strptime("".join(match.groups()), fmt)
            except ValueError:
                continue
        return None
