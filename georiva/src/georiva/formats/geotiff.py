"""
GeoTIFF Format Plugin (Lazy-first)

Two jobs:
1. List variables (bands) in a GeoTIFF file.
2. Open a band lazily for streaming stats or materialized extraction.

Design:
- Variables are exposed as "band_1", "band_2", ..., "band_N".
- Band index is derived from the variable name.
- open_variable() uses rioxarray for dask-backed lazy access.
- extract_variable() overrides the base to use rasterio windowed reading
  (more efficient for GeoTIFF than materializing a dask graph).
- Timestamps are parsed from the filename.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import rasterio
import xarray as xr
from rasterio.windows import Window

from georiva.core.storage.filename import parse_filename, split_valid_time
from georiva.utils.path import PathLike

from .base import BaseFormatPlugin, ExtractedVariable, UnsupportedGridError, VariableInfo
from .grid import REPROJECT_ADVICE, SPACING_TOLERANCE_CELLS, stored_window

logger = logging.getLogger(__name__)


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

    def get_timestamps(self, file_path: PathLike, variable_name: str = "") -> list[datetime]:
        """Extract timestamps from the filename. Same for all bands."""
        file_path = Path(file_path)
        dt = self._parse_timestamp_from_filename(file_path.name)
        return [dt] if dt else []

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
        Open a GeoTIFF band lazily via rioxarray.

        The returned DataArray is dask-backed — no pixel data is read until
        you call .compute() or access .values.
        """
        file_path = Path(file_path)
        band = self._parse_band_index(variable_name)

        # Open lazily with rioxarray
        ds = xr.open_dataset(file_path, engine="rasterio", chunks={})
        try:
            # rioxarray puts bands in a "band" dimension
            var_names = list(ds.data_vars)
            if not var_names:
                raise ValueError(f"No data variables found in {file_path}")

            var = ds[var_names[0]]

            # Select band
            if "band" in var.dims:
                if band < 1 or band > var.sizes["band"]:
                    raise ValueError(f"Band {band} not found (file has {var.sizes['band']} bands)")
                var = var.sel(band=band)

            # Spatial info from rasterio (more reliable than xarray coords for GeoTIFF)
            with rasterio.open(file_path) as src:
                bounds, resolution, crs, needs_flip = self._spatial_from_rasterio(src, window)
                full_width = src.width
                full_height = src.height
                unit = ""
                long_name = ""
                src_units = list(getattr(src, "units", []) or [])
                src_descs = list(getattr(src, "descriptions", []) or [])
                if band - 1 < len(src_units):
                    unit = src_units[band - 1] or ""
                if band - 1 < len(src_descs):
                    long_name = src_descs[band - 1] or ""

            # Window slicing (lazy)
            y_dim, x_dim = self._spatial_dims(var)
            if window and y_dim and x_dim:
                x_off, y_off, w, h = stored_window(window, full_width, full_height, south_up=needs_flip)
                var = var.isel({x_dim: slice(x_off, x_off + w), y_dim: slice(y_off, y_off + h)})

            valid_time = timestamp
            if valid_time is None:
                ts = self.get_timestamps(file_path)
                valid_time = ts[0] if ts else datetime.now(UTC)

            yield VariableInfo(
                data=var,
                bounds=bounds,
                crs=crs,
                width=var.sizes.get(x_dim, var.shape[-1]),
                height=var.sizes.get(y_dim, var.shape[-2]),
                resolution=resolution,
                timestamp=valid_time,
                variable_name=variable_name,
                units=unit,
                needs_flip=needs_flip,
                metadata={
                    "source_file": str(file_path),
                    "long_name": long_name,
                    "band_index": band,
                    "full_width": full_width,
                    "full_height": full_height,
                },
            )
        finally:
            ds.close()

    def extract_variable(
        self,
        file_path: PathLike,
        variable_name: str,
        timestamp: datetime | None = None,
        window: tuple[int, int, int, int] | None = None,
        **kwargs,
    ) -> ExtractedVariable:
        """
        Override: use rasterio windowed reading for efficient materialization.

        Rasterio's windowed read is more efficient than dask for single-band
        GeoTIFF extraction since it reads exactly the bytes needed.
        """
        file_path = Path(file_path)
        band = self._parse_band_index(variable_name)

        with rasterio.open(file_path) as src:
            if band < 1 or band > src.count:
                raise ValueError(f"Band {band} not found (file has {src.count} bands)")

            bounds, resolution, crs, needs_flip = self._spatial_from_rasterio(src, window)

            rio_window = None
            if window:
                x_off, y_off, w, h = stored_window(window, src.width, src.height, south_up=needs_flip)
                rio_window = Window(col_off=x_off, row_off=y_off, width=w, height=h)

            data = src.read(band, window=rio_window)

            # Replace nodata with NaN
            if src.nodata is not None:
                data = data.astype(float, copy=False)
                data = np.where(data == src.nodata, np.nan, data)

            if needs_flip:
                data = np.flipud(data)

            valid_time = timestamp
            if valid_time is None:
                ts = self.get_timestamps(file_path)
                valid_time = ts[0] if ts else datetime.now(UTC)

            descriptions = list(getattr(src, "descriptions", []) or [])
            units = list(getattr(src, "units", []) or [])

            return ExtractedVariable(
                data=data,
                bounds=bounds,
                crs=crs,
                width=int(data.shape[1]),
                height=int(data.shape[0]),
                resolution=resolution,
                timestamp=valid_time,
                variable_name=variable_name,
                units=units[band - 1] if band - 1 < len(units) else "",
                metadata={
                    "source_file": str(file_path),
                    "long_name": descriptions[band - 1] if band - 1 < len(descriptions) else "",
                    "band_index": band,
                    "driver": src.driver,
                    "dtype": str(src.dtypes[band - 1]),
                    "full_width": int(src.width),
                    "full_height": int(src.height),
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
            if band < 1 or band > src.count:
                raise ValueError(f"Band {band} not found (file has {src.count} bands)")

            bounds, _, crs, _ = self._spatial_from_rasterio(src, None)
            return {
                "width": int(src.width),
                "height": int(src.height),
                "bounds": bounds,
                "crs": crs,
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

    # ------------------------------------------------------------------
    # Internal: spatial helpers
    # ------------------------------------------------------------------

    _Y_NAMES = {"latitude", "lat", "y"}
    _X_NAMES = {"longitude", "lon", "x"}

    def _spatial_dims(self, var) -> tuple[str | None, str | None]:
        y_dim = x_dim = None
        for d in var.dims:
            dl = d.lower()
            if dl in self._Y_NAMES:
                y_dim = d
            elif dl in self._X_NAMES:
                x_dim = d
        return y_dim, x_dim

    @staticmethod
    def _spatial_from_rasterio(
        src, window: tuple[int, int, int, int] | None
    ) -> tuple[tuple[float, float, float, float], tuple[float, float], str, bool]:
        """
        Extract bounds, resolution, CRS, and flip flag from a rasterio source.

        ``window`` counts rows from the north, whichever way the file stores them.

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

        if window:
            x_off, y_off, w, h = stored_window(window, src.width, src.height, south_up=needs_flip)
            left, bottom, right, top = src.window_bounds(Window(col_off=x_off, row_off=y_off, width=w, height=h))
        else:
            left, bottom, right, top = src.bounds
        bounds = (float(left), float(min(bottom, top)), float(right), float(max(bottom, top)))

        resolution = (float(abs(transform.a)), float(abs(transform.e)))
        crs = str(src.crs) if src.crs else "EPSG:4326"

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
