"""
NetCDF Format Plugin (Lazy-first)

Two jobs:
1. List variables (with timestamps) in a NetCDF file.
2. Open a variable lazily for streaming stats or materialized extraction.

Design:
- NetCDF variables are uniquely identified by name — no key indirection needed.
- open_variable() is the primary interface: context manager, lazy DataArray.
- extract_variable() and get_metadata_for_variable() are inherited from BaseFormatPlugin.
- Places regular grids only: 1D coordinate axes with even spacing. A curvilinear
  grid (2D lat/lon, e.g. WRF on Lambert) or an unevenly spaced axis (e.g. WRF on
  Mercator) cannot be described by bounds plus one resolution, so it is refused
  with UnsupportedGridError rather than stretched into a box and misplaced.
- CRS detection and fill-value handling.
"""

from __future__ import annotations

import logging
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr
from django.utils.translation import gettext as _
from rasterio.crs import CRS
from rasterio.errors import CRSError

from georiva.core.time_statistic import from_cell_methods
from georiva.utils.path import PathLike

from .base import BaseFormatPlugin, ExtractedVariable, UnsupportedGridError, VariableInfo
from .grid import REPROJECT_ADVICE, recentre_longitudes, require_even_spacing, stored_window, west_to_east
from .reference_time import SourceKind, one_run_time, parse_stamp

logger = logging.getLogger(__name__)


class NetCDFFormatPlugin(BaseFormatPlugin):
    name = "netcdf"
    display_name = "NetCDF"
    extensions = [".nc", ".nc4", ".netcdf"]

    def can_handle(self, file_path: PathLike) -> bool:
        file_path = Path(file_path)
        if file_path.suffix.lower() in self.extensions:
            return True
        try:
            with open(file_path, "rb") as f:
                magic = f.read(4)
                return magic[:3] == b"CDF" or magic == b"\x89HDF"
        except Exception:
            return False

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def list_variables(self, file_path: PathLike) -> list[dict]:
        """
        List all data variables in the NetCDF file.

        Returns a list of dicts, each containing:
            - name: variable name (use in open_variable / get_timestamps)
            - long_name: human-readable name
            - units: variable units
            - standard_name: CF standard name
            - dimensions: list of dimension names
            - shape: tuple of dimension sizes
        """
        file_path = Path(file_path)
        results: list[dict] = []

        try:
            with self._open(file_path) as ds:
                for var_name, var in ds.data_vars.items():
                    declared = from_cell_methods(var.attrs.get("cell_methods"))
                    results.append(
                        {
                            "name": var_name,
                            "long_name": var.attrs.get("long_name", var_name),
                            "units": var.attrs.get("units", ""),
                            "standard_name": var.attrs.get("standard_name", ""),
                            "dimensions": list(var.dims),
                            "shape": tuple(var.shape),
                            # What its cell_methods declare of its time statistic (ADR 0051).
                            **(declared.fields() if declared else {}),
                        }
                    )
        except Exception as e:
            self.logger.error(f"Failed to list variables in {file_path}: {e}")

        return results

    def get_timestamps(self, file_path: PathLike, variable_name: str) -> list[datetime]:
        """Get timestamps for a specific variable."""
        file_path = Path(file_path)

        try:
            with self._open(file_path) as ds:
                if variable_name not in ds.data_vars:
                    return []
                var = ds[variable_name]
                time_dim = self._time_dim(var)
                if not time_dim:
                    return []
                return self._collect_timestamps(var.coords[time_dim])
        except Exception as e:
            self.logger.error(f"Failed to get timestamps from {file_path}: {e}")
            return []

    #: Names of an axis that says a field is a forecast: its model run, or how far ahead of it.
    _FORECAST_NAMES = (
        "forecast_reference_time",
        "reference_time",
        "init_time",
        "run_time",
        "forecast_period",
        "lead_time",
        "leadtime",
        "step",
    )

    def forecast_evidence(self, file_path: PathLike) -> str:
        """A run or lead-time axis — a dimension or a coordinate — is a forecast."""
        try:
            with self._open(Path(file_path)) as ds:
                names = {str(name).lower(): str(name) for name in (*ds.dims, *ds.coords) if self._ahead(ds, name)}
        except Exception as e:
            self.logger.error(f"Failed to read {file_path}: {e}")
            return ""
        found = next((names[name] for name in self._FORECAST_NAMES if name in names), None)
        if found is None:
            return ""
        return _("It has a “%(axis)s” axis, which forecasts carry.") % {"axis": found}

    # ------------------------------------------------------------------
    # Reference time (the model run)
    # ------------------------------------------------------------------

    reference_time_hints = (SourceKind.ATTRIBUTE, SourceKind.VARIABLE)
    reference_time_auto_checks = (
        "a variable whose standard_name is forecast_reference_time, a variable named forecast_reference_time, "
        "the global attribute forecast_reference_time, and the WRF attributes SIMULATION_START_DATE and START_DATE"
    )

    #: Global attributes WRF writes its run's start into, in order.
    _WRF_START_ATTRIBUTES = ("SIMULATION_START_DATE", "START_DATE")

    def get_reference_time(self, file_path: PathLike, hint=None) -> datetime | None:
        """The run time the file states. ``auto`` never reads ``time:units``:
        its "hours since …" is usually an epoch, not the run."""
        kind = self._reference_time_kind(hint)
        if kind is None:
            return None
        with self._open(Path(file_path)) as ds:
            if kind == SourceKind.ATTRIBUTE:
                return self._run_time_attribute(ds, hint.name)
            if kind == SourceKind.VARIABLE:
                return self._run_time_variable(ds, hint.name)
            return self._run_time_auto(ds)

    def _run_time_auto(self, ds: xr.Dataset) -> datetime | None:
        by_standard_name = [
            name for name in ds.variables if ds[name].attrs.get("standard_name") == "forecast_reference_time"
        ]
        found = one_run_time(
            (ds[name].values for name in by_standard_name), "The file's forecast_reference_time variables"
        )
        if found is not None:
            return found
        if "forecast_reference_time" in ds.variables:
            found = self._run_time_variable(ds, "forecast_reference_time")
            if found is not None:
                return found
        for name in ("forecast_reference_time", *self._WRF_START_ATTRIBUTES):
            found = self._run_time_attribute(ds, name)
            if found is not None:
                return found
        return None

    @staticmethod
    def _run_time_variable(ds: xr.Dataset, name: str) -> datetime | None:
        if name not in ds.variables:
            return None
        return one_run_time([ds[name].values], f"The variable “{name}”")

    @staticmethod
    def _run_time_attribute(ds: xr.Dataset, name: str) -> datetime | None:
        return parse_stamp(ds.attrs.get(name))

    @staticmethod
    def _ahead(ds: xr.Dataset, name) -> bool:
        """False for a lead time of zero alone — an analysis written out with its
        `step` kept — and true for any other axis, which is judged by its name."""
        if name not in ds.coords:
            return True
        values = np.atleast_1d(ds.coords[name].values)
        if values.dtype.kind != "m":
            return True
        return bool((values[~np.isnat(values)] > np.timedelta64(0)).any())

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
        """Open a NetCDF variable lazily."""
        file_path = Path(file_path)

        ds = self._open(file_path)
        try:
            if variable_name not in ds.data_vars:
                raise ValueError(f"Variable '{variable_name}' not found in {file_path}")

            var = ds[variable_name]

            # Time selection (lazy)
            time_dim = self._time_dim(var)
            if timestamp is not None and time_dim:
                sel_ts = timestamp
                # If the file's time axis is tz-naive but our timestamp is tz-aware,
                # strip tzinfo before selection — pandas refuses to compare the two.
                coord_tz = getattr(var.coords[time_dim].dtype, "tz", None)
                if coord_tz is None and getattr(timestamp, "tzinfo", None) is not None:
                    sel_ts = timestamp.replace(tzinfo=None)
                var = var.sel({time_dim: sel_ts}, method="nearest")
            elif time_dim and var[time_dim].size > 0:
                var = var.isel({time_dim: 0})

            valid_time = self._resolve_valid_time(var, ds, timestamp)

            # Refuse a grid that cannot be placed, and lay 0..360 longitudes out
            # west to east — on the whole grid, before any window is cut from it.
            lat_name, lon_name = self._find_lat_lon_coords(var)
            crs = self._detect_crs(ds)
            var = self._regular_grid(var, lat_name, lon_name, crs)

            # Rows, then columns: the dimensions the coordinates found above run
            # along, whatever the file calls them and in whatever order it has them.
            (y_dim,), (x_dim,) = var.coords[lat_name].dims, var.coords[lon_name].dims
            var = var.transpose(..., y_dim, x_dim)

            lats = var.coords[lat_name].values
            needs_flip = bool(lats[0] < lats[-1])

            full_height = var.sizes[y_dim]
            full_width = var.sizes[x_dim]

            # Window slicing (lazy — just adjusts dask graph)
            if window:
                x_off, y_off, w, h = stored_window(window, full_width, full_height, south_up=needs_flip)
                var = var.isel({x_dim: slice(x_off, x_off + w), y_dim: slice(y_off, y_off + h)})

            bounds, resolution = self._spatial_info(var, lat_name, lon_name)

            yield VariableInfo(
                data=var,
                bounds=bounds,
                crs=crs,
                width=var.sizes[x_dim],
                height=var.sizes[y_dim],
                resolution=resolution,
                timestamp=valid_time,
                variable_name=variable_name,
                units=var.attrs.get("units", ""),
                needs_flip=needs_flip,
                metadata={
                    "source_file": str(file_path),
                    "long_name": var.attrs.get("long_name", ""),
                    "standard_name": var.attrs.get("standard_name", ""),
                    "declared": from_cell_methods(var.attrs.get("cell_methods")),
                    "full_width": int(full_width),
                    "full_height": int(full_height),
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
        """Override to apply fill-value replacement after materialization."""
        with self.open_variable(
            file_path,
            variable_name,
            timestamp=timestamp,
            window=window,
            **kwargs,
        ) as var_info:
            data = var_info.compute()

            # NetCDF-specific: replace fill values with NaN
            data = self._apply_fill_value(data, var_info.data)

            height = int(data.shape[0]) if data.ndim > 1 else 1
            width = int(data.shape[1]) if data.ndim > 1 else int(data.shape[0])

            return ExtractedVariable(
                data=data,
                bounds=var_info.bounds,
                crs=var_info.crs,
                width=width,
                height=height,
                resolution=var_info.resolution,
                timestamp=var_info.timestamp,
                variable_name=var_info.variable_name,
                units=var_info.units,
                metadata=var_info.metadata,
            )

    # ------------------------------------------------------------------
    # Internal: opening files
    # ------------------------------------------------------------------

    def _open(self, file_path: Path) -> xr.Dataset:
        """Open a NetCDF file with lazy loading."""
        return xr.open_dataset(file_path, chunks={}, engine="netcdf4")

    # ------------------------------------------------------------------
    # Internal: time handling
    # ------------------------------------------------------------------

    _TIME_NAMES = {"time", "valid_time", "t", "datetime", "xtime"}

    def _time_dim(self, var) -> str | None:
        for d in var.dims:
            if d.lower() in self._TIME_NAMES:
                return d
        return None

    def _collect_timestamps(self, time_coord) -> list[datetime]:
        timestamps: list[datetime] = []
        values = np.atleast_1d(time_coord.values)
        for t in values:
            if isinstance(t, np.datetime64):
                timestamps.append(pd.Timestamp(t).to_pydatetime())
        return sorted(timestamps)

    def _resolve_valid_time(self, var, ds: xr.Dataset, requested_time: datetime | None) -> datetime:
        if requested_time is not None:
            return requested_time

        for coord_name in ("valid_time", "time", "t"):
            if coord_name in var.coords:
                t = var.coords[coord_name].values
                if isinstance(t, np.datetime64):
                    return pd.Timestamp(t).to_pydatetime()

        for attr in ("time_coverage_start", "date_created"):
            if attr in ds.attrs:
                try:
                    return pd.Timestamp(ds.attrs[attr]).to_pydatetime()
                except Exception:
                    pass

        return datetime.now(UTC)

    # ------------------------------------------------------------------
    # Internal: spatial helpers
    # ------------------------------------------------------------------

    _Y_NAMES = {"latitude", "lat", "y"}
    _X_NAMES = {"longitude", "lon", "x"}

    def _spatial_info(self, var, lat_name: str, lon_name: str) -> tuple[tuple[float, ...], tuple[float, float]]:
        """Returns (bounds, resolution) of a grid _regular_grid has accepted."""
        lats = np.asarray(var.coords[lat_name].values, dtype=np.float64)
        lons = np.asarray(var.coords[lon_name].values, dtype=np.float64)

        lat_res = self._compute_resolution(lats)
        lon_res = self._compute_resolution(lons)

        bounds = (
            float(lons.min() - lon_res / 2),
            float(lats.min() - lat_res / 2),
            float(lons.max() + lon_res / 2),
            float(lats.max() + lat_res / 2),
        )
        return bounds, (lon_res, lat_res)

    _LAT_UNITS = {"degrees_north", "degree_north", "degrees_n", "degree_n", "degreesn", "degreen"}
    _LON_UNITS = {"degrees_east", "degree_east", "degrees_e", "degree_e", "degreese", "degreee"}

    def _find_lat_lon_coords(self, var) -> tuple[str, str]:
        """Name the coordinates that place *var*'s rows and columns.

        A 1D dimension coordinate wins over an auxiliary one, so a projected
        file's x/y axes are used even when it also carries 2D lat/lon. Failing
        a known name, CF attributes identify the coordinate (raw WRF's XLAT and
        XLONG carry only units). A grid with neither cannot be placed.
        """
        lat_name = self._find_axis_coord(var, self._Y_NAMES, "latitude", self._LAT_UNITS)
        lon_name = self._find_axis_coord(var, self._X_NAMES, "longitude", self._LON_UNITS)
        if lat_name is None or lon_name is None:
            raise UnsupportedGridError(
                f"The grid has no latitude/longitude coordinates the NetCDF handler recognises "
                f"(found coordinates: {', '.join(map(str, var.coords)) or 'none'}), so its cells "
                f"cannot be placed. {REPROJECT_ADVICE}"
            )
        return lat_name, lon_name

    @staticmethod
    def _find_axis_coord(var, names: set[str], standard_name: str, units: set[str]) -> str | None:
        coords = [(name, var.coords[name]) for name in var.coords]
        by_name = [name for name, c in coords if str(name).lower() in names]
        for name in by_name:
            if name in var.dims:
                return name
        if by_name:
            return by_name[0]
        for name, c in coords:
            if c.attrs.get("standard_name") == standard_name:
                return name
            if str(c.attrs.get("units", "")).lower() in units:
                return name
        return None

    def _regular_grid(self, var, lat_name: str, lon_name: str, crs: str):
        """Return *var* on a placeable grid, or refuse it with UnsupportedGridError."""
        lats = np.asarray(var.coords[lat_name].values)
        lons = np.asarray(var.coords[lon_name].values)
        # Before the 0..360 recentring, which reorders a global axis.
        self._require_regular_grid(lats, lat_name, lons, lon_name)
        if var.coords[lat_name].dims == var.coords[lon_name].dims:
            raise UnsupportedGridError(
                f"'{lat_name}' and '{lon_name}' both run along '{var.coords[lat_name].dims[0]}': the file "
                f"holds a list of points, not a grid. {REPROJECT_ADVICE}"
            )
        if not self._is_geographic(crs):
            return west_to_east(var, lon_name)
        if np.abs(lats).max() > 90 or lons.min() < -180 or lons.max() > 360:
            raise UnsupportedGridError(
                f"The grid's '{lat_name}'/'{lon_name}' axes are not in degrees (they span "
                f"{lats.min():g}..{lats.max():g} and {lons.min():g}..{lons.max():g}) and the file "
                "declares no projected CRS, so its cells cannot be placed. Declare the CRS "
                "(a 'crs' attribute or a 'spatial_ref' variable) or reproject the file onto a "
                "regular latitude-longitude grid before ingesting it."
            )
        return recentre_longitudes(var, lon_name)

    @staticmethod
    def _is_geographic(crs: str) -> bool:
        try:
            return CRS.from_user_input(crs).is_geographic
        except CRSError:
            return crs == "EPSG:4326"

    @staticmethod
    def _require_regular_grid(lats: np.ndarray, lat_name: str, lons: np.ndarray, lon_name: str) -> None:
        if lats.ndim != 1 or lons.ndim != 1:
            raise UnsupportedGridError(
                f"The grid is curvilinear: '{lat_name}' and '{lon_name}' are {lats.ndim}D/{lons.ndim}D "
                f"coordinates, not 1D axes. {REPROJECT_ADVICE}"
            )
        require_even_spacing(lats, lat_name)
        require_even_spacing(lons, lon_name)

    @staticmethod
    def _compute_resolution(coords: np.ndarray) -> float:
        """Spacing of a 1D axis already checked by require_even_spacing."""
        if coords.size > 1:
            return float(np.median(np.abs(np.diff(coords))))
        return 1.0

    @staticmethod
    def _detect_crs(ds: xr.Dataset) -> str:
        if "crs" in ds.attrs:
            return ds.attrs["crs"]
        if "spatial_ref" in ds.data_vars:
            return ds["spatial_ref"].attrs.get("crs_wkt", "EPSG:4326")
        return "EPSG:4326"

    # ------------------------------------------------------------------
    # Internal: data helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _apply_fill_value(data: np.ndarray, var) -> np.ndarray:
        """Replace fill values with NaN."""
        fill_value = None
        if hasattr(var, "encoding") and "_FillValue" in var.encoding:
            fill_value = var.encoding["_FillValue"]
        if fill_value is None:
            fill_value = var.attrs.get("_FillValue")
        if fill_value is not None:
            data = np.where(data == fill_value, np.nan, data)
        return data
