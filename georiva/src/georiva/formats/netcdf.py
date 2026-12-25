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
- A variable's valid times come from the coordinate that holds them, of whatever shape
  (``_valid_times``): one time, an axis, or runs by steps. A read takes the one grid at
  exactly the time asked for; a level is chosen by its value, in the name
  (``t (level=850)``) or a VariableKey; any other dimension longer than one is refused.
- xarray masks and scales the values as they are read. ``_open`` and ``_missing_as_nan`` see to the
  missing values it leaves in place; nothing else compares a value read with a fill value, which
  is of the values as packed (#1074).
"""

from __future__ import annotations

import logging
from collections.abc import Generator
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr
from django.utils.translation import gettext as _
from rasterio.errors import CRSError

from georiva.core.time_statistic import from_cell_methods
from georiva.geoprocessing.placement import crs_name, is_lon_lat, is_projected
from georiva.utils.path import PathLike

from .base import (
    AmbiguousVariableError,
    BaseFormatPlugin,
    NotInFileError,
    UnsupportedGridError,
    VariableInfo,
    naive_utc,
    require_one_grid,
    several_grids,
    stamp,
)
from .field_name import FieldName
from .grid import (
    REPROJECT_ADVICE,
    bounds_of,
    cell_sizes,
    recentre_longitudes,
    require_degrees,
    require_even_spacing,
    stored_window,
    west_to_east,
)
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
            - name: variable name (use in open_variable / get_timestamps); one entry per level of a
              variable of several, each named with its own (``t (level=850)``)
            - long_name: human-readable name
            - units: variable units
            - standard_name: CF standard name
            - dimensions: list of dimension names
            - shape: tuple of dimension sizes
            - problem: why it cannot be read, where it cannot ("" otherwise)
        """
        file_path = Path(file_path)
        results: list[dict] = []

        try:
            with self._open(file_path) as ds:
                for var_name, var in ds.data_vars.items():
                    declared = from_cell_methods(var.attrs.get("cell_methods"))
                    left = self._undecided_dims(ds, var)
                    levels = self._levels(var, left)
                    problem = several_grids(var, var_name, left) if left and not levels else ""
                    for name in levels or [var_name]:
                        results.append(
                            {
                                "name": name,
                                "long_name": var.attrs.get("long_name", var_name),
                                "units": var.attrs.get("units", ""),
                                "standard_name": var.attrs.get("standard_name", ""),
                                "dimensions": list(var.dims),
                                "shape": tuple(var.shape),
                                "problem": problem,
                                # What its cell_methods declare of its time statistic (ADR 0051).
                                **(declared.fields() if declared else {}),
                            }
                        )
        except Exception as e:
            self.logger.error(f"Failed to list variables in {file_path}: {e}")

        return results

    def get_timestamps(self, file_path: PathLike, variable_name: str, *, key=None, **kwargs) -> list[datetime]:
        """The valid times of one variable, in UTC without a tzinfo; none when the file does not hold it.

        Raises ValueError, saying why, for a variable whose times cannot be told."""
        with self._open(Path(file_path)) as ds:
            try:
                var = self._variable(ds, variable_name, key)
            except NotInFileError:
                return []
            times = self._valid_times(ds, var)
            if times is None:
                raise ValueError(
                    f"No timestamps found for '{variable_name}': it has no time coordinate that can be read "
                    f"(its coordinates: {', '.join(map(str, var.coords)) or 'none'})."
                )
            return sorted(set(times.values.ravel().tolist()))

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
        key=None,
        **kwargs,
    ) -> Generator[VariableInfo, None, None]:
        """Open the grid of a NetCDF variable at ``timestamp`` lazily (its first when None).

        ``key`` is a VariableKey, whose level is taken where the variable has several."""
        file_path = Path(file_path)

        ds = self._open(file_path)
        try:
            var = self._at_time(ds, self._variable(ds, variable_name, key), variable_name, timestamp)
            valid_time = self._resolve_valid_time(ds, var, timestamp)

            # Refuse a grid that cannot be placed, and lay 0..360 longitudes out
            # west to east — on the whole grid, before any window is cut from it.
            lat_name, lon_name = self._find_lat_lon_coords(var)
            crs = self._detect_crs(ds)
            self._require_unturned(ds, var)
            var = self._regular_grid(var, lat_name, lon_name, crs)

            # Rows, then columns: the dimensions the coordinates found above run
            # along, whatever the file calls them and in whatever order it has them.
            (y_dim,), (x_dim,) = var.coords[lat_name].dims, var.coords[lon_name].dims
            var = var.transpose(..., y_dim, x_dim)
            # The time and the level are chosen by now: what else is longer than one is not ours to choose.
            require_one_grid(var, variable_name)
            var = self._missing_as_nan(var)

            lats = var.coords[lat_name].values
            needs_flip = bool(lats[0] < lats[-1])

            full_height = var.sizes[y_dim]
            full_width = var.sizes[x_dim]
            # Of the whole grid: a window may hold one row, or one column.
            resolution = cell_sizes(lats, var.coords[lon_name].values)

            # Window slicing (lazy — just adjusts dask graph)
            if window:
                x_off, y_off, w, h = stored_window(window, full_width, full_height, south_up=needs_flip)
                var = var.isel({x_dim: slice(x_off, x_off + w), y_dim: slice(y_off, y_off + h)})

            bounds = bounds_of(var.coords[lat_name].values, var.coords[lon_name].values, resolution)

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

    # ------------------------------------------------------------------
    # Internal: opening files
    # ------------------------------------------------------------------

    def _open(self, file_path: Path) -> xr.Dataset:
        """Open a NetCDF file with lazy loading."""
        ds = xr.open_dataset(file_path, chunks={}, engine="netcdf4")
        if not any(self._missing_said_in_text(var, var.encoding) for var in ds.variables.values()):
            return ds
        # xarray compares text with no number, and leaves the missing cells as values: said as numbers, they are masked.
        ds.close()
        ds = xr.open_dataset(file_path, chunks={}, engine="netcdf4", decode_cf=False)
        for var in ds.variables.values():
            for attribute in self._missing_said_in_text(var, var.attrs):
                text = var.attrs.pop(attribute)
                try:
                    var.attrs[attribute] = var.dtype.type(float(text))
                except (ValueError, OverflowError):
                    self.logger.warning("%s: '%s' is no number, so no value is taken as missing", attribute, text)
        return xr.decode_cf(ds)

    @staticmethod
    def _missing_said_in_text(var, said: dict) -> list[str]:
        """The attributes of a variable of numbers that say its missing value in text."""
        if var.dtype.kind not in "iuf":
            return []
        return [name for name in ("_FillValue", "missing_value") if isinstance(said.get(name), str)]

    @staticmethod
    def _missing_as_nan(var: xr.DataArray) -> xr.DataArray:
        """*var* with NaN where xarray marked a missing cell as one of a duration. It does so for whole numbers
        in a unit of time (hours of sunshine, days without rain), then hands them out as numbers."""
        if var.dtype != np.int64 or not {"_FillValue", "missing_value"} & set(var.encoding):
            return var
        return var.where(var != np.iinfo(np.int64).min)

    # ------------------------------------------------------------------
    # Internal: time handling
    # ------------------------------------------------------------------

    #: Names of a coordinate of valid times, the surest first. Any case.
    _TIME_NAMES = ("valid_time", "time", "xtime", "datetime", "t")
    #: Names of a coordinate of how far ahead of its run a field is.
    _LEAD_NAMES = ("step", "forecast_period", "lead_time", "leadtime")
    _RUN_NAMES = ("forecast_reference_time", "reference_time", "init_time", "run_time")
    _LEAD_UNITS = {"seconds": 1, "second": 1, "s": 1, "minutes": 60, "minute": 60, "min": 60} | {
        "hours": 3600,
        "hour": 3600,
        "h": 3600,
        "hr": 3600,
        "days": 86400,
        "day": 86400,
        "d": 86400,
    }

    def _valid_times(self, ds: xr.Dataset, var: xr.DataArray) -> xr.DataArray | None:
        """*var*'s valid times as datetimes in UTC without a tzinfo, along whichever of its dimensions
        they change: none for a single time, two for runs by steps. None when it has no time."""
        named = {str(name).lower(): ds[name] for name in ds.variables if set(ds[name].dims) <= set(var.dims)}
        # A variable's own coordinates before what merely lies in the file beside it.
        named |= {str(name).lower(): var.coords[name] for name in var.coords}
        times = {name: c for name, c in named.items() if self._holds_times(c)}

        def is_run(name, coord):
            return name in self._RUN_NAMES or (
                coord.attrs.get("standard_name") == "forecast_reference_time" and name not in self._TIME_NAMES
            )

        valid = [times[name] for name in self._TIME_NAMES if name in times]
        valid += [c for n, c in times.items() if c.attrs.get("standard_name") == "time" and n not in self._TIME_NAMES]
        # One that says a time for every step, over one that says the run's alone.
        valid.sort(key=lambda c: -sum(1 for dim in c.dims if var.sizes[dim] > 1))
        runs = [c for name, c in times.items() if is_run(name, c)]

        lead = next((named[name] for name in self._LEAD_NAMES if name in named), None)
        if valid and (lead is None or not lead.dims or set(lead.dims) & set(valid[0].dims)):
            return self._as_datetimes(valid[0])
        if valid and valid[0] is times.get("valid_time"):
            return self._as_datetimes(valid[0])
        # A lead time along a dimension of its own: what is called its time is its run's.
        if lead is not None and (valid or runs):
            return self._ahead_of(self._as_datetimes((valid or runs)[0]), lead)
        return None

    @staticmethod
    def _holds_times(coord: xr.DataArray) -> bool:
        if coord.dtype.kind == "M":
            return True
        first = coord.values.flat[0] if coord.dtype.kind == "O" and coord.size else None
        return hasattr(first, "calendar") and hasattr(first, "strftime")

    @staticmethod
    def _as_datetimes(coord: xr.DataArray) -> xr.DataArray:
        """A coordinate's times as datetimes. One of a model calendar (noleap, 360_day, julian) is the
        date of the same name; a date only that calendar has names no day here, and is refused."""
        if coord.dtype.kind == "M":
            if np.isnat(coord.values).any():
                raise ValueError(f"The time coordinate '{coord.name}' has missing values.")
            found = [pd.Timestamp(t).floor("us").to_pydatetime() for t in np.ravel(coord.values)]
        else:
            found = []
            for t in np.ravel(coord.values):
                try:
                    found.append(datetime(t.year, t.month, t.day, t.hour, t.minute, t.second, t.microsecond))
                except ValueError:
                    raise ValueError(
                        f"The file's times are in the '{t.calendar}' calendar, whose "
                        f"{t.year:04d}-{t.month:02d}-{t.day:02d} is no date of the standard one. Convert the file to "
                        "the standard calendar before sending it."
                    ) from None
        values = np.empty(len(found), dtype=object)
        values[:] = found
        return xr.DataArray(values.reshape(coord.shape), dims=coord.dims)

    def _ahead_of(self, runs: xr.DataArray, lead: xr.DataArray) -> xr.DataArray:
        """Each run's time plus each lead."""
        if lead.dtype.kind == "m":
            microseconds = np.ravel(lead.values.astype("timedelta64[us]")).astype(int)
            leads = [timedelta(microseconds=int(v)) for v in microseconds]
        else:
            seconds = self._LEAD_UNITS.get(str(lead.attrs.get("units", "")).lower())
            if seconds is None:
                raise ValueError(
                    f"The lead times '{lead.name}' are in '{lead.attrs.get('units', '')}', which is no unit of time "
                    "that can be read, so the times of its steps are not known."
                )
            leads = [timedelta(seconds=float(v) * seconds) for v in np.ravel(lead.values)]
        values = np.empty(len(leads), dtype=object)
        values[:] = leads
        return runs + xr.DataArray(values.reshape(lead.shape), dims=lead.dims)

    def _at_time(self, ds: xr.Dataset, var: xr.DataArray, name: str, timestamp: datetime | None) -> xr.DataArray:
        """*var* at exactly ``timestamp``, or at its first time when None."""
        times = self._valid_times(ds, var)
        if times is None:
            return var
        if timestamp is None:
            return var.isel(dict.fromkeys(times.dims, 0))
        wanted = naive_utc(timestamp)
        found = np.argwhere(np.asarray(times.values == wanted))
        if not len(found):
            raise NotInFileError(f"'{name}' has no field at {stamp(wanted)}")
        if len(found) > 1:
            raise AmbiguousVariableError(
                f"The file holds {len(found)} fields of '{name}' at {stamp(wanted)}, along "
                f"{' and '.join(f'“{dim}”' for dim in times.dims)}, and one field a time is stored."
            )
        return var.isel({dim: int(index) for dim, index in zip(times.dims, found[0], strict=True)})

    def _resolve_valid_time(self, ds: xr.Dataset, var: xr.DataArray, requested: datetime | None) -> datetime | None:
        if requested is not None:
            return requested
        times = self._valid_times(ds, var)
        return times.values.flat[0] if times is not None else None

    # ------------------------------------------------------------------
    # Internal: which variable, at which level
    # ------------------------------------------------------------------

    def _variable(self, ds: xr.Dataset, name: str, key=None) -> xr.DataArray:
        """The variable *name* means, at the level it or ``key`` says. A variable with no such
        dimension has no levels to choose from, and is taken as it is."""
        said = FieldName(name) if name in ds.data_vars else FieldName.parse(name)
        level = (key.type_of_level, key.level) if key is not None and key.level is not None else said.level
        if said.base not in ds.data_vars:
            raise NotInFileError(f"Variable '{name}' not found in the file")
        var = ds[said.base]
        if level is None:
            return var
        dimension, value = level
        if dimension not in var.coords or var.coords[dimension].dtype.kind not in "iuf":
            return var
        at = np.flatnonzero(np.isclose(np.ravel(var.coords[dimension].values).astype(float), value, rtol=1e-6))
        if len(at) != 1:
            raise NotInFileError(f"'{said.base}' has no level {dimension}={value:g}")
        return var.isel({dimension: int(at[0])}) if dimension in var.dims else var

    def _undecided_dims(self, ds: xr.Dataset, var: xr.DataArray) -> list[str]:
        """The dimensions longer than one that neither place a cell nor say its time."""
        try:
            lat_name, lon_name = self._find_lat_lon_coords(var)
            decided = {*var.coords[lat_name].dims, *var.coords[lon_name].dims}
            times = self._valid_times(ds, var)
        except ValueError:
            return []  # refused for that, when it is read
        decided |= set(times.dims) if times is not None else set()
        return [dim for dim in var.dims if dim not in decided and var.sizes[dim] > 1]

    #: Dimensions of an ensemble: its members are no levels to make a Variable each of.
    _MEMBER_NAMES = {"number", "member", "realization", "ensemble", "ens"}

    def _levels(self, var: xr.DataArray, left: list[str]) -> list[str]:
        """A name for each level of a variable whose only undecided dimension is one of numbers."""
        if len(left) != 1 or left[0].lower() in self._MEMBER_NAMES or left[0] not in var.coords:
            return []
        coord = var.coords[left[0]]
        if coord.dtype.kind not in "iuf" or coord.attrs.get("standard_name") == "realization":
            return []
        return [str(FieldName(str(var.name), (left[0], float(value)))) for value in coord.values]

    # ------------------------------------------------------------------
    # Internal: spatial helpers
    # ------------------------------------------------------------------

    _Y_NAMES = {"latitude", "lat", "y"}
    _X_NAMES = {"longitude", "lon", "x"}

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
        if not is_lon_lat(crs):
            if not is_projected(crs):
                raise UnsupportedGridError(
                    f"The file declares the CRS {crs[:60]}, whose coordinates are not longitudes and latitudes in "
                    f"degrees from Greenwich, so its cells cannot be placed. {REPROJECT_ADVICE}"
                )
            self._require_metres(var, (lat_name, lon_name), crs)
            return west_to_east(var, lon_name)
        require_degrees(lats, lons, lat_name, lon_name, "a 'crs' attribute or a 'spatial_ref' variable")
        return recentre_longitudes(var, lon_name)

    @staticmethod
    def _require_unturned(ds: xr.Dataset, var: xr.DataArray) -> None:
        """Refuse a variable whose ``grid_mapping`` (CF) counts its latitudes from a rotated pole."""
        name = var.attrs.get("grid_mapping", var.encoding.get("grid_mapping"))
        said = ds[name].attrs if name in ds.variables else {}
        if said.get("grid_mapping_name") != "rotated_latitude_longitude":
            return
        lat, lon, turn = (
            float(said.get(key, default))
            for key, default in (
                ("grid_north_pole_latitude", 90),
                ("grid_north_pole_longitude", 180),
                ("north_pole_grid_longitude", 0),
            )
        )
        rotated = (
            f"+proj=ob_tran +o_proj=longlat +o_lon_p={turn} +o_lat_p={lat} +lon_0={lon + 180} "
            "+to_meter=0.0174532925199433"
        )
        # Some files name a pole left where it is.
        if not is_lon_lat(rotated):
            raise UnsupportedGridError(
                f"The grid is counted from a rotated pole, at {lat:g}, {lon:g} (“{name}”), so its axes are not "
                f"longitudes and latitudes and its cells cannot be placed. {REPROJECT_ADVICE}"
            )

    @staticmethod
    def _require_metres(var, names: tuple[str, str], crs: str) -> None:
        """Refuse axes in a unit other than their projected CRS's: kilometres, or a geostationary view's radians."""
        for name in names:
            unit = str(var.coords[name].attrs.get("units", "")).strip()
            if unit.lower() not in {"", "1", "m", "meter", "meters", "metre", "metres"}:
                raise UnsupportedGridError(
                    f"The grid's '{name}' axis is in '{unit}', not in the metres of its CRS ({crs[:60]}), so its "
                    f"cells cannot be placed. Write the axis in metres, or reproject the file onto a regular "
                    "latitude-longitude grid before ingesting it."
                )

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
    def _detect_crs(ds: xr.Dataset) -> str:
        declared = None
        if "crs" in ds.attrs:
            declared = ds.attrs["crs"]
        elif "spatial_ref" in ds.data_vars:
            declared = ds["spatial_ref"].attrs.get("crs_wkt")
        try:
            return crs_name(declared)
        except CRSError:
            raise UnsupportedGridError(
                f"The file declares the CRS '{declared}', which names none that can be read, so its cells cannot "
                "be placed. Declare it as an EPSG code (EPSG:32737) or as WKT."
            ) from None
