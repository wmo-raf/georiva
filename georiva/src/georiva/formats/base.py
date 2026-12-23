"""
GeoRiva Format Plugin System

Format plugins handle parsing different file formats (GRIB2, NetCDF, GeoTIFF)
and extracting variables for datasets.

Lazy-first design:
- open_variable()  is the primary interface — returns a context manager yielding
  a lazy (dask-backed) xarray DataArray. No data is loaded into RAM until you
  explicitly compute.
- extract_variable() is a convenience that materializes data into a numpy array
  via open_variable(). Use this when you need the pixels.
- get_metadata_for_variable() reads bounds/size without touching pixel data.
  Default implementation uses open_variable(); plugins may override for speed.

Plugin contract:
1. can_handle()       — detect if a file is this format
2. list_variables()   — list available variables
3. get_timestamps()   — get available time steps
4. open_variable()    — lazy access (context manager, primary interface)
5. extract_variable() — materialize to numpy (calls open_variable)
6. get_metadata_for_variable() — lightweight bounds/size scan

Orientation: what a plugin hands out is north up and west to east, whatever
order the file stores. A ``window`` counts its rows from the north and its
columns from the west, on the grid ``get_metadata_for_variable`` describes, so
a plugin reading a file stored south up turns the window round before it cuts
(``grid.stored_window``). Bounds are always west < east, south < north.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime

import numpy as np
import xarray as xr

from georiva.utils.path import PathLike

from .reference_time import SourceKind


class UnsupportedGridError(ValueError):
    """The file's grid cannot be placed as bounds plus one resolution per axis.

    Raised instead of guessing, so a grid the platform would misplace fails its
    ingestion with the reason rather than publishing in the wrong place.
    """


class NotInFileError(ValueError):
    """The file does not hold the variable asked for, or not at the time asked for."""


class AmbiguousVariableError(ValueError):
    """Several of the file's fields answer to one variable at one time: levels, ensemble
    members, model runs, two accumulations ending together. Raised, naming them, instead of
    taking the first."""


def naive_utc(time: datetime) -> datetime:
    """A time as files state theirs: UTC, with no tzinfo."""
    return time.astimezone(UTC).replace(tzinfo=None) if time.tzinfo is not None else time


def stamp(time: datetime) -> str:
    """A time as an error message says it."""
    return f"{time:%Y-%m-%d %H:%M} UTC"


@dataclass
class VariableInfo:
    """
    Metadata returned by open_variable().

    Carries spatial/temporal info alongside the lazy DataArray,
    so callers can inspect bounds, CRS, etc. without computing.
    """

    data: xr.DataArray  # lazy (dask-backed); its last two dimensions are rows, then columns west to east
    bounds: tuple[float, float, float, float]  # west, south, east, north
    crs: str
    width: int
    height: int
    resolution: tuple[float, float]  # x_res, y_res
    timestamp: datetime
    variable_name: str
    units: str = ""
    needs_flip: bool = False  # True if data is south-to-north and needs flipud on materialize
    metadata: dict = field(default_factory=dict)

    def compute(self) -> np.ndarray:
        """Materialize to one 2D grid, north up.

        A dimension of one (a time, a level) is dropped; a longer one is refused by name, since its
        first grid would be served as if it were the whole (#1074)."""
        require_one_grid(self.data, self.variable_name)
        data = self.data.values
        # A window of one row or column is still a grid.
        data = data.squeeze(axis=tuple(range(data.ndim - 2)))
        if self.needs_flip:
            data = np.flipud(data)
        return data


def require_one_grid(data: xr.DataArray, name: str) -> None:
    """Refuse data with a dimension longer than one besides its rows and columns, the last two."""
    left = [dim for dim in data.dims[:-2] if data.sizes[dim] > 1]
    if left:
        raise AmbiguousVariableError(several_grids(data, name, left))


def several_grids(data: xr.DataArray, name: str, left: list) -> str:
    """Why *name* cannot be read: at one time it holds a grid for each step along the dimensions *left*."""
    said = " and ".join(f"{data.sizes[dim]} along “{dim}”" for dim in left)
    return f"'{name}' holds several grids at one time ({said}), and the variable does not say which one it reads."


@dataclass
class ExtractedVariable:
    """Materialized variable — numpy array with spatial metadata."""

    data: np.ndarray
    bounds: tuple[float, float, float, float]  # west, south, east, north
    crs: str
    width: int
    height: int
    resolution: tuple[float, float]  # x, y
    timestamp: datetime
    variable_name: str
    units: str | None = None
    metadata: dict = field(default_factory=dict)


class BaseFormatPlugin(ABC):
    """
    Base class for file format plugins.

    Subclasses must implement: can_handle, list_variables, get_timestamps, open_variable.
    extract_variable and get_metadata_for_variable have default implementations.
    """

    name: str = "base"
    display_name: str = "Base Format"
    extensions: list[str] = []
    time_from_filename: bool = False  # True only for formats that have no native time dimension (e.g. GeoTIFF)

    def __init__(self):
        self.logger = logging.getLogger(f"georiva.formats.{self.name}")
        self._dataset_cache: dict[str, list] = {}

    @abstractmethod
    def can_handle(self, file_path: PathLike) -> bool:
        """Check if this plugin can handle the given file."""
        ...

    @abstractmethod
    def list_variables(self, file_path: PathLike) -> list[dict]:
        """
        List available variables in the file.

        Returns:
            List of dicts with at least: name, long_name, units, dimensions, shape.
            Format-specific fields (e.g. band_index, key) may also be present. ``problem``
            says why a variable listed cannot be read, where it cannot.
        """
        ...

    @abstractmethod
    def get_timestamps(self, file_path: PathLike, variable_name: str, **kwargs) -> list[datetime]:
        """
        Get available timestamps for a specific variable.

        An empty list is the answer for a variable the file does not hold: ingestion takes that as
        no failure (#1074). A file that cannot be read, or a variable whose times cannot, raises.

        Args:
            file_path: Path to the source file.
            variable_name: Variable to query timestamps for.
            **kwargs: Format-specific options (e.g. key for GRIB).

        Returns:
            Sorted list of datetime objects.
        """
        ...

    def holds(self, file_path: PathLike, variable_name: str, **kwargs) -> bool:
        """Whether the file holds the variable. False only when that is sure: what a file does not
        hold is not a failure to ingest it. A format whose ``get_timestamps`` is of the file, not of
        the variable, must answer it."""
        return True

    def forecast_evidence(self, file_path: PathLike) -> str:
        """Why the file looks like a forecast — fields ahead of a model run —
        in an operator's words; empty when it says nothing of one. Only a
        proposal: the push feed wizard ticks "Forecast data?" on it (#851).
        A format with no time of its own says nothing."""
        return ""

    #: The ``SourceKind``s this format can read besides ``auto`` and ``filename``
    #: (which every format accepts): ``ATTRIBUTE``, ``VARIABLE``.
    reference_time_hints: tuple[SourceKind, ...] = ()

    #: Where ``auto`` looks for a run time, in an operator's words; empty when it
    #: looks nowhere. Named in the message refusing a file whose run time was not found.
    reference_time_auto_checks: str = ""

    def get_reference_time(self, file_path: PathLike, hint=None) -> datetime | None:
        """The model run time the file states, as one UTC datetime, or None.

        ``hint`` is a ``ReferenceTimeSource`` of a kind in ``reference_time_hints``,
        or None (or ``auto``) to look where this format usually says it. Raises
        ``AmbiguousReferenceTime`` when the file holds more than one distinct run
        time. A format with no time of its own says nothing.
        """
        return None

    def _reference_time_kind(self, hint) -> SourceKind | None:
        """What a hint asks this format to read: ``AUTO`` for no hint, and None for
        a kind it cannot read — never a fallback to ``auto`` (ADR 0056)."""
        if hint is None or hint.is_auto:
            return SourceKind.AUTO
        return hint.kind if hint.kind in self.reference_time_hints else None

    @abstractmethod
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
        Primary interface. Opens a variable lazily as a context manager.

        Yields a VariableInfo with a dask-backed DataArray — no data is read
        until you call .compute() or access .data.values.

        Usage:
            with plugin.open_variable("file.nc", "temperature") as var:
                # Lazy stats — dask computes in chunks
                min_val = float(var.data.min())
                max_val = float(var.data.max())

                # Or materialize when you need pixels
                array = var.compute()

        Args:
            file_path: Path to the source file.
            variable_name: Variable to open.
            timestamp: The time to select, one of ``get_timestamps``'s. A variable with no field
                at exactly that time raises NotInFileError: never the nearest one instead.
            window: Spatial subset as (x_offset, y_offset, width, height), its
                rows counted from the north and its columns from the west
                whichever way the file stores them. The rows of a file stored
                south up are found with ``grid.stored_window``.
            **kwargs: Format-specific options (e.g. key for GRIB).
        """
        ...

    def extract_variable(
        self,
        file_path: PathLike,
        variable_name: str,
        timestamp: datetime | None = None,
        window: tuple[int, int, int, int] | None = None,
        **kwargs,
    ) -> ExtractedVariable:
        """
        Convenience method: opens variable and materializes to numpy.

        For lazy access, use open_variable() instead.
        """
        with self.open_variable(
            file_path,
            variable_name,
            timestamp=timestamp,
            window=window,
            **kwargs,
        ) as var_info:
            data = var_info.compute()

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

    def get_metadata_for_variable(
        self,
        file_path: PathLike,
        variable_name: str,
        *,
        timestamp: datetime | None = None,
        **kwargs,
    ) -> dict:
        """
        Lightweight scan for dimensions and bounds without reading pixel data.

        Default implementation opens the variable lazily and reads only metadata.
        Subclasses may override for efficiency.

        Returns:
            Dict with: width, height, bounds, crs.
        """
        with self.open_variable(
            file_path,
            variable_name,
            timestamp=timestamp,
            **kwargs,
        ) as var_info:
            return {
                "width": var_info.width,
                "height": var_info.height,
                "bounds": var_info.bounds,
                "crs": var_info.crs,
            }

    def clear_cache(self):
        """
        Release all cached datasets and close their file handles.

        Call this after finishing all variable reads for a file.
        """
        for datasets in self._dataset_cache.values():
            for ds in datasets:
                try:
                    ds.close()
                except Exception:
                    pass
        self._dataset_cache.clear()
