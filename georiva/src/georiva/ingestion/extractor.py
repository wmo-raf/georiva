import logging
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np

from georiva.core.models import Variable
from georiva.formats.base import BaseFormatPlugin, UnsupportedGridError
from georiva.formats.grid import described, same_grid
from georiva.geoprocessing import wind_from_direction

if TYPE_CHECKING:
    from wagtail.blocks import StructValue

logger = logging.getLogger(__name__)


@dataclass
class VariableData:
    """
    Extracted and transformed data for a Variable.

    Always a single 2D array - transforms have already been applied.
    """

    data: np.ndarray  # Shape: (height, width), dtype: float32
    stats: dict = field(default_factory=dict)


class VariableExtractor:
    """
    Extracts and transforms data for a Variable from source files.

    Each Variable has one or more sources that define what to read.
    The transform_type determines how sources are combined into a single output.

    Values stay in the Variable's source unit: nothing is converted on the way
    in (ADR 0046 §1). Readers convert to the served unit when values leave.

    Transform types:
        PASSTHROUGH:      reads primary source directly
        VECTOR_MAGNITUDE: √(u² + v²) from u_component + v_component
        VECTOR_DIRECTION: meteorological direction from u_component + v_component
    """

    def __init__(self, format_plugin: BaseFormatPlugin):
        self.plugin = format_plugin
        self.logger = logging.getLogger("georiva.extractor")
        #: The Variables whose time statistic was compared with the file's, by (collection, slug).
        self._compared: set = set()

    def extract(
        self,
        variable: "Variable",
        file_path: Path,
        timestamp: datetime,
        window: tuple[int, int, int, int] = None,
    ) -> np.ndarray:
        """
        Extract data for a Variable, applying its transform. No unit is converted.

        Args:
            variable:  Variable instance with sources StreamField populated
            file_path: Local path to source file
            timestamp: Timestamp to extract
            window:    Optional (x, y, w, h) for chunked/windowed reading

        Returns:
            2D numpy array (height, width) of float32 values in variable.source_unit
        """
        sources = list(variable.sources)

        if not sources:
            raise ValueError(f"Variable '{variable.slug}' has no sources defined")

        transform = variable.transform_type

        if transform == variable.TransformType.PASSTHROUGH:
            data = self._extract_passthrough(sources, file_path, timestamp, window, variable=variable)

        elif transform == variable.TransformType.VECTOR_MAGNITUDE:
            data = self._extract_vector_magnitude(sources, file_path, timestamp, window)

        elif transform == variable.TransformType.VECTOR_DIRECTION:
            data = self._extract_vector_direction(sources, file_path, timestamp, window)

        else:
            raise ValueError(f"Unknown transform type: {transform}")

        return data

    def get_metadata(
        self,
        variable: "Variable",
        file_path: Path,
        timestamp: datetime = None,
    ) -> dict:
        """
        The grid of a Variable, which is that of every source it is computed from.

        Sources on grids of their own (WRF has u and v half a cell apart) are refused: their
        cells are not of the same places, whether or not there are as many of each.

        Returns:
            dict with 'width', 'height', 'bounds', 'crs'
        """
        sources = list(variable.sources)
        if not sources:
            raise ValueError(f"Variable '{variable.slug}' has no sources")

        # Vector variables have no primary block
        try:
            read = [self._get_primary_source(sources)]
        except ValueError:
            read = [self._get_source_by_role(sources, role) for role in ("u_component", "v_component")]

        grids = [
            self.plugin.get_metadata_for_variable(
                file_path=file_path,
                variable_name=source["source_name"],
                timestamp=timestamp,
                **self._build_plugin_kwargs(source),
            )
            for source in read
        ]
        for source, grid in zip(read[1:], grids[1:], strict=True):
            if not same_grid(grids[0], grid):
                raise UnsupportedGridError(
                    f"it is computed from fields on two grids: '{read[0]['source_name']}' has {described(grids[0])}, "
                    f"'{source['source_name']}' has {described(grid)}. Put both on one grid before sending the file."
                )
        return grids[0]

    def valid_times(self, variable: "Variable", file_path: Path, named_time: datetime | None = None) -> list[datetime]:
        """The times the file holds the Variable at: every field it is read or computed from.

        An empty list when the file does not hold it. ``named_time`` is the one time of a file whose name
        states it, which every variable in it then has. Raises when the file holds the Variable and its
        times, or which of several fields it is, cannot be told.
        """
        held: set[datetime] | None = None
        for block in variable.sources:
            name, kwargs = block.value["source_name"], self._build_plugin_kwargs(block.value)
            if not self.plugin.holds(file_path, name, **kwargs):
                return []
            if named_time is not None:
                times = [named_time]
            else:
                times = self.plugin.get_timestamps(file_path, name, **kwargs)
                if not times and self.plugin.time_from_filename:
                    raise ValueError(f"No timestamps found in the name of {Path(file_path).name}")
            held = set(times) if held is None else held & set(times)
        return sorted(held or ())

    # =========================================================================
    # Source Helpers
    # =========================================================================

    def _get_primary_source(self, sources: list) -> "StructValue":
        """
        Get the primary source block value.
        Falls back to first block if no primary block exists.
        """
        for block in sources:
            if block.block_type == "primary":
                return block.value
        raise ValueError("No primary source found in variable sources")

    def _get_source_by_role(self, sources: list, role: str) -> "StructValue":
        """Get a source block value by its block_type (role)."""
        for block in sources:
            if block.block_type == role:
                return block.value
        raise ValueError(f"No source with role '{role}' found")

    def _build_plugin_kwargs(self, source) -> dict:
        """
        Build format-specific kwargs from a source StructValue.

        For a source at a level, passes a VariableKey built from its vertical_dimension
        and vertical_value: which of the levels a GRIB or NetCDF file holds it is.

        Returns:
            Dict of kwargs passed to plugin methods via **kwargs.
        """
        kwargs = {}

        vertical_dimension = source.get("vertical_dimension") or ""
        vertical_value = source.get("vertical_value")

        if vertical_dimension and vertical_value is not None:
            from georiva.formats.grib import VariableKey

            kwargs["key"] = VariableKey(
                short_name=source["source_name"],
                type_of_level=vertical_dimension,
                level=vertical_value,
            )

        return kwargs

    def _extract_source(
        self,
        source,
        file_path: Path,
        timestamp: datetime,
        window: tuple = None,
    ) -> np.ndarray:
        """
        Extract raw data for a single source StructValue using the format plugin.

        No unit conversion here or anywhere on the way in (ADR 0046 §1).

        Args:
            source:    StructValue with source_name, vertical_dimension, vertical_value
            file_path: Path to source file
            timestamp: Timestamp to extract
            window:    Optional spatial subset (x, y, w, h)

        Returns:
            2D numpy array (float32) in the source file's native units
        """
        extracted = self._read_source(source, file_path, timestamp, window)
        return np.asarray(extracted.data, dtype=np.float32)

    def _read_source(self, source, file_path: Path, timestamp: datetime, window: tuple = None):
        """The format plugin's ExtractedVariable for one source StructValue: its values and what the file says.

        One 2D grid: what a plugin gives of more is refused, whichever plugin it is, or its first
        grid would be served for the rest (#1074)."""
        extracted = self.plugin.extract_variable(
            file_path=file_path,
            variable_name=source["source_name"],
            timestamp=timestamp,
            window=window,
            **self._build_plugin_kwargs(source),
        )
        shape = np.shape(extracted.data)
        if len(shape) != 2:
            raise ValueError(f"'{source['source_name']}' was read as an array of {shape}, not as one grid")
        return extracted

    # =========================================================================
    # Transform Implementations
    # =========================================================================

    def _extract_passthrough(self, sources, file_path, timestamp, window, variable=None) -> np.ndarray:
        """Direct read from primary source with no computation."""
        primary = self._get_primary_source(sources)
        extracted = self._read_source(primary, file_path, timestamp, window)
        if variable is not None:
            self._compare_time_statistic(variable, extracted.metadata, file_path)
        return np.asarray(extracted.data, dtype=np.float32)

    def _compare_time_statistic(self, variable, metadata: dict, file_path) -> None:
        """Compare what the file declares of the field's time statistic with
        the Variable's, once per Variable per file: a disagreement is logged,
        and the Variable's own declaration stands (ADR 0051)."""
        key = (variable.collection_id, variable.slug)
        if key in self._compared:
            return
        self._compared.add(key)
        variable.agrees_with((metadata or {}).get("declared"), source=f"file {Path(file_path).name}")

    def _extract_vector_magnitude(self, sources, file_path, timestamp, window) -> np.ndarray:
        """
        Compute wind speed as √(u² + v²) from U and V components.

        Both components are assumed to be in the same units (typically m/s).
        The magnitude is in the components' (source) unit.
        """
        u_source = self._get_source_by_role(sources, "u_component")
        v_source = self._get_source_by_role(sources, "v_component")

        u = self._extract_source(u_source, file_path, timestamp, window)
        v = self._extract_source(v_source, file_path, timestamp, window)

        magnitude = np.hypot(u, v)
        del u, v
        return magnitude

    def _extract_vector_direction(self, sources, file_path, timestamp, window) -> np.ndarray:
        """
        Compute meteorological wind direction from U and V components.

        Convention: direction wind comes FROM, 0 = North, clockwise.
        Output is always in degrees (0–360).
        """
        u_source = self._get_source_by_role(sources, "u_component")
        v_source = self._get_source_by_role(sources, "v_component")

        u = self._extract_source(u_source, file_path, timestamp, window)
        v = self._extract_source(v_source, file_path, timestamp, window)

        direction = wind_from_direction(u, v)
        del u, v
        return direction

    # =========================================================================
    # Statistics
    # =========================================================================

    def compute_stats(
        self,
        variable: "Variable",
        file_path: Path,
        timestamp: datetime,
        window: dict = None,
    ) -> dict:
        """
        Compute global statistics for a Variable in its source unit.

        For PASSTHROUGH without a clip window, uses lazy/dask-backed loading
        to avoid materialising the full array in memory. Falls back to full
        extraction for VECTOR transforms or windowed reads.

        Args:
            variable:  Variable to compute stats for
            file_path: Path to source file
            timestamp: Timestamp to extract
            window:    Optional clip window dict with x_off, y_off, width, height
        """
        try:
            sources = list(variable.sources)
            if not sources:
                return {"min": None, "max": None, "mean": None, "std": None}

            window_tuple = None
            if window:
                window_tuple = (
                    window["x_off"],
                    window["y_off"],
                    window["width"],
                    window["height"],
                )

            # Lazy path: PASSTHROUGH only, no window
            if window_tuple is None and variable.transform_type == variable.TransformType.PASSTHROUGH:
                try:
                    stats = self._compute_stats_lazy(variable, sources, file_path, timestamp)
                    if stats:
                        return stats
                except (NotImplementedError, ValueError):
                    pass  # fall through to full extraction

            # Full extraction path
            data = self.extract(variable, file_path, timestamp, window=window_tuple)

            return {
                "min": float(np.nanmin(data)),
                "max": float(np.nanmax(data)),
                "mean": float(np.nanmean(data)),
                "std": float(np.nanstd(data)),
            }

        except Exception as e:
            self.logger.warning(f"Stats computation failed for {variable.slug}: {e}")
            return {"min": None, "max": None, "mean": None, "std": None}

    def _compute_stats_lazy(
        self,
        variable: "Variable",
        sources: list,
        file_path: Path,
        timestamp: datetime,
    ) -> dict | None:
        """
        Compute stats using open_variable() for lazy/dask-backed access.

        Statistics are of the raw values, in the source unit (ADR 0046 §3) —
        no full array materialisation, dask streams in chunks.
        Returns None if the plugin does not support lazy loading.
        """
        primary = self._get_primary_source(sources)
        kwargs = self._build_plugin_kwargs(primary)

        with self.plugin.open_variable(
            file_path=file_path,
            variable_name=primary["source_name"],
            timestamp=timestamp,
            **kwargs,
        ) as var_info:
            lazy_data = var_info.data

            return {
                "min": float(lazy_data.min().values),
                "max": float(lazy_data.max().values),
                "mean": float(lazy_data.mean().values),
                "std": float(lazy_data.std().values),
            }
