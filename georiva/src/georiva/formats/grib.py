"""
GRIB Format Plugin (Lazy-first)

Two jobs:
1. List variables (with timestamps) in a GRIB file.
2. Open a variable lazily for streaming stats or materialized extraction.

Design:
- A GRIB file is a list of messages, each one 2D field. The file is scanned once for
  what each message is (``GRIBField``), and that list answers every question about it until
  ``clear_cache()``. A read then opens the one message asked for, with cfgrib: nothing
  is stacked into dimensions, so a step, level or member can never be taken for another.
- A field is found by its name (shortName or xarray name) with its level, as a
  VariableKey or in the name itself (``t (isobaricInhPa=850)``, see ``field_name``), and
  its exact valid time.
- Where several messages answer (levels, members, runs, two accumulations ending
  together) the variable is refused with AmbiguousVariableError, naming them.
- open_variable() is the primary interface: context manager, lazy DataArray.
- extract_variable() and get_metadata_for_variable() are inherited from BaseFormatPlugin.
- A 0..360 longitude axis is laid out west to east from -180, columns and all;
  a regional grid straddling 180 is refused with UnsupportedGridError, as is
  every grid that is not a regular latitude-longitude one (projected, rotated,
  reduced Gaussian).
"""

from __future__ import annotations

import logging
import math
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import xarray as xr
from cfgrib import cfmessage, messages
from django.utils.translation import gettext as _

from georiva.core.time_statistic import PRECEDING_INTERVAL, RUN_START, Declared, from_grib_step_type
from georiva.utils.path import PathLike

from .base import (
    AmbiguousVariableError,
    BaseFormatPlugin,
    NotInFileError,
    UnsupportedGridError,
    VariableInfo,
    naive_utc,
    stamp,
)
from .field_name import FieldName, level_text
from .grid import (
    REPROJECT_ADVICE,
    bounds_of,
    cell_sizes,
    recentre_longitudes,
    require_even_spacing,
    stored_window,
)
from .reference_time import SourceKind, one_run_time

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class VariableKey:
    """A variable of a GRIB file at one level, or at whatever level it is when ``level`` is None."""

    short_name: str
    type_of_level: str
    level: float | None = None

    def __str__(self) -> str:
        if self.level is not None:
            return f"{self.short_name} ({self.type_of_level}={level_text(self.level)})"
        return f"{self.short_name} ({self.type_of_level})"


#: The windows two accumulations ending together are told apart by: since the run started, and
#: since the latest start there is (GFS totals rain both ways).
SINCE_RUN_START, SINCE_LATEST_START = "run_start", "interval"


@dataclass(frozen=True)
class GRIBField:
    """What one message of a file is, read from its headers."""

    offset: int | tuple[int, int]  # where cfgrib finds it: a place in the file, and which of a multi-field message's
    name: str  # xarray's: the CF variable name, else the shortName
    short_name: str
    long_name: str
    units: str
    standard_name: str
    level_type: str
    level: float | None
    member: int | None
    run: datetime
    valid_time: datetime
    step_type: str
    start: float | None  # hours from the run to where a statistic's window starts; None for an instant
    shape: tuple[int, int]

    @property
    def ahead(self) -> timedelta:
        return self.valid_time - self.run

    @property
    def window(self) -> str:
        """The hours of the run it is over, as GRIB writes them: "6-9"."""
        return f"{self.start:g}-{self.ahead.total_seconds() / 3600:g}"

    def declared(self) -> Declared | None:
        """What it says of its time statistic. An accumulation is taken to run from its run's
        start, except one whose own window starts later: that says no more than that."""
        said = from_grib_step_type(self.step_type)
        if said is not None and said.window == RUN_START and self.start:
            return Declared(said.statistic)
        return said


class GRIBFormatPlugin(BaseFormatPlugin):
    name = "grib2"
    display_name = "GRIB"
    extensions = [".grib", ".grib2", ".grb", ".grb2"]

    def can_handle(self, file_path: PathLike) -> bool:
        file_path = Path(file_path)
        if file_path.suffix.lower() in self.extensions:
            return True
        try:
            with open(file_path, "rb") as f:
                return f.read(4) == b"GRIB"
        except Exception:
            return False

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def list_variables(self, file_path: PathLike) -> list[dict]:
        """
        List all variables in the GRIB file.

        Returns a list of dicts, each containing:
            - key: VariableKey (pass to open_variable / get_timestamps, with the name)
            - name: xarray variable name; where that alone would mean several fields, with the
              level or window that tells this one apart (``field_name``)
            - short_name: GRIB shortName
            - long_name: human-readable name
            - units: variable units
            - standard_name: CF standard name, where cfgrib knows one ("" otherwise)
            - dimensions: list of dimension names
            - shape: tuple of dimension sizes
            - problem: why it cannot be read, where it cannot ("" otherwise)
        """
        by_name: dict[str, list[GRIBField]] = {}
        for field in self._fields(file_path):
            by_name.setdefault(field.name, []).append(field)

        results: list[dict] = []
        for name, fields in by_name.items():
            levels = list(dict.fromkeys((f.level_type, f.level) for f in fields))
            for level_type, level in levels:
                at_level = [f for f in fields if (f.level_type, f.level) == (level_type, level)]
                base = FieldName(name, level=(level_type, level or 0.0) if len(levels) > 1 else None)
                for words in self._told_apart(at_level):
                    listed = self._of(at_level, words)
                    first = listed[0]
                    try:
                        self._one_series(listed, str(replace(base, words=words)))
                        problem = ""
                    except AmbiguousVariableError as e:
                        problem = str(e)
                    dims = self._dims(listed)
                    # Its latest window shows a total that starts again, which its first may not.
                    declared = max(listed, key=lambda f: f.start or 0).declared()
                    if declared and declared.window_unstated:
                        declared = Declared(declared.statistic, PRECEDING_INTERVAL)
                    results.append(
                        {
                            "key": VariableKey(first.short_name, level_type, level),
                            "name": str(replace(base, words=words)),
                            "short_name": first.short_name,
                            "long_name": first.long_name,
                            "units": first.units,
                            # What it measures (ADR 0066 §19).
                            "standard_name": first.standard_name,
                            "dimensions": list(dims),
                            "shape": tuple(dims.values()),
                            "problem": problem,
                            # What the message declares of its time statistic (ADR 0051).
                            **(declared.fields() if declared else {}),
                        }
                    )
        return results

    def get_timestamps(
        self, file_path: PathLike, variable_name: str, *, key: VariableKey | None = None
    ) -> list[datetime]:
        """
        The valid times of one variable, in UTC without a tzinfo; none when the file does not hold it.

        ``variable_name`` is a shortName or xarray name, or a name ``list_variables`` gave; ``key`` says its level.
        Raises AmbiguousVariableError when several messages answer to it at one time.
        """
        fields = self._find(file_path, variable_name, key)
        return sorted({field.valid_time for field in fields})

    def forecast_evidence(self, file_path: PathLike) -> str:
        """A message a lead time past its run is a forecast."""
        ahead = max((field.ahead for field in self._fields(file_path)), default=timedelta(0))
        if ahead <= timedelta(0):
            return ""
        return _("Its fields are %(hours)s h ahead of their model run.") % {
            "hours": f"{ahead.total_seconds() / 3600:g}"
        }

    reference_time_hints = (SourceKind.VARIABLE,)
    reference_time_auto_checks = "the reference time of its GRIB messages (dataDate and dataTime)"

    def get_reference_time(self, file_path: PathLike, hint=None) -> datetime | None:
        """Every message's run time — cfgrib's ``time`` coordinate, or the ``valid_time``
        a ``variable:`` hint names — across the whole file."""
        kind = self._reference_time_kind(hint)
        if kind is None:
            return None
        coord = hint.name if kind == SourceKind.VARIABLE else "time"
        attribute = {"time": "run", "valid_time": "valid_time"}.get(coord)
        if attribute is None:
            return None
        return one_run_time(
            (np.datetime64(time, "ns") for time in {getattr(field, attribute) for field in self._fields(file_path)}),
            f"The GRIB messages' “{coord}”",
        )

    @contextmanager
    def open_variable(
        self,
        file_path: PathLike,
        variable_name: str,
        *,
        timestamp: datetime | None = None,
        window: tuple[int, int, int, int] | None = None,
        key: VariableKey | None = None,
    ) -> Generator[VariableInfo, None, None]:
        """
        Open the one message of a GRIB variable at ``timestamp`` lazily (its earliest when None).

        ``variable_name`` and ``key`` are as for ``get_timestamps``. Raises NotInFileError when the file has no
        such field at that time.
        """
        file_path = Path(file_path)
        fields = self._find(file_path, variable_name, key)
        if not fields:
            raise NotInFileError(f"Variable '{key or variable_name}' not found in {file_path.name}")
        wanted = naive_utc(timestamp) if timestamp is not None else min(f.valid_time for f in fields)
        field = self._the_one(file_path, [f for f in fields if f.valid_time == wanted], variable_name, wanted)

        ds = self._open_field(file_path, field)
        try:
            [var] = ds.data_vars.values()

            # Lay 0..360 longitudes out west to east on the whole grid, before
            # any window is cut from it (#616).
            y_dim, x_dim = "latitude", "longitude"
            var = self._regular_grid(var)
            var = recentre_longitudes(self._as_scanned(var, x_dim), x_dim)

            lats = var.coords[y_dim].values
            needs_flip = bool(lats[0] < lats[-1])
            # Of the whole grid: a window may hold one row, or one column.
            resolution = cell_sizes(lats, var.coords[x_dim].values)

            full_height = var.sizes[y_dim]
            full_width = var.sizes[x_dim]

            # Window slicing (lazy: the message is read when the values are asked for)
            if window:
                x_off, y_off, w, h = stored_window(window, full_width, full_height, south_up=needs_flip)
                var = var.isel({x_dim: slice(x_off, x_off + w), y_dim: slice(y_off, y_off + h)})

            bounds = bounds_of(var.coords[y_dim].values, var.coords[x_dim].values, resolution)

            yield VariableInfo(
                data=var,
                bounds=bounds,
                crs="EPSG:4326",
                width=var.sizes[x_dim],
                height=var.sizes[y_dim],
                resolution=resolution,
                timestamp=field.valid_time,
                variable_name=variable_name,
                units=field.units,
                needs_flip=needs_flip,
                metadata={
                    "source_file": str(file_path),
                    "long_name": field.long_name,
                    "declared": field.declared(),
                    "full_width": int(full_width),
                    "full_height": int(full_height),
                },
            )
        finally:
            ds.close()

    def clear_cache(self):
        super().clear_cache()
        self._scanned.clear()

    # ------------------------------------------------------------------
    # Internal: what a file holds
    # ------------------------------------------------------------------

    def __init__(self):
        super().__init__()
        #: Each file scanned: (path, size, time written) → its fields.
        self._scanned: dict[tuple, list[GRIBField]] = {}

    def _fields(self, file_path: PathLike) -> list[GRIBField]:
        """Every field of the file, in its order; scanned once until ``clear_cache()``."""
        stat = Path(file_path).stat()
        key = (str(file_path), stat.st_size, stat.st_mtime_ns)
        if key not in self._scanned:
            self._scanned[key] = self._scan(Path(file_path))
        return self._scanned[key]

    def _scan(self, file_path: Path) -> list[GRIBField]:
        """Read the headers of every message. A message that cannot be read, as the last of a
        truncated file, raises: left out, its field would pass for one the file does not hold."""
        # An error in the middle of the file is raised, not logged and skipped, which is cfgrib's default.
        stream = messages.FileStream(str(file_path), errors="raise")
        try:
            return [self._describe(offset, message) for offset, message in stream.items()]
        except Exception as e:
            raise ValueError(f"The GRIB file is damaged or cut short: {e}") from e

    @staticmethod
    def _describe(offset, message) -> GRIBField:
        header = messages.ComputedKeysAdapter(message, cfmessage.COMPUTED_KEYS)

        def said(key, default=None):
            try:
                value = header[key]
            except Exception:
                return default
            return default if value in (None, "undef", "unknown") else value

        def hours(key):
            unit = cfmessage.GRIB_STEP_UNITS_TO_SECONDS[message["stepUnits:int"]]
            return int(message[key]) * unit / 3600

        epoch = datetime(1970, 1, 1)
        run = epoch + timedelta(seconds=header["time"])
        try:
            valid_time = run + timedelta(hours=hours("endStep:int"))
        except Exception:  # a step in months, or in part of an hour, which ecCodes gives no whole number for
            valid_time = epoch + timedelta(seconds=header["valid_time"])
        step_type = said("stepType", "instant")
        start = None
        if step_type != "instant":
            try:
                start = hours("startStep:int")
            except Exception:
                pass
        short_name = said("shortName", "unknown")
        level = said("level:float")
        return GRIBField(
            offset=offset,
            name=said("cfVarName", short_name),
            short_name=short_name,
            long_name=said("name", short_name),
            units=said("units", ""),
            standard_name=said("cfName", ""),
            level_type=said("typeOfLevel", "unknown"),
            level=None if level is None else float(level),
            member=said("number"),
            run=run,
            valid_time=valid_time,
            step_type=step_type,
            start=start,
            shape=(int(said("Nj", 0)), int(said("Ni", 0))),
        )

    @staticmethod
    def _open_field(file_path: Path, field: GRIBField) -> xr.Dataset:
        """The one message as cfgrib lays it out: a variable of latitude by longitude."""
        with open(file_path, "rb") as file:
            message = messages.Message.from_file(file, field.offset)
        return xr.open_dataset({field.offset: message}, engine="cfgrib")

    # ------------------------------------------------------------------
    # Internal: finding a variable's fields
    # ------------------------------------------------------------------

    def _find(self, file_path: PathLike, variable_name: str, key: VariableKey | None) -> list[GRIBField]:
        """The fields a name, and a key's level, mean: at most one at each valid time, repeats aside."""
        said = FieldName.parse(key.short_name if key is not None else variable_name)
        words = said.words or FieldName.parse(variable_name).words
        level = (key.type_of_level, key.level) if key is not None else said.level
        fields = [
            field
            for field in self._fields(file_path)
            if said.base in (field.name, field.short_name) and (level is None or self._is_at(field, *level))
        ]
        fields = self._of(fields, words)
        self._one_series(fields, str(said))
        return fields

    @staticmethod
    def _is_at(field: GRIBField, level_type: str, level: float | None) -> bool:
        if field.level_type != level_type:
            return False
        return level is None or math.isclose(field.level or 0.0, level, rel_tol=1e-6, abs_tol=1e-9)

    @staticmethod
    def _of(fields: list[GRIBField], words: Iterable[str]) -> list[GRIBField]:
        """The fields of the window or the kind each of ``words`` names."""
        for word in words:
            if word == SINCE_RUN_START:
                fields = [f for f in fields if f.start == 0]
            elif word == SINCE_LATEST_START:
                latest: dict[tuple, float] = {}
                for f in fields:
                    if f.start is not None:
                        at = (f.valid_time, f.run, f.member)
                        latest[at] = max(latest.get(at, f.start), f.start)
                fields = [f for f in fields if f.start is not None and f.start == latest[f.valid_time, f.run, f.member]]
            else:
                fields = [f for f in fields if f.step_type == word]
        return fields

    @classmethod
    def _told_apart(cls, fields: list[GRIBField]) -> list[tuple[str, ...]]:
        """The words that tell a variable's fields apart where it has several at one time; one
        empty tuple where its name is enough."""
        together = cls._at_one_time(fields)
        if any(len({f.step_type for f in group}) > 1 for group in together):
            kinds = list(dict.fromkeys(f.step_type for f in fields))
            return [(kind, *more) for kind in kinds for more in cls._told_apart(cls._of(fields, [kind]))]
        if any(len({f.start for f in group}) > 1 for group in together):
            since_start = [(SINCE_RUN_START,)] if any(f.start == 0 for f in fields) else []
            return [*since_start, (SINCE_LATEST_START,)]
        return [()]

    @staticmethod
    def _at_one_time(fields: list[GRIBField]) -> list[list[GRIBField]]:
        """The fields that share a valid time, run and member, where more than one does."""
        groups: dict[tuple, list[GRIBField]] = {}
        for field in fields:
            groups.setdefault((field.valid_time, field.run, field.member), []).append(field)
        return [group for group in groups.values() if len(group) > 1]

    @classmethod
    def _one_series(cls, fields: list[GRIBField], name: str) -> None:
        """Refuse fields that are not one variable over time, naming what they differ in."""
        said = FieldName.parse(name)
        levels = list(dict.fromkeys((f.level_type, f.level) for f in fields))
        if len(levels) > 1:
            names = [str(replace(said, level=(kind, level or 0.0))) for kind, level in levels]
            raise AmbiguousVariableError(
                f"The file holds '{name}' at several levels, and the variable does not say which one it reads: "
                f"{', '.join(names[:8])}{' and more' if len(names) > 8 else ''}."
            )
        times: dict[datetime, list[GRIBField]] = {}
        for field in fields:
            times.setdefault(field.valid_time, []).append(field)
        for time, group in times.items():
            members = {f.member for f in group}
            if len(members) > 1:
                raise AmbiguousVariableError(
                    f"The file holds {len(members)} ensemble members of '{name}' at {stamp(time)}, and one field a "
                    "time is stored. Send one member, or a statistic of them."
                )
            runs = sorted({f.run for f in group})
            if len(runs) > 1:
                raise AmbiguousVariableError(
                    f"The file holds '{name}' at {stamp(time)} from several model runs "
                    f"({', '.join(map(stamp, runs))}). Send each run in a file of its own."
                )
        words = cls._told_apart(fields)
        if words != [()]:
            group = next(g for g in cls._at_one_time(fields) if len({(f.step_type, f.start) for f in g}) > 1)
            held = [f.step_type if f.start is None else f"{f.step_type} over {f.window} h" for f in group]
            names = [str(replace(said, words=(*said.words, *w))) for w in words]
            raise AmbiguousVariableError(
                f"The file holds '{name}' more than once at {stamp(group[0].valid_time)} "
                f"({', '.join(dict.fromkeys(held))}), and the variable does not say which it reads: "
                f"{' or '.join(names)}."
            )

    def _the_one(self, file_path: Path, fields: list[GRIBField], name: str, time: datetime) -> GRIBField:
        """The field at ``time``. A message given twice is one field, if both hold the same."""
        if not fields:
            raise NotInFileError(f"'{name}' has no field at {stamp(time)} in {file_path.name}")
        first, *repeats = fields
        if repeats:
            values = self._values(file_path, first)
            if not all(np.array_equal(values, self._values(file_path, repeat)) for repeat in repeats):
                raise AmbiguousVariableError(
                    f"The file holds {len(fields)} different fields of '{name}' at {stamp(time)} whose headers "
                    "do not tell them apart."
                )
        return first

    @staticmethod
    def _values(file_path: Path, field: GRIBField) -> np.ndarray:
        with open(file_path, "rb") as file:
            return np.asarray(messages.Message.from_file(file, field.offset)["values"])

    @staticmethod
    def _dims(fields: list[GRIBField]) -> dict[str, int]:
        """The dimensions the fields would span, with their sizes, for a person to read."""
        spans = {
            "number": len({f.member for f in fields}),
            "time": len({f.run for f in fields}),
            "step": len({f.ahead for f in fields}),
        }
        rows, columns = fields[0].shape
        return {**{d: n for d, n in spans.items() if n > 1}, "latitude": rows, "longitude": columns}

    # ------------------------------------------------------------------
    # Internal: spatial helpers
    # ------------------------------------------------------------------

    # The grid types cfgrib gives a 1D latitude and a 1D longitude, both in degrees. Any other
    # (lambert, polar_stereographic, rotated_ll, reduced_gg...) has its cells elsewhere.
    _LAT_LON_GRID_TYPES = {"regular_ll", "regular_gg"}

    def _regular_grid(self, var):
        """*var* as rows of latitude by columns of longitude, or refused with UnsupportedGridError."""
        grid_type = var.attrs.get("GRIB_gridType")
        if grid_type not in self._LAT_LON_GRID_TYPES:
            raise UnsupportedGridError(
                f"The GRIB message is on a '{grid_type}' grid, not a regular latitude-longitude one, so its "
                f"cells cannot be placed. {REPROJECT_ADVICE}"
            )
        # cfgrib makes the axis of a grid one row high, or one column wide, a scalar.
        for name in ("latitude", "longitude"):
            if name not in var.dims:
                var = var.expand_dims(name)
            require_even_spacing(var.coords[name].values, name)
        return var.transpose(..., "latitude", "longitude")

    def _as_scanned(self, var, lon_axis: str):
        """*var* with each value at the coordinates its message gives it.

        cfgrib cuts a message's values into rows as they come and pairs them with
        ecCodes' distinct longitudes, which always ascend. So values scanned down
        each column in turn (``jPointsAreConsecutive``), or along each row from
        the east (``iScansNegatively``), have to be put back in order.
        """
        lons = var.coords[lon_axis].values
        by_column = bool(var.attrs.get("GRIB_jPointsAreConsecutive"))
        from_east = bool(var.attrs.get("GRIB_iScansNegatively")) and lons.size > 1 and lons[0] < lons[-1]
        if not (by_column or from_east):
            return var
        data = var.data
        if by_column:
            *lead, rows, cols = var.shape
            data = data.reshape(*lead, cols, rows).swapaxes(-1, -2)
        if from_east:
            data = data[..., ::-1]
        return var.copy(data=data)
