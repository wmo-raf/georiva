"""Reading a Collection's Timeseries store (ADR 0058).

A **Timeseries store** is the time-chunked Icechunk copy a Collection on the
Full Zarr route keeps of its local COGs' values, on the zarr bucket. Its
layout, as ``georiva.timeseries_store.writer`` writes it:

- the root group's ``grid`` attribute: the north-up ``transform`` (six affine
  terms), ``crs``, ``height`` and ``width`` every array shares;
- ``reference_time`` and ``step``: the run and lead-time coordinates, int64
  seconds (since the epoch, and since the run);
- one float32 array per Variable, named by its slug, dimensioned
  ``reference_time × step × y × x``, row 0 north, NaN where there is no value.
  Its values are held as the COGs hold them — in the Variable's source unit —
  and converted as they are read, like every other read (ADR 0046 §11).

One chunk spans one run's steps, so a point series over a run is one chunk
read.

A Collection without runs is stored ``time × y × x`` instead (#909): its root
``layout`` attribute names the calendar ``period`` and the ``slots`` per
period; ``period`` is the int64 coordinate of the periods written (their
starts, epoch seconds), and ``time`` holds each slot's valid time (epoch
seconds, :data:`NO_TIME` for a slot the period does not fill). Period ``p``
is the slots ``p × slots`` up to ``(p + 1) × slots``: one time chunk. Such a
store's steps carry no ``reference_time``.

What is read is named by :class:`TimeseriesStoreStep`: the store at the
snapshot its record committed, an array, a run (or none) and a valid time. A
session opens each store once, at that snapshot, and reads each run's or
period's column of steps under a point once, however many of its steps were
asked for; an area series reads each run's or period's steps over the
polygon's cells once, and aggregates them by the cell rule a direct area read
uses (cells whose centres fall inside).

The repository is reached by :func:`repository` — the writer opens it there
too — over the zarr bucket's own storage: a folder for a local bucket, MinIO
otherwise.
"""

from __future__ import annotations

import math
import os
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime

import numpy as np
from affine import Affine

#: The root group attribute holding the grid every array shares.
GRID = "grid"
#: The run and lead-time coordinate arrays.
REFERENCE_TIME = "reference_time"
STEP = "step"
#: A store without runs: its ``layout`` attribute, its period and time coordinates,
#: and the time of a slot no step fills.
LAYOUT = "layout"
PERIOD = "period"
TIME = "time"
NO_TIME = np.iinfo(np.int64).min


class TimeseriesStoreUnreadable(ValueError):
    """The store could not answer a step it was asked for: it does not hold the
    run, the step or the array at the snapshot read, or cannot be opened."""


@dataclass(frozen=True)
class TimeseriesStoreStep:
    """One valid time of one run of one Variable, as a Timeseries store holds it;
    of a store without runs, ``reference_time`` is None.

    ``repo_path`` and ``snapshot_id`` are the store's record's: the store is read
    at the snapshot that committed the run. ``variable_id`` names the Variable
    whose unit the values are converted from.
    """

    repo_path: str
    snapshot_id: str
    array: str
    reference_time: datetime | None
    time: datetime
    variable_id: int | None = None

    @property
    def step_seconds(self) -> int:
        return int((self.time - self.reference_time).total_seconds())


def epoch_seconds(moment: datetime) -> int:
    return int(moment.timestamp())


def repository_storage(repo_path: str):
    """The Icechunk storage of the repository at ``repo_path`` on the zarr bucket."""
    import icechunk
    from django.conf import settings

    from georiva.core.storage import storage

    bucket = storage.zarr
    if bucket.is_local:
        return icechunk.local_filesystem_storage(os.path.join(bucket.storage.location, repo_path))
    return icechunk.s3_storage(
        bucket=bucket.bucket_name,
        prefix=repo_path,
        region=settings.AWS_S3_REGION_NAME,
        endpoint_url=settings.AWS_S3_ENDPOINT_URL,
        allow_http=True,
        access_key_id=settings.AWS_ACCESS_KEY_ID,
        secret_access_key=settings.AWS_SECRET_ACCESS_KEY,
        force_path_style=True,
    )


def repository(repo_path: str, *, create: bool = False):
    """The Timeseries store's repository at ``repo_path``; with ``create``, made if it is not there."""
    import icechunk

    storage = repository_storage(repo_path)
    return icechunk.Repository.open_or_create(storage) if create else icechunk.Repository.open(storage)


class _OpenSeriesStore:
    """One store, open read-only at one snapshot: its grid and coordinates, read once."""

    def __init__(self, repo_path: str, snapshot_id: str):
        import zarr

        try:
            session = repository(repo_path).readonly_session(snapshot_id=snapshot_id)
            self.group = zarr.open_group(session.store, mode="r")
            grid = dict(self.group.attrs[GRID])
            self.runs, self.steps, self.times, self.slots = {}, {}, {}, 0
            if PERIOD in self.group:
                self.slots = int(self.group.attrs[LAYOUT]["slots"])
                self.times = {int(t): i for i, t in enumerate(self.group[TIME][:]) if int(t) != NO_TIME}
            else:
                self.runs = {int(s): i for i, s in enumerate(self.group[REFERENCE_TIME][:])}
                self.steps = {int(s): i for i, s in enumerate(self.group[STEP][:])}
            self.transform = Affine(*grid["transform"][:6])
            self.crs = grid.get("crs") or "EPSG:4326"
            self.height, self.width = int(grid["height"]), int(grid["width"])
        except Exception as exc:
            raise TimeseriesStoreUnreadable(f"The timeseries store at {repo_path} cannot be read: {exc}") from exc
        self.repo_path = repo_path

    def cell(self, lon: float, lat: float) -> tuple[int, int] | None:
        """The ``(row, col)`` holding ``(lon, lat)``, or None outside the grid."""
        from .session import point_in_crs

        place = (lon, lat) if self.crs in ("EPSG:4326", "OGC:CRS84") else point_in_crs(lon, lat, self.crs)
        if place is None:
            return None
        col, row = ~self.transform * place
        row, col = math.floor(row), math.floor(col)
        if not (0 <= row < self.height and 0 <= col < self.width):
            return None
        return row, col

    def locate(self, step: TimeseriesStoreStep) -> tuple[tuple, int]:
        """Where ``step`` is held: the time chunk holding it — ``("run", index)``
        or ``("period", index)`` — and its position along that chunk's time."""
        if step.reference_time is None:
            index = self.times.get(epoch_seconds(step.time))
            if index is None:
                raise TimeseriesStoreUnreadable(f"The timeseries store holds no time {step.time}.")
            return ("period", index // self.slots), index % self.slots
        run = self.runs.get(epoch_seconds(step.reference_time))
        if run is None:
            raise TimeseriesStoreUnreadable(f"The timeseries store holds no run {step.reference_time}.")
        position = self.steps.get(step.step_seconds)
        if position is None:
            raise TimeseriesStoreUnreadable(
                f"The timeseries store holds no step {step.time - step.reference_time} "
                f"of the run {step.reference_time}."
            )
        return ("run", run), position

    def column(self, array: str, chunk: tuple, row: int, col: int) -> np.ndarray:
        """Every step of one time chunk (a run, or a period) at one cell: one chunk read."""
        if array not in self.group:
            raise TimeseriesStoreUnreadable(f"The timeseries store holds no {array!r}.")
        kind, index = chunk
        if kind == "period":
            times = slice(index * self.slots, (index + 1) * self.slots)
            return self._read(array, (times, row, col))
        return self._read(array, (index, slice(None), row, col))

    def block(self, array: str, chunk: tuple, col0: int, row0: int, cols: int, rows: int) -> np.ndarray:
        """Every step of one time chunk (a run, or a period) over a window of
        cells, ``step × y × x``: the chunks under the window, each read once."""
        if array not in self.group:
            raise TimeseriesStoreUnreadable(f"The timeseries store holds no {array!r}.")
        kind, index = chunk
        cells = (slice(row0, row0 + rows), slice(col0, col0 + cols))
        if kind == "period":
            times = slice(index * self.slots, (index + 1) * self.slots)
            return self._read(array, (times, *cells))
        return self._read(array, (index, slice(None), *cells))

    def _read(self, array: str, selection: tuple) -> np.ndarray:
        """``selection`` of ``array``, as float32. Whatever goes wrong reading its
        chunks is the store's to answer for, not the request's: it raises
        :class:`TimeseriesStoreUnreadable`, and the reader falls back to Direct read."""
        try:
            return np.asarray(self.group[array][selection], dtype=np.float32)
        except Exception as exc:
            raise TimeseriesStoreUnreadable(
                f"The timeseries store at {self.repo_path} cannot read {array!r}: {exc}"
            ) from exc


class OpenTimeseriesStores:
    """The Timeseries stores one values session has opened, each once, at its snapshot."""

    def __init__(self):
        self._open: dict[tuple[str, str], _OpenSeriesStore] = {}

    def close(self) -> None:
        self._open.clear()

    def _store(self, step: TimeseriesStoreStep) -> _OpenSeriesStore:
        key = (step.repo_path, step.snapshot_id)
        if key not in self._open:
            self._open[key] = _OpenSeriesStore(*key)
        return self._open[key]

    def points(self, steps: Sequence[TimeseriesStoreStep], lon: float, lat: float, convert: Callable) -> list[float]:
        """The value under ``(lon, lat)`` at each step, in the order given,
        converted by ``convert(step)``. Each run's column is read once."""
        columns: dict[tuple, np.ndarray | None] = {}
        answered = []
        for step in steps:
            store = self._store(step)
            chunk, index = store.locate(step)
            key = (step.repo_path, step.snapshot_id, step.array, chunk, step.variable_id)
            if key not in columns:
                cell = store.cell(lon, lat)
                column = None if cell is None else store.column(step.array, chunk, *cell)
                columns[key] = None if column is None else convert(step).array(column)
            column = columns[key]
            if column is None:
                answered.append(math.nan)
                continue
            answered.append(float(column[_held(step, chunk, index, column.shape[0])]))
        return answered

    def areas(
        self, steps: Sequence[TimeseriesStoreStep], geometry: dict, aggregation: str, convert: Callable
    ) -> list[float]:
        """``aggregation`` over the cells whose centres fall inside a WGS84 GeoJSON
        ``geometry``, at each step, in the order given, converted by
        ``convert(step)`` before aggregating — the cell rule of a direct area
        read. Each run's (or period's) steps over the polygon's cells are read once; NaN where
        no cell inside holds a value, or the polygon misses the grid."""
        from georiva.geoprocessing.window import cells_under

        from .session import Field, _aggregate, _cells_inside, shape_in_crs

        runs: dict[tuple, tuple | None] = {}
        answered = []
        for step in steps:
            store = self._store(step)
            chunk, index = store.locate(step)
            key = (step.repo_path, step.snapshot_id, step.array, chunk, step.variable_id)
            if key not in runs:
                placed = shape_in_crs(geometry, store.crs)
                if placed is None:
                    runs[key] = None
                    answered.append(math.nan)
                    continue
                shape, bounds = placed
                col0, row0, cols, rows = cells_under(store.transform, store.width, store.height, bounds)
                if cols == 0 or rows == 0:
                    runs[key] = None
                else:
                    block = convert(step).array(store.block(step.array, chunk, col0, row0, cols, rows))
                    window = Field(block[0], store.transform * Affine.translation(col0, row0), store.crs)
                    runs[key] = (block, _cells_inside(shape, window))
            if runs[key] is None:
                answered.append(math.nan)
                continue
            block, inside = runs[key]
            answered.append(_aggregate(block[_held(step, chunk, index, block.shape[0])], inside, aggregation))
        return answered


def _held(step: TimeseriesStoreStep, chunk: tuple, index: int, length: int) -> int:
    """``index``, the step's position in its chunk, once it is known to lie within the ``length`` read."""
    if index >= length:
        raise TimeseriesStoreUnreadable(f"The timeseries store holds no {step.time} in its chunk {chunk}.")
    return index
