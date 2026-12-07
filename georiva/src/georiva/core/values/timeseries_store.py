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
read. What is read is named by :class:`TimeseriesStoreStep`: the store at the
snapshot its record committed, an array, a run and a valid time. A session
opens each store once, at that snapshot, and reads each run's column of steps
under a point once, however many of its steps were asked for; an area series
reads each run's steps over the polygon's cells once, and aggregates them by
the cell rule a direct area read uses (cells whose centres fall inside).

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


class TimeseriesStoreUnreadable(ValueError):
    """The store could not answer a step it was asked for: it does not hold the
    run, the step or the array at the snapshot read, or cannot be opened."""


@dataclass(frozen=True)
class TimeseriesStoreStep:
    """One valid time of one run of one Variable, as a Timeseries store holds it.

    ``repo_path`` and ``snapshot_id`` are the store's record's: the store is read
    at the snapshot that committed the run. ``variable_id`` names the Variable
    whose unit the values are converted from.
    """

    repo_path: str
    snapshot_id: str
    array: str
    reference_time: datetime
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
            self.runs = {int(s): i for i, s in enumerate(self.group[REFERENCE_TIME][:])}
            self.steps = {int(s): i for i, s in enumerate(self.group[STEP][:])}
        except Exception as exc:
            raise TimeseriesStoreUnreadable(f"The timeseries store at {repo_path} cannot be read: {exc}") from exc
        self.transform = Affine(*grid["transform"][:6])
        self.crs = grid.get("crs") or "EPSG:4326"
        self.height, self.width = int(grid["height"]), int(grid["width"])

    def cell(self, lon: float, lat: float) -> tuple[int, int] | None:
        """The ``(row, col)`` holding ``(lon, lat)``, or None outside the grid."""
        x, y = lon, lat
        if self.crs not in ("EPSG:4326", "OGC:CRS84"):
            from rasterio.warp import transform

            xs, ys = transform("EPSG:4326", self.crs, [lon], [lat])
            x, y = xs[0], ys[0]
        col, row = ~self.transform * (x, y)
        row, col = math.floor(row), math.floor(col)
        if not (0 <= row < self.height and 0 <= col < self.width):
            return None
        return row, col

    def column(self, array: str, reference_time: datetime, row: int, col: int) -> np.ndarray:
        """Every step of one run at one cell: one chunk read."""
        run = self.runs.get(epoch_seconds(reference_time))
        if run is None or array not in self.group:
            raise TimeseriesStoreUnreadable(f"The timeseries store holds no {array!r} for the run {reference_time}.")
        return np.asarray(self.group[array][run, :, row, col], dtype=np.float32)

    def block(self, array: str, reference_time: datetime, col0: int, row0: int, cols: int, rows: int) -> np.ndarray:
        """Every step of one run over a window of cells, ``step × y × x``: the
        chunks under the window, each read once."""
        run = self.runs.get(epoch_seconds(reference_time))
        if run is None or array not in self.group:
            raise TimeseriesStoreUnreadable(f"The timeseries store holds no {array!r} for the run {reference_time}.")
        return np.asarray(self.group[array][run, :, row0 : row0 + rows, col0 : col0 + cols], dtype=np.float32)

    def step_index(self, step: TimeseriesStoreStep, held: int) -> int:
        """Where ``step``'s lead time sits on the step axis of a run ``held`` steps long."""
        index = self.steps.get(step.step_seconds)
        if index is None or index >= held:
            raise TimeseriesStoreUnreadable(
                f"The timeseries store holds no step {step.time - step.reference_time} "
                f"of the run {step.reference_time}."
            )
        return index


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
            key = (step.repo_path, step.snapshot_id, step.array, step.reference_time, step.variable_id)
            if key not in columns:
                cell = store.cell(lon, lat)
                column = None if cell is None else store.column(step.array, step.reference_time, *cell)
                columns[key] = None if column is None else convert(step).array(column)
            column = columns[key]
            if column is None:
                answered.append(math.nan)
                continue
            answered.append(float(column[store.step_index(step, column.shape[0])]))
        return answered

    def areas(
        self, steps: Sequence[TimeseriesStoreStep], geometry: dict, aggregation: str, convert: Callable
    ) -> list[float]:
        """``aggregation`` over the cells whose centres fall inside a WGS84 GeoJSON
        ``geometry``, at each step, in the order given, converted by
        ``convert(step)`` before aggregating — the cell rule of a direct area
        read. Each run's steps over the polygon's cells are read once; NaN where
        no cell inside holds a value, or the polygon misses the grid."""
        from rasterio.features import bounds as geometry_bounds

        from georiva.geoprocessing.window import cells_under
        from georiva.geoprocessing.zonal import reproject_geometry

        from .session import Field, _aggregate, _cells_inside

        runs: dict[tuple, tuple | None] = {}
        answered = []
        for step in steps:
            store = self._store(step)
            key = (step.repo_path, step.snapshot_id, step.array, step.reference_time, step.variable_id)
            if key not in runs:
                shape = reproject_geometry(geometry, store.crs)
                col0, row0, cols, rows = cells_under(store.transform, store.width, store.height, geometry_bounds(shape))
                if cols == 0 or rows == 0:
                    runs[key] = None
                else:
                    block = convert(step).array(store.block(step.array, step.reference_time, col0, row0, cols, rows))
                    window = Field(block[0], store.transform * Affine.translation(col0, row0), store.crs)
                    runs[key] = (block, _cells_inside(shape, window))
            if runs[key] is None:
                answered.append(math.nan)
                continue
            block, inside = runs[key]
            answered.append(_aggregate(block[store.step_index(step, block.shape[0])], inside, aggregation))
        return answered
