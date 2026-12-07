"""Writing a forecast Collection's Timeseries store (ADR 0058).

Only closed runs are written (ADR 0026), each whole, in one Icechunk commit for
every Variable, so a reader never sees part of a run. A run is read from its
local COGs through ``core.values``, in the source unit — the store holds values
as the COGs hold them, and a reader converts them as it reads (ADR 0046 §11).

The layout (grid attribute, ``reference_time`` and ``step`` coordinates, one
``reference_time × step × y × x`` array per Variable) is described where it is
read: ``core.values.timeseries_store``. The chunk is :func:`.layout.chunk_shape`
of the first run written, with the tile its Collection overrides (#915),
recorded on the store's record. A change of that override rewrites the whole
store in one commit (:func:`rewrite`).

A run written again — a reopened run that closed at a higher revision — is
rewritten in place: its index on the run axis is kept, every one of its cells
replaced.
"""

from __future__ import annotations

import logging
from itertools import groupby

import numpy as np
from django.utils import timezone

from georiva.core import values
from georiva.core.values.timeseries_store import GRID, REFERENCE_TIME, STEP, epoch_seconds, repository

from .layout import chunk_shape, retiled

logger = logging.getLogger(__name__)

#: The coordinate arrays; every other array in the store is a Variable's.
COORDINATES = (REFERENCE_TIME, STEP)


def pending_runs(store) -> list:
    """The collection's closed runs the store does not hold at their current revision, oldest first."""
    from georiva.ingestion.models import RunIngestion

    committed = store.committed()
    return [
        run
        for run in RunIngestion.closed(store.collection).order_by("reference_time")
        if committed.get(run.reference_time) != run.revision
    ]


def run_assets(collection, reference_time) -> list:
    """The run's local COG assets, every Variable's, by Variable then valid time."""
    from georiva.core.models import Asset
    from georiva.core.storage.asset_location import local_q

    return list(
        Asset.objects.filter(
            local_q(),
            variable__collection=collection,
            item__collection=collection,
            item__reference_time=reference_time,
            format=Asset.Format.COG,
        )
        .select_related("item", "variable")
        .order_by("variable__slug", "item__time")
    )


def write_run(store, run) -> str | None:
    """Write ``run`` into the store in one commit, and record it committed.

    Returns the snapshot committed, or None when the run has no local COG to
    write (it is recorded committed all the same: there is nothing a reader
    would take from the store for it)."""
    import zarr

    rows = run_assets(store.collection, run.reference_time)
    if not rows:
        _record(store, run, snapshot_id=store.committed_snapshot_id)
        return None

    session = repository(store.repo_path, create=True).writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    chunk = _write_run_into(root, store, run, rows, chunk=tuple(store.chunk_shape) or None)
    snapshot_id = session.commit(f"run {run.reference_time.isoformat()} revision {run.revision}")
    _record(store, run, snapshot_id=snapshot_id, chunk=chunk)
    logger.info("Timeseries store %s: wrote run %s (revision %s)", store.repo_path, run.reference_time, run.revision)
    return snapshot_id


def wanted_chunk(store, *, steps: int, height: int, width: int) -> tuple[int, ...]:
    """The chunk the store should have over a ``height × width`` grid: the one
    it was built with — or, before its first write, the one for a run of
    ``steps`` — with the tile its Collection overrides, or the automatic one (#915).
    The chunk's time extent is never changed."""
    from .override import tile_of

    base = tuple(store.chunk_shape) or chunk_shape(steps=steps, height=height, width=width)
    return retiled(base, tile_of(store.collection), height=height, width=width)


def needs_rewrite(store) -> bool:
    """Whether the store holds runs in a chunk other than the one it should have (#915)."""
    if not store.chunk_shape:
        return False
    grid = grid_of(store)
    if grid is None:
        return False
    wanted = wanted_chunk(store, steps=store.chunk_shape[1], height=grid[0], width=grid[1])
    return wanted != tuple(store.chunk_shape)


def rewrite(store, facts=None) -> str:
    """Rewrite the whole store in the chunk it should have, in one commit (#915).

    Every Variable's array is made again with the new chunk and every closed
    run written into it, from its COGs, at its current revision. Readers keep
    the snapshot the record names until the commit lands and the record moves
    to it; a rewrite that fails leaves both as they were."""
    import zarr

    from georiva.ingestion.models import RunIngestion

    runs = list(RunIngestion.closed(store.collection).order_by("reference_time"))
    session = repository(store.repo_path, create=True).writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    height, width = int(root.attrs[GRID]["height"]), int(root.attrs[GRID]["width"])
    chunk = wanted_chunk(store, steps=store.chunk_shape[1], height=height, width=width)
    for name in _variable_arrays(root):
        del root[name]
    if facts is not None:
        facts.expect("rewrite")
        facts.phase("rewrite", total=len(runs))
    for run in runs:
        if facts is not None:
            facts.advance(0, label=run.reference_time.isoformat())
        rows = run_assets(store.collection, run.reference_time)
        if rows:
            _write_run_into(root, store, run, rows, chunk=chunk)
        if facts is not None:
            facts.advance()
    snapshot_id = session.commit(f"rewrite in chunk {list(chunk)}")
    fields = {
        "committed_runs": {run.reference_time.isoformat(): run.revision for run in runs},
        "committed_snapshot_id": snapshot_id,
        "chunk_shape": list(chunk),
        "last_commit_at": timezone.now(),
    }
    type(store).objects.filter(pk=store.pk).update(**fields)
    for name, value in fields.items():
        setattr(store, name, value)
    logger.info("Timeseries store %s: rewrote %d run(s) in chunk %s", store.repo_path, len(runs), chunk)
    return snapshot_id


def _write_run_into(root, store, run, rows, *, chunk=None) -> tuple[int, ...]:
    """Write ``run``'s ``rows`` into the open store ``root``, uncommitted; the chunk used.

    ``chunk`` is the one the store's arrays have (or are to be made with);
    None, before the store's first write, chooses it."""
    reference_time = run.reference_time
    steps = sorted({int((row.item.time - reference_time).total_seconds()) for row in rows})
    with values.session(in_unit=values.SOURCE_UNIT) as reading:
        run_index = step_index = None
        for variable, assets in groupby(rows, key=lambda row: row.variable):
            assets = list(assets)
            fields = [reading.field(asset) for asset in assets]
            height, width = _grid(root, fields[0])
            if run_index is None:
                if chunk is None:
                    chunk = wanted_chunk(store, steps=len(steps), height=height, width=width)
                run_index = _coordinate(root, REFERENCE_TIME, [epoch_seconds(reference_time)])[
                    epoch_seconds(reference_time)
                ]
                step_index = _coordinate(root, STEP, steps)
                _fit_arrays(root)
            block = np.full((root[STEP].shape[0], height, width), np.nan, dtype=np.float32)
            for asset, field in zip(assets, fields, strict=True):
                if field.data.shape != (height, width):
                    raise ValueError(
                        f"{asset.href} is {field.data.shape[0]}×{field.data.shape[1]} cells; the store's grid is "
                        f"{height}×{width}."
                    )
                block[step_index[int((asset.item.time - reference_time).total_seconds())]] = field.data
            array = _array(root, variable.slug, chunk)
            array[run_index] = block

    # A Variable the run has no asset of holds nothing for it, not what an earlier revision held.
    written = {variable.slug for variable, _ in groupby(rows, key=lambda row: row.variable)}
    for name in _variable_arrays(root):
        if name not in written:
            root[name][run_index] = np.nan
    return tuple(chunk)


def _record(store, run, *, snapshot_id: str, chunk=None) -> None:
    """Record ``run`` committed at ``snapshot_id``, in the record and in memory."""
    committed = dict(store.committed_runs)
    committed[run.reference_time.isoformat()] = run.revision
    fields = {"committed_runs": committed, "committed_snapshot_id": snapshot_id or ""}
    if chunk is not None:
        fields.update(chunk_shape=list(chunk), last_commit_at=timezone.now())
    type(store).objects.filter(pk=store.pk).update(**fields)
    for name, value in fields.items():
        setattr(store, name, value)


def _grid(root, field) -> tuple[int, int]:
    """The store's grid, set from ``field`` by the first write."""
    if GRID not in root.attrs:
        root.attrs[GRID] = {
            "transform": list(field.transform)[:6],
            "crs": field.crs,
            "height": field.height,
            "width": field.width,
        }
    grid = root.attrs[GRID]
    return int(grid["height"]), int(grid["width"])


def _coordinate(root, name: str, wanted: list[int]) -> dict[int, int]:
    """The index of each value on coordinate ``name``, appending those it lacks."""
    if name not in root:
        root.create_array(name, shape=(0,), chunks=(4096,), dtype="int64", dimension_names=[name])
    array = root[name]
    held = [int(value) for value in array[:]]
    missing = [value for value in wanted if value not in held]
    if missing:
        array.resize((len(held) + len(missing),))
        array[len(held) :] = missing
        held += missing
    return {value: index for index, value in enumerate(held)}


def _variable_arrays(root) -> list[str]:
    return [name for name in root.array_keys() if name not in COORDINATES]


def _shape(root) -> tuple[int, int, int, int]:
    grid = root.attrs[GRID]
    return (root[REFERENCE_TIME].shape[0], root[STEP].shape[0], int(grid["height"]), int(grid["width"]))


def _fit_arrays(root) -> None:
    """Grow every Variable's array to the run and step axes as they now stand."""
    shape = _shape(root)
    for name in _variable_arrays(root):
        if root[name].shape != shape:
            root[name].resize(shape)


def _array(root, name: str, chunk):
    """The Variable's array, made with ``chunk`` if the store has none yet."""
    from zarr.codecs import ZstdCodec

    if name not in root:
        root.create_array(
            name,
            shape=_shape(root),
            chunks=tuple(chunk),
            dtype="float32",
            fill_value=np.nan,
            compressors=[ZstdCodec(level=3)],
            dimension_names=[REFERENCE_TIME, STEP, "y", "x"],
        )
    return root[name]


def grid_of(store) -> tuple[int, int] | None:
    """The ``(height, width)`` of the grid the store holds, or None before its first commit."""
    import zarr

    if not store.committed_snapshot_id:
        return None
    try:
        session = repository(store.repo_path).readonly_session(snapshot_id=store.committed_snapshot_id)
        grid = zarr.open_group(session.store, mode="r").attrs[GRID]
    except Exception:
        logger.warning("Timeseries store %s: could not read its grid", store.repo_path, exc_info=True)
        return None
    return int(grid["height"]), int(grid["width"])


def repo_size(store) -> int:
    """The bytes the store's repository takes on the zarr bucket."""
    from georiva.core.storage import storage

    try:
        return sum(entry.get("size") or 0 for entry in storage.zarr.list_files(store.repo_path, recursive=True))
    except Exception:
        logger.warning("Timeseries store %s: could not measure its size", store.repo_path, exc_info=True)
        return 0


def out_of_date(store) -> bool:
    """Whether the store has closed runs to write, or must be rewritten in another chunk."""
    return bool(pending_runs(store)) or needs_rewrite(store)


def bring_up_to_date(store, facts) -> int:
    """Rewrite the store if its chunk is no longer the one it should have (#915),
    then write every closed run it does not hold at its revision; how many runs were written."""
    if needs_rewrite(store):
        rewrite(store, facts)
    runs = pending_runs(store)
    facts.expect("runs")
    facts.phase("runs", total=len(runs))
    written = 0
    for run in runs:
        facts.advance(0, label=run.reference_time.isoformat())
        if write_run(store, run) is not None:
            written += 1
        facts["runs_written"] = written
        facts["snapshot_id"] = store.committed_snapshot_id
        facts.advance()
    return written
