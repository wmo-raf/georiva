"""Writing a forecast Collection's Timeseries store (ADR 0058).

Only closed runs are written (ADR 0026), each whole, in one Icechunk commit for
every Variable, so a reader never sees part of a run. A run is read from its
local COGs through ``core.values``, in the source unit — the store holds values
as the COGs hold them, and a reader converts them as it reads (ADR 0046 §11).

The layout (grid attribute, ``reference_time`` and ``step`` coordinates, one
``reference_time × step × y × x`` array per Variable) is described where it is
read: ``core.values.timeseries_store``. The chunk is :func:`.layout.chunk_shape`
of the first run written, with the tile its Collection overrides (#915),
recorded on the store's record.

A change of that override — or, for a Collection without runs, of its period —
rewrites the store (:func:`rewrite_step`), one run or period per update task
like any other write (#910): on a ``rewrite`` branch of the repository, begun
at the committed snapshot. Readers keep the committed snapshot until the last
run or period has landed on the branch and ``main`` is moved to its tip.

A run written again — a reopened run that closed at a higher revision — is
rewritten in place: its index on the run axis is kept, every one of its cells
replaced.

Only the Variables kept in the store (``Variable.in_timeseries_store``) are
written (#911). A build first drops the array of every Variable left out, in a
commit of its own, then backfills each kept Variable the store does not hold —
every committed run, one commit per run — and records it held only once the
last has landed, then writes the pending runs.
"""

from __future__ import annotations

import logging
from itertools import groupby

import numpy as np
from django.utils import timezone

from georiva.core import values
from georiva.core.values.timeseries_store import (
    GRID,
    LAYOUT,
    PERIOD,
    REFERENCE_TIME,
    STEP,
    TIME,
    epoch_seconds,
    repository,
)

from .layout import ChunkOverrideInvalid, NoPeriod, chunk_shape, retiled

logger = logging.getLogger(__name__)

#: The coordinate arrays — of a store by run, and of one by period (``periods``);
#: every other array in the store is a Variable's.
COORDINATES = (REFERENCE_TIME, STEP, PERIOD, TIME)


def pending_runs(store) -> list:
    """The collection's closed runs the store does not hold at their current revision, oldest first."""
    from georiva.ingestion.models import RunIngestion

    committed = store.committed()
    return [
        run
        for run in RunIngestion.closed(store.collection).order_by("reference_time")
        if committed.get(run.reference_time) != run.revision
    ]


def kept_variables(collection) -> set[str]:
    """The slugs of ``collection``'s Variables kept in its store."""
    return set(collection.variables.filter(in_timeseries_store=True).values_list("slug", flat=True))


def _local_cogs(collection, **filters):
    from georiva.core.models import Asset
    from georiva.core.storage.asset_location import local_q

    return Asset.objects.filter(
        local_q(),
        variable__collection=collection,
        item__collection=collection,
        variable__in_timeseries_store=True,
        format=Asset.Format.COG,
        **filters,
    )


def run_assets(collection, reference_time, slugs=None) -> list:
    """The run's local COG assets, every kept Variable's (or only those in ``slugs``), by Variable then valid time."""
    assets = _local_cogs(collection, item__reference_time=reference_time)
    if slugs is not None:
        assets = assets.filter(variable__slug__in=list(slugs))
    return list(assets.select_related("item", "variable").order_by("variable__slug", "item__time"))


def needs_update(store) -> bool:
    """Whether the store has a closed run (or, for a Collection without runs, an
    ended period), a kept Variable or a left-out one still to write or drop, or a
    rewrite in another chunk to begin or carry on (#915)."""
    from . import periods

    kept = kept_variables(store.collection)
    if set(store.held_variables) != kept or needs_rewrite(store):
        return True
    if periods.keeps_periods(store.collection):
        return periods.needs_update(store)
    return bool(pending_runs(store))


def write_run(store, run) -> str | None:
    """Write ``run`` into the store in one commit, every kept Variable's, and record it committed.

    Returns the snapshot committed, or None when the run has no local COG to
    write (it is recorded committed all the same: there is nothing a reader
    would take from the store for it)."""
    rows = run_assets(store.collection, run.reference_time)
    if not rows:
        _record(store, run, snapshot_id=store.committed_snapshot_id)
        return None
    snapshot_id, chunk = _write(
        store, run.reference_time, rows, message=f"run {run.reference_time.isoformat()} revision {run.revision}"
    )
    _record(store, run, snapshot_id=snapshot_id, chunk=chunk)
    logger.info("Timeseries store %s: wrote run %s (revision %s)", store.repo_path, run.reference_time, run.revision)
    return snapshot_id


def _write(store, reference_time, rows, *, message: str, only: bool = False) -> tuple[str, tuple]:
    """Write ``rows`` (one run's assets) into the store in one commit; the snapshot and chunk.

    Every Variable array the rows do not write is emptied for the run (a
    Variable the run has no asset of holds nothing for it), unless ``only``:
    a backfill writes one Variable and leaves the others' cells alone."""
    import zarr

    session = repository(store.repo_path, create=True).writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    chunk = _write_run_into(root, store, reference_time, rows, chunk=tuple(store.chunk_shape) or None, only=only)
    return session.commit(message), chunk


def _write_run_into(root, store, reference_time, rows, *, chunk=None, only: bool = False) -> tuple[int, ...]:
    """Write one run's ``rows`` into the open store ``root``, uncommitted; the chunk used.

    ``chunk`` is the one the store's arrays have (or are to be made with);
    None, before the store's first write, chooses it (:func:`wanted_chunk`)."""
    steps = sorted({int((row.item.time - reference_time).total_seconds()) for row in rows})
    with values.session(in_unit=values.SOURCE_UNIT) as reading:
        run_index = None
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

    if not only:
        # A Variable the run has no asset of holds nothing for it, not what an earlier revision held.
        written = {variable.slug for variable, _ in groupby(rows, key=lambda row: row.variable)}
        for name in _variable_arrays(root):
            if name not in written:
                root[name][run_index] = np.nan
    return tuple(chunk)


# ---------------------------------------------------------------------------
# The chunk override (#915)
# ---------------------------------------------------------------------------

#: The repository branch a rewrite is written on; ``main`` is moved to its tip when it is done.
REWRITE_BRANCH = "rewrite"


def wanted_chunk(store, *, steps: int, height: int, width: int) -> tuple[int, ...]:
    """The chunk a store by run should have over a ``height × width`` grid: the
    one it was built with — or, before its first write, the one for a run of
    ``steps`` — with the tile its Collection overrides, or the automatic one.
    The chunk's time extent is never changed."""
    from .override import tile_of

    base = tuple(store.chunk_shape) or chunk_shape(steps=steps, height=height, width=width)
    return retiled(base, tile_of(store.collection), height=height, width=width)


def wanted_layout(store, *, height: int, width: int) -> tuple[str, tuple[int, ...]]:
    """The period (blank for a store by run) and chunk the store should have."""
    from . import periods

    if periods.keeps_periods(store.collection):
        layout = periods.wanted_layout(store.collection, height=height, width=width)
        return layout.period, tuple(layout.chunk)
    return "", wanted_chunk(store, steps=int(store.chunk_shape[1]), height=height, width=width)


def needs_rewrite(store) -> bool:
    """Whether the store is being rewritten, or holds what it has in a chunk (or
    period) other than the one it should have now."""
    if store.rewrite:
        return True
    if not store.chunk_shape:
        return False
    grid = grid_of(store)
    if grid is None:
        return False
    try:
        wanted = wanted_layout(store, height=grid[0], width=grid[1])
    except (NoPeriod, ChunkOverrideInvalid):
        return False  # nothing it could be rewritten in; the store's blocked reason says why
    return wanted != (store.period, tuple(store.chunk_shape))


def rewrite_step(store, facts, *, at_most: int | None = None) -> int:
    """Carry the store's rewrite on by ``at_most`` runs or periods (or all), and
    finish it once none is left; how many were written.

    A rewrite whose target is no longer the wanted layout (the override changed
    again) begins afresh. Begun, it is a branch from the committed snapshot with
    every Variable's array dropped; each run (or ended period) is then written
    there whole, in its own commit, from its COGs, in the new chunk. Done, ``main``
    moves to the branch's tip and the record to the new snapshot, chunk and
    period — what readers open from then on."""
    import zarr

    from . import periods

    height, width = grid_of(store)
    period, chunk = wanted_layout(store, height=height, width=width)
    target = {"period": period, "chunk": list(chunk)}
    repo = repository(store.repo_path)
    if {name: store.rewrite.get(name) for name in target} != target:
        _begin_rewrite(store, repo, target)

    by_period = periods.keeps_periods(store.collection)
    done = dict(store.rewrite["done"])
    if by_period:
        todo = [start for start in periods.ended_periods(store, period=period) if start.isoformat() not in done]
    else:
        todo = [run for run in _closed_runs(store) if done.get(run.reference_time.isoformat()) != run.revision]
    batch = todo[:at_most]
    facts.expect("rewrite")
    facts.phase("rewrite", total=len(batch))
    for each in batch:
        label = each.isoformat() if by_period else each.reference_time.isoformat()
        facts.advance(0, label=label)
        session = repo.writable_session(REWRITE_BRANCH)
        root = zarr.open_group(session.store, mode="a")
        if by_period:
            every = periods.period_assets(store.collection, each, period).select_related("item", "variable")
            rows = list(every.order_by("variable__slug", "item__time"))
            if rows:
                periods._write_period_into(root, store, each, rows, every, period=period, chunk=chunk)
            done[label] = periods.fingerprint(rows)
        else:
            rows = run_assets(store.collection, each.reference_time)
            if rows:
                _write_run_into(root, store, each.reference_time, rows, chunk=chunk)
            done[label] = each.revision
        if rows:
            session.commit(f"rewrite: {label}")
        _update(store, {"rewrite": {**store.rewrite, "done": done}})
        facts.advance()
    if len(todo) <= len(batch):
        _finish_rewrite(store, repo)
    return len(batch)


def _closed_runs(store) -> list:
    from georiva.ingestion.models import RunIngestion

    return list(RunIngestion.closed(store.collection).order_by("reference_time"))


def _begin_rewrite(store, repo, target: dict) -> None:
    """Branch from the committed snapshot and drop every array but the run coordinates."""
    import zarr

    if REWRITE_BRANCH in repo.list_branches():
        repo.delete_branch(REWRITE_BRANCH)
    repo.create_branch(REWRITE_BRANCH, store.committed_snapshot_id)
    session = repo.writable_session(REWRITE_BRANCH)
    root = zarr.open_group(session.store, mode="a")
    for name in list(root.array_keys()):
        if name not in (REFERENCE_TIME, STEP):
            del root[name]
    if LAYOUT in root.attrs:
        del root.attrs[LAYOUT]
    session.commit(f"begin a rewrite in chunk {target['chunk']}")
    _update(store, {"rewrite": {**target, "kept": sorted(kept_variables(store.collection)), "done": {}}})
    logger.info("Timeseries store %s: rewriting in chunk %s", store.repo_path, target["chunk"])


def _finish_rewrite(store, repo) -> None:
    """Move ``main`` to the rewrite's tip, and the record with it."""
    from . import periods

    rewrite = store.rewrite
    tip = repo.lookup_branch(REWRITE_BRANCH)
    repo.reset_branch("main", tip)
    repo.delete_branch(REWRITE_BRANCH)
    fields = {
        "committed_snapshot_id": tip,
        "chunk_shape": list(rewrite["chunk"]),
        "held_variables": sorted(set(rewrite["kept"]) & kept_variables(store.collection)),
        "rewrite": {},
        "last_commit_at": timezone.now(),
    }
    if periods.keeps_periods(store.collection):
        fields.update(period=rewrite["period"], committed_periods=dict(rewrite["done"]))
    else:
        fields["committed_runs"] = dict(rewrite["done"])
    _update(store, fields)
    logger.info("Timeseries store %s: rewritten in chunk %s", store.repo_path, rewrite["chunk"])


def drop_left_out(store) -> str | None:
    """Drop the array of every Variable left out of the store, in one commit; the snapshot, or None if none was."""
    import zarr

    kept = kept_variables(store.collection)
    held = [slug for slug in store.held_variables if slug in kept]
    snapshot_id = None
    if store.committed_snapshot_id:
        session = repository(store.repo_path).writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        dropped = [name for name in _variable_arrays(root) if name not in kept]
        for name in dropped:
            del root[name]
        if dropped:
            snapshot_id = session.commit(f"drop {', '.join(sorted(dropped))}")
            logger.info("Timeseries store %s: dropped %s", store.repo_path, ", ".join(sorted(dropped)))
    fields = {"held_variables": held}
    if snapshot_id:
        fields["committed_snapshot_id"] = snapshot_id
    _update(store, fields)
    return snapshot_id


def backfill(store, slug: str) -> int:
    """Write kept Variable ``slug`` for every run the store has committed, then record it held; commits made.

    One commit per run that has a local COG of it; until the last has landed
    the Variable is not held, so a reader reads it directly."""
    committed = store.committed()
    with_assets = sorted(
        set(
            _local_cogs(store.collection, variable__slug=slug, item__reference_time__in=list(committed))
            .values_list("item__reference_time", flat=True)
            .distinct()
        )
    )
    commits = 0
    for reference_time in with_assets:
        rows = run_assets(store.collection, reference_time, slugs=[slug])
        snapshot_id, chunk = _write(
            store, reference_time, rows, message=f"backfill {slug} run {reference_time.isoformat()}", only=True
        )
        _update(store, {"committed_snapshot_id": snapshot_id, "chunk_shape": list(chunk)})
        commits += 1
    _update(store, {"held_variables": sorted({*store.held_variables, slug})})
    if commits:
        logger.info("Timeseries store %s: backfilled %s over %d run(s)", store.repo_path, slug, commits)
    return commits


def _update(store, fields: dict) -> None:
    """Save ``fields`` on the store's record, and in memory."""
    type(store).objects.filter(pk=store.pk).update(**fields)
    for name, value in fields.items():
        setattr(store, name, value)


def _record(store, run, *, snapshot_id: str, chunk=None) -> None:
    """Record ``run`` committed at ``snapshot_id``, in the record and in memory."""
    committed = dict(store.committed_runs)
    committed[run.reference_time.isoformat()] = run.revision
    fields = {"committed_runs": committed, "committed_snapshot_id": snapshot_id or ""}
    if chunk is not None:
        fields.update(chunk_shape=list(chunk), last_commit_at=timezone.now())
    _update(store, fields)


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


def bring_up_to_date(store, facts, *, at_most: int | None = None) -> int:
    """Drop every left-out Variable's array, backfill every kept Variable the store
    does not hold, then write the closed runs the store does not hold at their
    revision, oldest first — ``at_most`` of them, or all; how many runs were written.

    A store whose chunk is no longer the one it should have is rewritten first
    (:func:`rewrite_step`), and nothing else is written until that is done.
    A Collection without runs is written by period instead (``periods``). A
    store whose Collection is back on Direct is blocked: nothing is written."""
    from georiva.core.build_discipline import BuildBlocked

    from . import periods

    reason = store.blocked_reason()
    if reason:
        raise BuildBlocked(reason)
    if needs_rewrite(store):
        return rewrite_step(store, facts, at_most=at_most)
    if periods.keeps_periods(store.collection):
        return periods.bring_up_to_date(store, facts, at_most=at_most)
    drop_left_out(store)
    for slug in sorted(kept_variables(store.collection) - set(store.held_variables)):
        backfill(store, slug)
    runs = pending_runs(store)[:at_most]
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


def collect_garbage(store, older_than) -> None:
    """Expire the store's snapshots written before ``older_than`` and delete the
    objects no snapshot left references: the chunks a rewritten run left behind.

    The main branch's tip — the snapshot readers open — is never expired.
    ``older_than`` must be earlier than any read or write still running against
    the store, which is what the history (``GEORIVA_TIMESERIES_STORE_SNAPSHOT_RETENTION_DAYS``)
    is for.
    """
    repo = repository(store.repo_path)
    expired = repo.expire_snapshots(older_than)
    summary = repo.garbage_collect(older_than)
    logger.info(
        "Timeseries store %s: expired %d snapshot(s), deleted %d chunk(s) (%d bytes)",
        store.repo_path,
        len(expired),
        summary.chunks_deleted,
        summary.bytes_deleted,
    )
