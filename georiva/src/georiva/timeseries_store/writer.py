"""Writing a forecast Collection's Timeseries store (ADR 0058).

Only closed runs are written (ADR 0026), each whole, in one Icechunk commit for
every Variable, so a reader never sees part of a run. A run is read from its
local COGs through ``core.values``, in the source unit — the store holds values
as the COGs hold them, and a reader converts them as it reads (ADR 0046 §11).

The layout (grid attribute, ``reference_time`` and ``step`` coordinates, one
``reference_time × step × y × x`` array per Variable) is described where it is
read: ``core.values.timeseries_store``. The chunk is :func:`.layout.chunk_shape`
of the first run written, recorded on the store's record.

A run written again — a reopened run that closed at a higher revision — is
rewritten in place: its index on the run axis is kept, every one of its cells
replaced.

Only the Variables kept in the store (``Variable.in_timeseries_store``) are
written (#911). A build first drops the array of every Variable left out, in a
commit of its own, then backfills each kept Variable the store does not hold —
every committed run, one commit per run — and records it held only once the
last has landed, then writes the pending runs.

The record keeps, for each committed run, a fingerprint of its assets
(:func:`fingerprints`). A run whose assets change after it was written — a
step removed by retention, an item deleted — is pending again: rewritten from
the COGs it still has, or, when none is left, dropped (its cells emptied) in a
commit of its own; until then a reader reads it directly (#912).
"""

from __future__ import annotations

import logging
from itertools import groupby

import numpy as np
from django.utils import timezone

from georiva.core import values
from georiva.core.values.timeseries_store import (
    GRID,
    PERIOD,
    REFERENCE_TIME,
    STEP,
    TIME,
    epoch_seconds,
    repository,
)

from .layout import chunk_shape

logger = logging.getLogger(__name__)

#: The coordinate arrays — of a store by run, and of one by period (``periods``);
#: every other array in the store is a Variable's.
COORDINATES = (REFERENCE_TIME, STEP, PERIOD, TIME)


#: The fingerprint of no asset at all.
NO_ASSETS = "0@"


def fingerprints(collection, group, **filters) -> dict:
    """The fingerprint of ``collection``'s local COGs matching ``filters``, by
    ``group`` (an expression): how many, and when the newest last changed.

    Over every Variable's COGs, kept in the store or not, so keeping or leaving
    one out changes no fingerprint. A group without assets is absent: its
    fingerprint is :data:`NO_ASSETS`."""
    from django.db.models import Count, Max

    rows = (
        _local_cogs(collection, kept_only=False, **filters)
        .order_by()
        .annotate(group=group)
        .values("group")
        .annotate(count=Count("pk"), newest=Max("modified"))
    )
    return {row["group"]: f"{row['count']}@{row['newest'].isoformat()}" for row in rows}


def run_fingerprints(collection, reference_times) -> dict:
    """The fingerprint of each of ``reference_times``' runs' local COGs, by reference time."""
    from django.db.models import F

    return fingerprints(collection, F("item__reference_time"), item__reference_time__in=list(reference_times))


def _holds(store, run, committed: dict, current: dict) -> bool:
    """Whether the store holds ``run`` as it now is: at its revision, over the assets it now has."""
    reference_time = run.reference_time
    return committed.get(reference_time) == run.revision and store.committed_run_assets.get(
        reference_time.isoformat()
    ) == current.get(reference_time, NO_ASSETS)


def pending_runs(store) -> list:
    """The collection's closed runs the store does not hold as they now are, oldest first:
    not written, written at an earlier revision, or whose assets changed since —
    revised, or removed by retention or deletion (#912)."""
    from georiva.ingestion.models import RunIngestion

    committed = store.committed()
    closed = list(RunIngestion.closed(store.collection).order_by("reference_time"))
    current = run_fingerprints(store.collection, [run.reference_time for run in closed if run.reference_time in committed])
    return [run for run in closed if not _holds(store, run, committed, current)]


def answerable_runs(store, reference_times) -> set:
    """Of ``reference_times``, the runs a reader may take from the store: closed,
    and held at their current revision over the assets they now have. A run
    reopened (ADR 0026), or whose assets changed since it was written, is read
    directly until it is written again or dropped (#912)."""
    from georiva.ingestion.models import RunIngestion

    committed = store.committed()
    wanted = [reference_time for reference_time in reference_times if reference_time in committed]
    if not wanted:
        return set()
    closed = list(RunIngestion.closed(store.collection).filter(reference_time__in=wanted))
    current = run_fingerprints(store.collection, [run.reference_time for run in closed])
    return {run.reference_time for run in closed if _holds(store, run, committed, current)}


def kept_variables(collection) -> set[str]:
    """The slugs of ``collection``'s Variables kept in its store."""
    return set(collection.variables.filter(in_timeseries_store=True).values_list("slug", flat=True))


def _local_cogs(collection, *, kept_only: bool = True, **filters):
    from georiva.core.models import Asset
    from georiva.core.storage.asset_location import local_q

    if kept_only:
        filters["variable__in_timeseries_store"] = True
    return Asset.objects.filter(
        local_q(),
        variable__collection=collection,
        item__collection=collection,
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
    ended period), a kept Variable or a left-out one still to write or drop."""
    from . import periods

    kept = kept_variables(store.collection)
    if set(store.held_variables) != kept:
        return True
    if periods.keeps_periods(store.collection):
        return periods.needs_update(store)
    return bool(pending_runs(store))


def notice_revised_runs() -> int:
    """Mark stale every forecast Collection's store, on Full Zarr, that does not
    hold its closed runs as they now are; how many were marked.

    The sweep's safety net for a revision or a removal whose own dispatch was
    lost: deleting a run's assets dispatches the store's update (``signals``)."""
    from georiva.core.models import Collection

    from .models import TimeseriesStore

    marked = 0
    stores = TimeseriesStore.objects.filter(
        status=TimeseriesStore.Status.READY,  # only a READY store is marked stale; the others are rebuilt anyway
        collection__timeseries_route=Collection.TimeseriesRoute.FULL_ZARR,
        collection__is_forecast=True,
    ).select_related("collection")
    for store in stores:
        if needs_update(store):
            store.mark_stale()
            marked += 1
    return marked


def write_run(store, run) -> str | None:
    """Write ``run`` into the store in one commit, every kept Variable's, and record it committed.

    A run whose local COGs are all gone — retention or deletion removed them
    (#912) — is dropped: its cells are emptied in one commit, if the store held
    it. A run with no local COG is recorded committed all the same: there is
    nothing a reader would take from the store for it.

    Returns the snapshot committed, or None when nothing was."""
    # Fingerprinted before the assets are read: one that changes meanwhile is rewritten again.
    assets = run_fingerprints(store.collection, [run.reference_time]).get(run.reference_time, NO_ASSETS)
    rows = run_assets(store.collection, run.reference_time)
    if not rows:
        snapshot_id = _drop_run(store, run.reference_time)
        _record(store, run, snapshot_id=snapshot_id or store.committed_snapshot_id, assets=assets)
        return snapshot_id
    snapshot_id, chunk = _write(
        store, run.reference_time, rows, message=f"run {run.reference_time.isoformat()} revision {run.revision}"
    )
    _record(store, run, snapshot_id=snapshot_id, assets=assets, chunk=chunk)
    logger.info("Timeseries store %s: wrote run %s (revision %s)", store.repo_path, run.reference_time, run.revision)
    return snapshot_id


def _write(store, reference_time, rows, *, message: str, only: bool = False) -> tuple[str, tuple]:
    """Write ``rows`` (one run's assets) into the store in one commit; the snapshot and chunk.

    Every Variable array the rows do not write is emptied for the run (a
    Variable the run has no asset of holds nothing for it), unless ``only``:
    a backfill writes one Variable and leaves the others' cells alone."""
    import zarr

    steps = sorted({int((row.item.time - reference_time).total_seconds()) for row in rows})
    session = repository(store.repo_path, create=True).writable_session("main")
    root = zarr.open_group(session.store, mode="a")

    with values.session(in_unit=values.SOURCE_UNIT) as reading:
        chunk = None
        for variable, assets in groupby(rows, key=lambda row: row.variable):
            assets = list(assets)
            fields = [reading.field(asset) for asset in assets]
            height, width = _grid(root, fields[0])
            if chunk is None:
                chunk = tuple(store.chunk_shape) or chunk_shape(steps=len(steps), height=height, width=width)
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

    return session.commit(message), chunk


def _drop_run(store, reference_time) -> str | None:
    """Empty every cell the store holds for the run at ``reference_time``, in one
    commit; the snapshot, or None when the store does not hold the run."""
    import zarr

    if not store.committed_snapshot_id:
        return None
    session = repository(store.repo_path).writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    held = [int(value) for value in root[REFERENCE_TIME][:]] if REFERENCE_TIME in root else []
    if epoch_seconds(reference_time) not in held:
        return None
    index = held.index(epoch_seconds(reference_time))
    for name in _variable_arrays(root):
        root[name][index] = np.nan
    snapshot_id = session.commit(f"drop run {reference_time.isoformat()}")
    logger.info("Timeseries store %s: dropped run %s, whose assets are gone", store.repo_path, reference_time)
    return snapshot_id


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


def _record(store, run, *, snapshot_id: str, assets: str, chunk=None) -> None:
    """Record ``run`` committed at ``snapshot_id`` over assets fingerprinting as ``assets``, in the record and in memory."""
    key = run.reference_time.isoformat()
    fields = {
        "committed_runs": {**store.committed_runs, key: run.revision},
        "committed_run_assets": {**store.committed_run_assets, key: assets},
        "committed_snapshot_id": snapshot_id or "",
    }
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

    A Collection without runs is written by period instead (``periods``). A
    store whose Collection is back on Direct is blocked: nothing is written."""
    from georiva.core.build_discipline import BuildBlocked

    from . import periods

    reason = store.blocked_reason()
    if reason:
        raise BuildBlocked(reason)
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
