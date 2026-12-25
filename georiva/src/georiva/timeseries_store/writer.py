"""Writing a forecast Collection's Timeseries store (ADR 0058).

Only closed runs are written (ADR 0026), each whole, in one Icechunk commit for
every Variable, so a reader never sees part of a run. A run is read from its
local COGs through ``core.values``, in the source unit — the store holds values
as the COGs hold them, and a reader converts them as it reads (ADR 0046 §11).

The layout (grid attribute, ``reference_time`` and ``step`` coordinates, one
``reference_time × step × y × x`` array per Variable) is described where it is
read: ``core.values.timeseries_store``. The chunk is :func:`.layout.chunk_shape`
over every step the closed runs have when it is first written, in order, with
the tile its Collection overrides (#915), recorded on the store's record. A
later run bringing a step the store does not hold widens it: the store is
rewritten (:func:`rewrite_step`) with every step, so one chunk still holds one
run whole.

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

The record keeps, for each committed run, a fingerprint of its assets
(:func:`fingerprints`). A run whose assets change after it was written — a
step removed by retention, an item deleted — is pending again: rewritten from
the COGs it still has, or, when none is left, dropped (its cells emptied) in a
commit of its own; until then a reader reads it directly (#912).

A store holds one grid. A run on another is left out, and so is one with a file that cannot be read, until it can
be; the others are written: ``refusals``.
"""

from __future__ import annotations

import logging
from functools import partial
from itertools import groupby

import numpy as np
from django.utils import timezone
from django.utils.dateparse import parse_datetime

from georiva.core import values
from georiva.core.values.timeseries_store import GRID, LAYOUT, REFERENCE_TIME, STEP, epoch_seconds, repository

from . import periods, refusals
from .layout import ChunkOverrideInvalid, NoPeriod, chunk_shape, retiled
from .shared import (
    NO_ASSETS,
    PASSED_OVER,
    backfill_missing,
    coordinate,
    drop_left_out,
    fingerprints,
    forget_failure,
    judged_over,
    kept_variables,
    let_go_of_grid,
    local_cogs,
    no_beat,
    note_failure,
    noted_starts,
    read_field,
    refuse,
    refuse_variable,
    refused_variables,
    require_grid,
    update,
    variable_array,
    variable_arrays,
    write_tiles,
    written_variables,
)
from .shared import grid as set_grid

logger = logging.getLogger(__name__)


def blocked_reason(collection) -> str | None:
    """Why ``collection``'s store cannot be written by run, or None.

    A run is written once it has closed, and only ingestion and harvest record
    runs (``RunIngestion``): a derived product's forecast has none to close."""
    if collection.is_forecast and collection.derived_by:
        return (
            "A derived product's forecast collection cannot have a timeseries store: GeoRiva does not record when "
            "each of its runs is complete. Its timeseries are read directly from its files."
        )
    if collection.is_forecast and _made_by_a_product_since_deleted(collection):
        return (
            "This collection's forecasts were made by a derived product that has been deleted: GeoRiva did not record "
            "when each of their runs was complete, so they cannot be kept in a timeseries store. Its timeseries are "
            "read directly from its files. A store is kept once a feed brings it runs."
        )
    return None


def _made_by_a_product_since_deleted(collection) -> bool:
    """Whether the forecast ``collection`` has items of a derived product and no run of a feed's.

    Its outputs kept, the product leaves no mark on the collection itself, but its items say what made them. The
    newest is asked: a feed's, whose run is not recorded yet, says a run is on its way."""
    from georiva.core.models import Item
    from georiva.ingestion.models import RunIngestion

    if RunIngestion.objects.filter(collection=collection).exists():
        return False
    properties = Item.objects.filter(collection=collection).order_by("-time").values_list("properties", flat=True)
    return "derivation" in (properties.first() or {})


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
    written = [run.reference_time for run in closed if run.reference_time in committed]
    current = run_fingerprints(store.collection, written)
    return [run for run in closed if not _holds(store, run, committed, current)]


def gone_runs(store) -> list:
    """The runs the store holds that are no longer there at all, oldest first: an admin deleted their items, and the
    run's row went with them (``RunIngestion.items_deleted``)."""
    from georiva.ingestion.models import RunIngestion

    committed = store.committed()
    there = RunIngestion.objects.filter(collection=store.collection, reference_time__in=list(committed))
    return sorted(set(committed) - set(there.values_list("reference_time", flat=True)))


def standings(store) -> tuple[list, dict, set]:
    """The store's closed runs as they now are, by reference time: those pending, those refused among them (why, by
    reference time), and those it holds. A run held with nothing in it says nothing of the grid, and is in none."""
    pending = {run.reference_time for run in pending_runs(store)}
    empty = {parse_datetime(stamp) for stamp, over in store.committed_run_assets.items() if over == NO_ASSETS}
    return sorted(pending), refused_runs(store), set(store.committed()) - pending - empty


def refused_runs(store) -> dict:
    """The runs refused over what they are now, by reference time: why."""
    return refusals.standing(store.refused.get("at", {}), judged_over(store, _noted_states(store)))


def failing_runs(store) -> dict:
    """The runs that could not be written over what they are now, by reference time (``refusals.Failure``)."""
    entries = store.refused.get(refusals.FAILING, {})
    return refusals.still_failing(entries, judged_over(store, _noted_states(store))) if entries else {}


def _noted_states(store, *also) -> dict:
    """What each refused or failing run (and ``also``) was judged over, as it is now: its revision and its assets."""
    from georiva.ingestion.models import RunIngestion

    wanted = {*also, *noted_starts(store)}
    if not wanted:
        return {}
    closed = list(RunIngestion.closed(store.collection).filter(reference_time__in=wanted))
    current = run_fingerprints(store.collection, [run.reference_time for run in closed])
    return {run.reference_time: f"{run.revision} {current.get(run.reference_time, NO_ASSETS)}" for run in closed}


def refuse_run(store, reference_time, *, held, why: str) -> None:
    """Leave the run out of the store, being on another grid (``refusals``)."""
    refuse(store, reference_time, states=_noted_states(store, reference_time), held=held, why=why)


def note_failing_run(store, reference_time, why: str) -> None:
    """Leave the run for later: it could not be written (``refusals``)."""
    note_failure(store, reference_time, states=_noted_states(store, reference_time), why=why)


def next_run(store):
    """The closed run to write next, or None when nothing is left to write now but what is refused or waits to be
    tried again."""
    from georiva.ingestion.models import RunIngestion

    at = refusals.next_in_turn(*standings(store), failing_runs(store))
    return None if at is None else RunIngestion.closed(store.collection).get(reference_time=at)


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


def run_assets(store, reference_time, slugs=None) -> list:
    """The run's local COG assets the store writes, by Variable then valid time: every kept Variable's (or only those
    in ``slugs``), less those it had to refuse."""
    assets = local_cogs(store.collection, leaving_out=refused_variables(store), item__reference_time=reference_time)
    if slugs is not None:
        assets = assets.filter(variable__slug__in=list(slugs))
    return list(assets.select_related("item", "variable").order_by("variable__slug", "item__time"))


def needs_update(store) -> bool:
    """Whether the store has a closed run (or, for a Collection without runs, an
    ended period), a kept Variable or a left-out one still to write or drop, a
    run that is gone to forget, or a rewrite in another chunk to begin or carry
    on (#915)."""
    if periods.keeps_periods(store.collection) and not store.committed_snapshot_id:
        return periods.needs_update(store)  # no Variable is held before its first period is
    if set(store.held_variables) != written_variables(store) or needs_rewrite(store):
        return True
    if periods.keeps_periods(store.collection):
        return periods.needs_update(store)
    return next_run(store) is not None or bool(gone_runs(store))


def notice_revised_runs() -> int:
    """Mark stale every forecast Collection's store, on Full Zarr, that does not
    hold its closed runs as they now are; how many were marked.

    The sweep's safety net for a revision or a removal whose own dispatch was
    lost: deleting a run's assets dispatches the store's update (``signals``).
    One that cannot be written at all (:func:`blocked_reason`) is blocked instead."""
    from georiva.core.models import Collection

    from .models import TimeseriesStore

    marked = 0
    stores = TimeseriesStore.objects.filter(
        status=TimeseriesStore.Status.READY,  # only a READY store is marked stale; the others are rebuilt anyway
        collection__timeseries_route=Collection.TimeseriesRoute.FULL_ZARR,
        collection__is_forecast=True,
    ).select_related("collection")
    for store in stores:
        try:
            if store.blocked_reason():
                TimeseriesStore.block_unless_buildable(store.pk, force=True)
            elif needs_update(store):
                store.mark_stale()
                marked += 1
        except Exception:  # one store that cannot be asked does not keep the others from being swept
            logger.exception("Timeseries store %s: could not tell whether it needs an update", store.repo_path)
    return marked


def write_run(store, run, *, beat=no_beat) -> str | None:
    """Write ``run`` into the store in one commit, every kept Variable's, and record it committed.

    A run whose local COGs are all gone — retention or deletion removed them
    (#912) — is dropped: its cells are emptied in one commit, if the store held
    it. A run with no local COG is recorded committed all the same: there is
    nothing a reader would take from the store for it.

    Returns the snapshot committed, or None when nothing was."""
    # Fingerprinted before the assets are read: one that changes meanwhile is rewritten again.
    assets = run_fingerprints(store.collection, [run.reference_time]).get(run.reference_time, NO_ASSETS)
    rows = run_assets(store, run.reference_time)
    if not rows:
        snapshot_id = _drop_runs(store, [run.reference_time])
        _record(store, run, snapshot_id=snapshot_id or store.committed_snapshot_id, assets=assets)
        if snapshot_id:
            _let_go_of_grid_if_empty(store)
        return snapshot_id
    snapshot_id, chunk = _write(
        store,
        run.reference_time,
        rows,
        message=f"run {run.reference_time.isoformat()} revision {run.revision}",
        beat=beat,
    )
    _record(store, run, snapshot_id=snapshot_id, assets=assets, chunk=chunk)
    logger.info("Timeseries store %s: wrote run %s (revision %s)", store.repo_path, run.reference_time, run.revision)
    return snapshot_id


def _write(store, reference_time, rows, *, message: str, only: bool = False, beat=no_beat) -> tuple[str, tuple]:
    """Write ``rows`` (one run's assets) into the store in one commit; the snapshot and chunk.

    Every Variable array the rows do not write is emptied for the run (a
    Variable the run has no asset of holds nothing for it), unless ``only``:
    a backfill writes one Variable and leaves the others' cells alone."""
    import zarr

    session = repository(store.repo_path, create=True).writable_session("main")
    # A store whose record says nothing is committed is written afresh: what is there is of a grid it let go of.
    root = zarr.open_group(session.store, mode="a" if store.committed_snapshot_id else "w")
    # Before anything is committed, a chunk on the record is one chosen by period, before the Collection was a forecast.
    chunk = tuple(store.chunk_shape) if store.committed_snapshot_id else None
    chunk = _write_run_into(root, store, reference_time, rows, chunk=chunk, only=only, beat=beat)
    return session.commit(message), chunk


def _write_run_into(
    root, store, reference_time, rows, *, chunk=None, only: bool = False, beat=no_beat
) -> tuple[int, ...]:
    """Write one run's ``rows`` into the open store ``root``, uncommitted; the chunk used.

    ``chunk`` is the one the store's arrays have (or are to be made with);
    None, before the store's first write, chooses it (:func:`wanted_chunk`).
    ``beat`` is called after each file read and each row of tiles written, as
    ``periods.write_period_into`` calls it."""
    steps = sorted({int((row.item.time - reference_time).total_seconds()) for row in rows})
    if chunk is None:
        # The first write lays out every step the closed runs have, in order, so the next run
        # brings no step the chunk lacks.
        steps = sorted(set(steps) | run_steps(store.collection))
    with values.session(in_unit=values.SOURCE_UNIT) as reading:
        run_index = None
        for variable, assets in groupby(rows, key=lambda row: row.variable):
            assets = list(assets)
            fields = []
            for asset in assets:
                fields.append(read_field(reading, asset))
                beat()
            height, width = set_grid(root, fields[0])
            if run_index is None:
                if chunk is None:
                    chunk = wanted_chunk(store, steps=len(steps), height=height, width=width)
                run_index = coordinate(root, REFERENCE_TIME, [epoch_seconds(reference_time)])[
                    epoch_seconds(reference_time)
                ]
                step_index = coordinate(root, STEP, steps)
                _fit_arrays(root)
            block = np.full((root[STEP].shape[0], height, width), np.nan, dtype=np.float32)
            for asset, field in zip(assets, fields, strict=True):
                require_grid(root, asset, field)
                block[step_index[int((asset.item.time - reference_time).total_seconds())]] = field.data
            dimensions = [REFERENCE_TIME, STEP, "y", "x"]
            array = variable_array(root, variable.slug, chunk, shape=_shape(root), dimension_names=dimensions)
            write_tiles(array, run_index, block, beat=beat)

    if not only:
        # A Variable the run has no asset of holds nothing for it, not what an earlier revision held.
        written = {variable.slug for variable, _ in groupby(rows, key=lambda row: row.variable)}
        for name in variable_arrays(root):
            if name not in written:
                root[name][run_index] = np.nan
                beat()
    return tuple(chunk)


# ---------------------------------------------------------------------------
# The chunk override (#915)
# ---------------------------------------------------------------------------

#: The repository branch a rewrite is written on; ``main`` is moved to its tip when it is done.
REWRITE_BRANCH = "rewrite"


def wanted_chunk(store, *, steps: int, height: int, width: int) -> tuple[int, ...]:
    """The chunk a store by run should have over a ``height × width`` grid whose
    runs have ``steps`` steps between them — one run's, all of them — with the
    tile its Collection overrides, or the automatic one."""
    from .override import tile_of

    automatic = chunk_shape(steps=steps, height=height, width=width)
    return retiled(automatic, tile_of(store.collection), height=height, width=width)


def run_steps(collection) -> set[int]:
    """The steps (seconds after their run) of ``collection``'s closed runs' local COGs, every kept Variable's."""
    from django.db.models import DurationField, ExpressionWrapper, F

    from georiva.ingestion.models import RunIngestion

    closed = RunIngestion.closed(collection).values("reference_time")
    steps = (
        local_cogs(collection, item__reference_time__in=closed)
        .annotate(step=ExpressionWrapper(F("item__time") - F("item__reference_time"), output_field=DurationField()))
        .order_by()
        .values_list("step", flat=True)
        .distinct()
    )
    return {int(step.total_seconds()) for step in steps}


def wanted_steps(store, held: list[int]) -> list[int]:
    """The steps a store by run should lay out, in order: those it ``held``, and
    every step of its Collection's closed runs. Never fewer than it holds, so a
    run aged out does not narrow the chunk."""
    return sorted(set(held) | run_steps(store.collection))


def wanted_layout(store, *, height: int, width: int, steps: int) -> tuple[str, tuple[int, ...]]:
    """The period (blank for a store by run) and chunk the store should have;
    a store by run's runs have ``steps`` steps between them."""
    if periods.keeps_periods(store.collection):
        layout = periods.wanted_layout(store.collection, height=height, width=width)
        return layout.period, tuple(layout.chunk)
    return "", wanted_chunk(store, steps=steps, height=height, width=width)


def needs_rewrite(store) -> bool:
    """Whether the store is being rewritten, or holds what it has in a chunk (or
    period) other than the one it should have now. A store by run whose runs
    bring a step it does not hold, or holds its steps out of order, is
    rewritten with every step in one chunk per run, in order."""
    if not store.rewrite and not store.chunk_shape:
        return False
    held = _held(store)
    if held is None:
        return bool(store.rewrite)
    height, width, held_steps = held
    steps = wanted_steps(store, held_steps)
    if not steps and not periods.keeps_periods(store.collection):
        return False  # a store by period whose Collection was made a forecast, and has no closed run to lay out yet
    if store.rewrite:
        return True
    try:
        wanted = wanted_layout(store, height=height, width=width, steps=len(steps))
    except (NoPeriod, ChunkOverrideInvalid):
        return False  # nothing it could be rewritten in; the store's blocked reason says why
    if wanted != (store.period, tuple(store.chunk_shape)):
        return True
    return not wanted[0] and held_steps != steps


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

    height, width, held_steps = _held(store)
    steps = wanted_steps(store, held_steps)
    period, chunk = wanted_layout(store, height=height, width=width, steps=len(steps))
    target = {"period": period, "chunk": list(chunk)}
    repo = repository(store.repo_path)
    begun = {name: store.rewrite.get(name) for name in target} == target
    if not begun or REWRITE_BRANCH not in repo.list_branches():
        _begin_rewrite(store, repo, target, steps=[] if period else steps)

    by_period = periods.keeps_periods(store.collection)
    done = dict(store.rewrite["done"])
    written_over = dict(store.rewrite.get("assets", {}))  # a run's fingerprint, as done; a period's is in done
    # A run or period written by the rewrite is written again if its assets changed since (#912). Those the store
    # holds are on its grid; the others are taken as an ordinary update takes them, and may be refused.
    _pending, _refused, held = periods.standings(store) if by_period else standings(store)
    if by_period and period != store.period:
        held = set()  # by another period: none of the new ones is known to be on the store's grid
    if by_period:
        ended = periods.ended_periods(store, period=period)
        current = periods.period_fingerprints(store.collection, period, ended)
        todo = [start for start in ended if done.get(start.isoformat()) != current.get(start, NO_ASSETS)]
    else:
        closed = _closed_runs(store)
        current = run_fingerprints(store.collection, [run.reference_time for run in closed])
        todo = [
            run
            for run in closed
            if done.get(run.reference_time.isoformat()) != run.revision
            or written_over.get(run.reference_time.isoformat()) != current.get(run.reference_time, NO_ASSETS)
        ]
    waiting = {each if by_period else each.reference_time: each for each in todo}

    def failing():
        return periods.failing_periods(store, period) if by_period else failing_runs(store)

    def next_up():
        kept = sorted(held & set(waiting) - set(failing()))
        if kept:
            return kept[0]
        refused = periods.refused_periods(store, period) if by_period else refused_runs(store)
        return refusals.next_in_turn(waiting, refused, {parse_datetime(stamp) for stamp in done}, failing())

    kept = set(store.rewrite["kept"])  # the Variables every run or period so far was written with
    total = len(todo[:at_most])
    facts.expect("rewrite")
    facts.phase("rewrite", total=total)
    beat = partial(facts.advance, 0)
    tried = 0
    while tried < total and (start := next_up()) is not None:
        each = waiting.pop(start)
        label = start.isoformat()
        tried += 1
        facts.advance(0, label=label)
        session = repo.writable_session(REWRITE_BRANCH)
        root = zarr.open_group(session.store, mode="a")
        changed = False
        kept &= written_variables(store)
        if by_period:
            # Fingerprinted before the assets are read: one that changes meanwhile is written again.
            done[label] = periods.period_fingerprints(store.collection, period, [each]).get(each, NO_ASSETS)
            rows = periods.period_assets(store, each, period).select_related("item", "variable")
            rows = list(rows.order_by("variable__slug", "item__time"))
            write = partial(periods.write_period_into, root, store, each, rows, period=period, chunk=chunk, beat=beat)
        else:
            written_over[label] = run_fingerprints(store.collection, [each.reference_time]).get(
                each.reference_time, NO_ASSETS
            )
            rows = run_assets(store, each.reference_time)
            write = partial(_write_run_into, root, store, each.reference_time, rows, chunk=chunk, beat=beat)
            if not rows and label in done:  # written earlier in this rewrite; its assets are gone now
                there = [int(value) for value in root[REFERENCE_TIME][:]] if REFERENCE_TIME in root else []
                if epoch_seconds(each.reference_time) in there:
                    for name in variable_arrays(root):
                        root[name][there.index(epoch_seconds(each.reference_time))] = np.nan
                    changed = True
            done[label] = each.revision
        # One left out meanwhile is not in what is written here: kept again, it is backfilled once the rewrite is done.
        kept &= written_variables(store)
        try:
            if rows:
                write()
            if rows or changed:
                session.commit(f"rewrite: {label}")
            forget_failure(store, start)
        except refusals.TooManySteps:
            raise  # no period of its layout is wrong, the layout is; readers keep the one they have
        except refusals.Unwritable as failed:
            del done[label]
            if by_period:
                periods.note_failing_period(store, start, period, str(failed))
            else:
                del written_over[label]
                note_failing_run(store, start, str(failed))
        except refusals.OffGrid as off:
            del done[label]
            others = {parse_datetime(stamp) for stamp in done}
            if by_period:
                periods.refuse_period(store, start, period, held=others, why=str(off))
            else:
                del written_over[label]
                refuse_run(store, start, held=others, why=str(off))
        update(store, {"rewrite": {**store.rewrite, "kept": sorted(kept), "done": done, "assets": written_over}})
        facts.advance()
    if next_up() is None:
        if not done and (left := failing()):
            # Nothing could be read of all it holds: readers keep what was written.
            raise refusals.Unwritable(left[max(left)].why)
        _finish_rewrite(store, repo)
    return tried


def _closed_runs(store) -> list:
    from georiva.ingestion.models import RunIngestion

    return list(RunIngestion.closed(store.collection).order_by("reference_time"))


def _begin_rewrite(store, repo, target: dict, *, steps: list[int]) -> None:
    """Branch from the committed snapshot and drop every array but the run
    coordinate; a store by run lays out its ``steps`` afresh, in order."""
    import zarr

    if REWRITE_BRANCH in repo.list_branches():
        repo.delete_branch(REWRITE_BRANCH)
    repo.create_branch(REWRITE_BRANCH, store.committed_snapshot_id)
    session = repo.writable_session(REWRITE_BRANCH)
    root = zarr.open_group(session.store, mode="a")
    for name in list(root.array_keys()):
        if name != REFERENCE_TIME:
            del root[name]
    if steps:
        coordinate(root, STEP, steps)
    if LAYOUT in root.attrs:
        del root.attrs[LAYOUT]
    session.commit(f"begin a rewrite in chunk {target['chunk']}")
    update(store, {"rewrite": {**target, "kept": sorted(written_variables(store)), "done": {}}})
    logger.info("Timeseries store %s: rewriting in chunk %s", store.repo_path, target["chunk"])


def _finish_rewrite(store, repo) -> None:
    """Move ``main`` to the rewrite's tip, and the record with it.

    The branch goes last: a worker that dies before the record is saved finds it
    there and finishes again, and one left behind is deleted by the next rewrite
    or by :func:`collect_garbage`."""
    rewrite = store.rewrite
    tip = repo.lookup_branch(REWRITE_BRANCH)
    repo.reset_branch("main", tip)
    fields = {
        "committed_snapshot_id": tip,
        "chunk_shape": list(rewrite["chunk"]),
        "held_variables": sorted(set(rewrite["kept"]) & kept_variables(store.collection)),
        "rewrite": {},
        "last_commit_at": timezone.now(),
    }
    # What it held in the other layout is gone: the Collection may have been made a forecast, or no longer be one.
    if periods.keeps_periods(store.collection):
        fields.update(period=rewrite["period"], committed_periods=dict(rewrite["done"]))
        fields.update(committed_runs={}, committed_run_assets={})
    else:
        fields.update(period="", committed_periods={})
        fields.update(committed_runs=dict(rewrite["done"]), committed_run_assets=dict(rewrite.get("assets", {})))
    update(store, fields)
    repo.delete_branch(REWRITE_BRANCH)
    logger.info("Timeseries store %s: rewritten in chunk %s", store.repo_path, rewrite["chunk"])


def forget_gone_runs(store) -> None:
    """Drop every run that is no longer there (:func:`gone_runs`), in one commit, and forget it was committed."""
    gone = gone_runs(store)
    if not gone:
        return
    snapshot_id = _drop_runs(store, gone)
    stamps = {reference_time.isoformat() for reference_time in gone}
    fields = {
        name: {stamp: value for stamp, value in getattr(store, name).items() if stamp not in stamps}
        for name in ("committed_runs", "committed_run_assets")
    }
    if snapshot_id:
        fields["committed_snapshot_id"] = snapshot_id
    update(store, fields)
    if snapshot_id:
        _let_go_of_grid_if_empty(store)


def _let_go_of_grid_if_empty(store) -> None:
    """Once the last run with anything in it is dropped (``shared.let_go_of_grid``)."""
    if all(store.committed_run_assets.get(stamp) == NO_ASSETS for stamp in store.committed_runs):
        let_go_of_grid(store)


def _drop_runs(store, reference_times) -> str | None:
    """Empty every cell the store holds for the runs at ``reference_times``, in one
    commit; the snapshot, or None when the store holds none of them."""
    import zarr

    if not store.committed_snapshot_id:
        return None
    session = repository(store.repo_path).writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    held = [int(value) for value in root[REFERENCE_TIME][:]] if REFERENCE_TIME in root else []
    dropped = [reference_time for reference_time in reference_times if epoch_seconds(reference_time) in held]
    if not dropped:
        return None
    for reference_time in dropped:
        for name in variable_arrays(root):
            root[name][held.index(epoch_seconds(reference_time))] = np.nan
    label = ", ".join(reference_time.isoformat() for reference_time in dropped)
    snapshot_id = session.commit(f"drop run {label}")
    logger.info("Timeseries store %s: dropped run %s, whose assets are gone", store.repo_path, label)
    return snapshot_id


def backfill(store, slug: str, facts) -> int:
    """Write kept Variable ``slug`` for every run the store has committed, then record it held; commits made.

    One commit per run that has a local COG of it; until the last has landed
    the Variable is not held, so a reader reads it directly. A run with a file
    of it that cannot be read is passed over (:data:`.shared.PASSED_OVER`): it
    is failing, and is written whole when it is tried again (#1081)."""
    committed = store.committed()
    with_assets = sorted(
        set(
            local_cogs(store.collection, variable__slug=slug, item__reference_time__in=list(committed))
            .values_list("item__reference_time", flat=True)
            .distinct()
        )
    )
    commits = 0
    for reference_time in with_assets:
        if store.committed_run_assets.get(reference_time.isoformat()) == PASSED_OVER:
            continue
        facts.advance(0, label=f"{slug} {reference_time.isoformat()}")
        rows = run_assets(store, reference_time, slugs=[slug])
        message = f"backfill {slug} run {reference_time.isoformat()}"
        try:
            snapshot_id, chunk = _write(
                store, reference_time, rows, message=message, only=True, beat=partial(facts.advance, 0)
            )
        except refusals.OffGrid as off:
            refuse_variable(store, slug, {"item__reference_time": reference_time}, str(off))
            return commits
        except refusals.Unwritable as failed:
            passed_over = {**store.committed_run_assets, reference_time.isoformat(): PASSED_OVER}
            update(store, {"committed_run_assets": passed_over})
            note_failing_run(store, reference_time, str(failed))
            continue
        update(store, {"committed_snapshot_id": snapshot_id, "chunk_shape": list(chunk)})
        commits += 1
    update(store, {"held_variables": sorted({*store.held_variables, slug})})
    if commits:
        logger.info("Timeseries store %s: backfilled %s over %d run(s)", store.repo_path, slug, commits)
    return commits


def _record(store, run, *, snapshot_id: str, assets: str, chunk=None) -> None:
    """Record ``run`` committed at ``snapshot_id``, over assets fingerprinting as ``assets``."""
    key = run.reference_time.isoformat()
    fields = {
        "committed_runs": {**store.committed_runs, key: run.revision},
        "committed_run_assets": {**store.committed_run_assets, key: assets},
        "committed_snapshot_id": snapshot_id or "",
    }
    if chunk is not None:
        fields.update(period="", chunk_shape=list(chunk), last_commit_at=timezone.now())
    update(store, fields)


def _shape(root) -> tuple[int, int, int, int]:
    grid = root.attrs[GRID]
    return (root[REFERENCE_TIME].shape[0], root[STEP].shape[0], int(grid["height"]), int(grid["width"]))


def _fit_arrays(root) -> None:
    """Grow every Variable's array to the run and step axes as they now stand."""
    shape = _shape(root)
    for name in variable_arrays(root):
        if root[name].shape != shape:
            root[name].resize(shape)


def grid_of(store) -> tuple[int, int] | None:
    """The ``(height, width)`` of the grid the store holds, or None before its first commit."""
    held = _held(store)
    return None if held is None else held[:2]


def _held(store) -> tuple[int, int, list[int]] | None:
    """The ``(height, width)`` of the grid the store holds and the steps it lays
    out (none, by period), or None before its first commit."""
    import zarr

    if not store.committed_snapshot_id:
        return None
    try:
        session = repository(store.repo_path).readonly_session(snapshot_id=store.committed_snapshot_id)
        root = zarr.open_group(session.store, mode="r")
        grid = root.attrs[GRID]
        steps = [int(step) for step in root[STEP][:]] if STEP in root else []
        return int(grid["height"]), int(grid["width"]), steps
    except Exception:
        logger.warning("Timeseries store %s: could not read its grid", store.repo_path, exc_info=True)
        return None


def repo_size(store) -> int:
    """The bytes the store's repository takes on the zarr bucket."""
    from georiva.core.storage import storage

    try:
        return storage.zarr.folder_size(store.repo_path)
    except Exception:
        logger.warning("Timeseries store %s: could not measure its size", store.repo_path, exc_info=True)
        return 0


def bring_up_to_date(store, facts, *, at_most: int | None = None) -> int:
    """Drop every left-out Variable's array and every run that is gone, backfill
    every kept Variable the store does not hold, then write the closed runs the
    store does not hold at their revision (:func:`next_run`) — ``at_most`` of them, or all; how many runs were
    written. One on another grid than the store's is refused, and passed over;
    one that cannot be written is left for later (``refusals``).

    A store whose chunk is no longer the one it should have is rewritten first
    (:func:`rewrite_step`), and nothing else is written until that is done.
    A Collection without runs is written by period instead (``periods``). A
    store whose Collection is back on Direct is blocked: nothing is written."""
    from georiva.core.build_discipline import BuildBlocked

    reason = store.blocked_reason()
    if reason:
        raise BuildBlocked(reason)
    if needs_rewrite(store):
        return rewrite_step(store, facts, at_most=at_most)
    if periods.keeps_periods(store.collection):
        return periods.bring_up_to_date(store, facts, at_most=at_most)
    drop_left_out(store)
    forget_gone_runs(store)
    backfill_missing(store, facts, backfill, then="runs")
    total = len(pending_runs(store)[:at_most])
    facts.phase("runs", total=total)
    written = refused = failing = 0
    for _ in range(total):
        run = next_run(store)
        if run is None:
            break
        facts.advance(0, label=run.reference_time.isoformat())
        try:
            if write_run(store, run, beat=partial(facts.advance, 0)) is not None:
                written += 1
            forget_failure(store, run.reference_time)
        except refusals.Unwritable as failed:
            note_failing_run(store, run.reference_time, str(failed))
            failing += 1
            facts.count("failing", failing)
        except refusals.OffGrid as off:
            refuse_run(store, run.reference_time, held=set(store.committed()) - {run.reference_time}, why=str(off))
            refused += 1
            facts.count("refused", refused)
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
    if not store.rewrite and REWRITE_BRANCH in repo.list_branches():
        repo.delete_branch(REWRITE_BRANCH)  # left by a worker that died finishing a rewrite; it keeps its chunks
    expired = repo.expire_snapshots(older_than)
    summary = repo.garbage_collect(older_than)
    logger.info(
        "Timeseries store %s: expired %d snapshot(s), deleted %d chunk(s) (%d bytes)",
        store.repo_path,
        len(expired),
        summary.chunks_deleted,
        summary.bytes_deleted,
    )
