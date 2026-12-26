"""Writing the Timeseries store of a Collection without runs, one calendar period at a time (#909, ADR 0058).

A Collection that is not a forecast — observations, reanalysis, climatology
outputs — has no run to close. Its store is ``time × y × x``, one time chunk per
calendar period (:func:`.layout.period_layout`), and a period is written once
it has **ended**: its end, and :func:`grace` for files arriving late, have
passed (:func:`.layout.period_has_ended`). Nothing announces that, so the sweep
notices it (:func:`notice_ended_periods`) and marks the store stale.

Each period is written whole, in one Icechunk commit for every Variable: its
steps fill the period's slots in time order, the rest of its slots are NaN.
Only assets of no run are written — the steps a Collection without runs has.
The period and the chunk are chosen when the first period is written, from the
Collection's time resolution and its grid, and kept on the store's record.

The record keeps, for each committed period, a fingerprint of its assets
(:func:`period_fingerprints`): how many, and when the newest last changed. A
period whose assets change after it was committed — a step arriving late,
replaced, or removed by retention or deletion — is revised: read directly
until it is rewritten whole, or, when no asset is left, dropped (#912,
ADR 0058 §8).
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from functools import partial
from itertools import groupby

import numpy as np
from django.conf import settings
from django.utils import timezone

from georiva.core import values
from georiva.core.values.timeseries_store import LAYOUT, NO_TIME, PERIOD, TIME, epoch_seconds, repository

from . import refusals
from .layout import SLOTS, NoPeriod, period_end, period_has_ended, period_layout
from .shared import (
    NO_ASSETS,
    PASSED_OVER,
    backfill_missing,
    commit,
    coordinate,
    drop_left_out,
    fingerprints,
    forget_failures,
    judged_over,
    let_go_of_grid_if_empty,
    local_cogs,
    no_beat,
    note_failure,
    noted_starts,
    read_field,
    read_fields,
    refuse,
    refuse_variable,
    refused_variables,
    require_grid,
    update,
    variable_array,
    variable_arrays,
    write_in_turn,
    write_tiles,
)
from .shared import grid as set_grid

logger = logging.getLogger(__name__)


def keeps_periods(collection) -> bool:
    """Whether ``collection``'s store is written by period rather than by run: it is not a forecast."""
    return not collection.is_forecast


def grace() -> timedelta:
    """How long after a period's end its late files may still arrive before it is written."""
    return timedelta(hours=settings.GEORIVA_TIMESERIES_STORE_PERIOD_GRACE_HOURS)


def no_period_reason(collection) -> str | None:
    """Why ``collection``'s store cannot be written by period, or None."""
    try:
        period_layout(time_resolution=collection.time_resolution, height=1, width=1)
    except NoPeriod as exc:
        return str(exc)
    return None


def assets(collection, *, leaving_out=()):
    """The local COG assets of no run, every kept Variable's (#911): what a store by period holds."""
    return local_cogs(collection, leaving_out=leaving_out, item__reference_time__isnull=True)


def period_assets(store, start: datetime, period: str):
    """What the store writes of the period: less the Variables it had to refuse."""
    return assets(store.collection, leaving_out=refused_variables(store)).filter(**_within(start, period))


def _within(start: datetime, period: str) -> dict:
    return {"item__time__gte": start, "item__time__lt": period_end(start, period)}


def period_fingerprints(collection, period: str, starts) -> dict[datetime, str]:
    """The fingerprint of the local COGs of no run in each period starting at one
    of ``starts`` (``shared.fingerprints``), by period start. None by no period: a store still by run has none."""
    from django.db.models.functions import Trunc

    starts = set(starts)
    if not (period and starts):
        return {}
    found = fingerprints(
        collection,
        Trunc("item__time", period, tzinfo=UTC),
        item__reference_time__isnull=True,
        item__time__gte=min(starts),
        item__time__lt=period_end(max(starts), period),
    )
    return {start: value for start, value in found.items() if start in starts}


def revised_periods(store) -> list[datetime]:
    """The committed periods whose assets changed since they were written — a
    step arriving late, replaced or removed (#912)."""
    committed = store.committed_period_starts()
    current = period_fingerprints(store.collection, store.period, committed)
    return [start for start in committed if store.committed_periods[start.isoformat()] != current.get(start, NO_ASSETS)]


def answerable_periods(store, starts) -> set[datetime]:
    """Of the periods starting at ``starts``, those a reader may take from the
    store: committed, over the assets they now have. A revised period is read
    directly until it is rewritten or dropped (#912)."""
    wanted = set(starts) & store.committed_period_starts()
    current = period_fingerprints(store.collection, store.period, wanted)
    return {start for start in wanted if store.committed_periods[start.isoformat()] == current.get(start, NO_ASSETS)}


def ended_periods(store, now: datetime | None = None, *, period: str | None = None) -> list[datetime]:
    """The starts of the periods holding an asset whose period has ended, oldest first:
    the store's periods, or ``period``'s (a rewrite's, #915)."""
    from django.db.models.functions import Trunc

    period = period or store.period
    if not period:
        return []
    now = now or timezone.now()
    starts = (
        assets(store.collection, leaving_out=refused_variables(store))
        .annotate(start=Trunc("item__time", period, tzinfo=UTC))
        .values_list("start", flat=True)
        .distinct()
    )
    return sorted(start for start in starts if period_has_ended(start, period, now=now, grace=grace()))


def pending_periods(store, now: datetime | None = None) -> list[datetime]:
    """The ended periods the store has not committed, and the committed ones revised since, oldest first."""
    committed = store.committed_period_starts()
    new = {start for start in ended_periods(store, now) if start not in committed}
    return sorted(new | set(revised_periods(store)))


def standings(store, now: datetime | None = None) -> tuple[list, dict, set]:
    """The store's periods as they now are: those pending, those refused among them (why, by start), and those held."""
    pending = pending_periods(store, now)
    return pending, refused_periods(store, store.period), store.committed_period_starts() - set(pending)


def refused_periods(store, period: str) -> dict[datetime, str]:
    """The periods refused over what they are now, by start: why."""
    return refusals.standing(store.refused.get(refusals.AT, {}), judged_over(store, _noted_states(store, period)))


def failing_periods(store, period: str) -> dict:
    """The periods that could not be written over what they are now, by start (``refusals.Failure``)."""
    entries = store.refused.get(refusals.FAILING, {})
    return refusals.still_failing(entries, judged_over(store, _noted_states(store, period))) if entries else {}


def _noted_states(store, period: str, *also) -> dict:
    """What each refused or failing period (and ``also``) was judged over, as it is now."""
    current = period_fingerprints(store.collection, period, {*noted_starts(store), *also})
    return {start: f"{period} {value}" for start, value in current.items()}


def refuse_period(store, start: datetime, period: str, *, held, why: str) -> None:
    """Leave the period starting at ``start`` out of the store, being on another grid (``refusals``)."""
    refuse(store, start, states=_noted_states(store, period, start), held=held, why=why)


def note_failing_period(store, start: datetime, period: str, why: str) -> None:
    """Leave the period starting at ``start`` for later: it could not be written (``refusals``)."""
    note_failure(store, start, states=_noted_states(store, period, start), why=why)


def next_period(store, now: datetime | None = None) -> datetime | None:
    """The period to write next, or None when nothing is left to write now but what is refused or waits to be tried
    again."""
    return refusals.next_in_turn(*standings(store, now), failing_periods(store, store.period))


def choose_layout(store, *, beat=no_beat) -> bool:
    """Choose the store's period and chunk from the Collection's cadence and grid;
    whether the store has them. The grid is that of the newest asset that can be read.

    Chosen again by each build until something is committed: the cadence, the
    override or the grid may have been corrected since (#1081). What is
    committed is laid out anew by a rewrite only (``writer.needs_rewrite``)."""
    if store.period and store.committed_snapshot_id:
        return True
    field = _newest_field(store, beat)
    if field is None:
        return False
    layout = wanted_layout(store.collection, height=field.height, width=field.width)
    if store.chunk_shape and (store.period, store.chunk_shape[0]) != (layout.period, layout.slots):
        forget_failures(store)  # a period with too many steps for its slots may have as many as it needs now
    update(store, {"period": layout.period, "chunk_shape": list(layout.chunk)})
    return True


def _newest_field(store, beat):
    """The field of the newest asset, or of the newest of an earlier period while it cannot be read (#1081): a period
    is written whole, so one whose newest cannot be read gives the store no grid. None without assets."""
    from django.db.models.functions import Trunc

    period = wanted_layout(store.collection, height=1, width=1).period
    newest = (
        assets(store.collection)
        .annotate(start=Trunc("item__time", period, tzinfo=UTC))
        .select_related("item", "variable")
        .order_by("-start", "-item__time")
        .distinct("start")
    )
    failure = None
    with values.session(in_unit=values.SOURCE_UNIT) as reading:
        for asset in newest.iterator():
            try:
                return read_field(reading, asset)
            except refusals.Unwritable as failed:
                failure = failure or failed
            beat()
    if failure is not None:
        raise failure
    return None


def wanted_layout(collection, *, height: int, width: int):
    """The period layout ``collection``'s store should have over a ``height × width``
    grid: chosen from its cadence, with the period and tile it overrides (#915)."""
    from .override import tile_of

    return period_layout(
        time_resolution=collection.time_resolution,
        height=height,
        width=width,
        period=collection.timeseries_chunk_period or None,
        tile=tile_of(collection),
    )


def needs_update(store, now: datetime | None = None) -> bool:
    """Whether a build would write anything: an ended period uncommitted, or a layout to choose over assets."""
    if not store.period or _chosen_for_another_cadence(store):
        return assets(store.collection).exists()
    return next_period(store, now) is not None


def _chosen_for_another_cadence(store) -> bool:
    """Whether the store, nothing committed yet, has a period or slots its Collection's cadence no longer gives."""
    slots = SLOTS.get(store.collection.time_resolution or "", {})
    return not store.committed_snapshot_id and slots.get(store.period) != store.chunk_shape[0]


def notice_ended_periods(now: datetime | None = None) -> int:
    """Mark stale the store of every Collection without runs on Full Zarr that has
    something to write; make the record of one that has none yet. How many were marked.

    The sweep's first job: a period ends without any event to say so. A store
    waiting for its build, or building, is left to it, and one that failed keeps
    its backoff: marking it stale would try it again at once, every pass (#1081).
    """
    from georiva.core.models import Collection

    from .models import TimeseriesStore

    marked = 0
    collections = Collection.objects.filter(
        timeseries_route=Collection.TimeseriesRoute.FULL_ZARR, is_forecast=False
    ).select_related("catalog__organisation")
    for collection in collections:
        try:
            if not assets(collection).exists():
                continue
            store = TimeseriesStore.of(collection)
            if store.status not in (store.Status.READY, store.Status.NO_DATA):
                continue
            if store.blocked_reason() is None and needs_update(store, now):
                store.mark_stale()
                marked += 1
        except Exception:  # one store that cannot be asked does not keep the others from being swept
            logger.exception("Timeseries store of %s: could not tell whether it needs an update", collection)
    return marked


def write_period(store, start: datetime, *, only: str | None = None, beat=no_beat) -> str | None:
    """Write the period starting at ``start`` into the store in one commit, and record it committed.

    With ``only`` (a Variable's slug), write that Variable alone and leave the
    others' cells as they are: a backfill (#911). A step of its own, that the
    period has no slot for, moves the others' slots, so they are written with it
    (#1081). The period's fingerprint is kept: it speaks for every Variable.

    A period with no asset left — retention or deletion removed them (#912) —
    is dropped: its slots emptied in one commit, and its record forgotten.

    Returns the snapshot committed, or None when nothing was."""
    import zarr

    # Fingerprinted before the assets are read: one that changes meanwhile is rewritten again.
    written_over = period_fingerprints(store.collection, store.period, [start]).get(start, NO_ASSETS)
    every = period_assets(store, start, store.period).select_related("item", "variable")
    every = every.order_by("variable__slug", "item__time")
    rows = list(every.filter(variable__slug=only) if only else every)
    if not rows:
        return None if only else _drop_period(store, start)

    session = repository(store.repo_path, create=True).writable_session("main")
    # Nothing is committed to a store whose record says so: what a build that died left there may be laid out otherwise.
    root = zarr.open_group(session.store, mode="a" if store.committed_snapshot_id else "w")
    slot_of = None
    if only:
        slot_of = _held_slots(root, start, int(store.chunk_shape[0]))
        if not {epoch_seconds(row.item.time) for row in rows} <= set(slot_of):
            slot_of = None
            rows = list(every.filter(variable__slug__in={*store.held_variables, only}))
    chunk = tuple(store.chunk_shape)
    write_period_into(root, store, start, rows, period=store.period, chunk=chunk, slot_of=slot_of, beat=beat)

    what = f"backfill {only} " if only else ""
    snapshot_id = commit(store, session, f"{what}{store.period} from {start.isoformat()}")
    if only:
        update(store, {"committed_snapshot_id": snapshot_id, "last_commit_at": timezone.now()})
    else:
        _record(store, start, written_over, snapshot_id=snapshot_id)
    logger.info("Timeseries store %s: wrote the %s from %s", store.repo_path, store.period, start)
    return snapshot_id


def _held_slots(root, start: datetime, slots: int) -> dict[int, int]:
    """The slot of each step the store lays out in the period starting at ``start``, by its time."""
    held = [int(value) for value in root[PERIOD][:]] if PERIOD in root else []
    if epoch_seconds(start) not in held:
        return {}
    first = held.index(epoch_seconds(start)) * slots
    stamps = root[TIME][first : first + slots]
    return {int(stamp): slot for slot, stamp in enumerate(stamps) if int(stamp) != NO_TIME}


def write_period_into(root, store, start: datetime, rows, *, period: str, chunk, slot_of=None, beat=no_beat) -> None:
    """Write the period starting at ``start`` — its ``rows`` — into the open store
    ``root``, uncommitted, by ``period`` in ``chunk``.

    The period's slots are its steps in time order, every Variable's together.
    With ``slot_of``, the slots the store has given them already, only the
    ``rows``' Variables are written, and the slots and the others' cells stay.

    ``beat`` is called after each file read and each row of tiles written: a
    period may take longer than a claim stays live unsaved (ADR 0055 §3, #1081)."""
    slots = int(chunk[0])
    whole = slot_of is None
    if whole:
        times = sorted({epoch_seconds(row.item.time) for row in rows})
        if len(times) > slots:
            raise refusals.TooManySteps(
                f"The {period} from {start:%Y-%m-%d} holds {len(times)} steps; the store's period has {slots} "
                "slots. Is the collection's time resolution right?"
            )
        slot_of = {time: index for index, time in enumerate(times)}

    layout = {"period": period, "slots": slots}
    if root.attrs.get(LAYOUT, layout) != layout:
        raise ValueError(f"The store at {store.repo_path} is laid out as {root.attrs[LAYOUT]}, not {layout}.")
    root.attrs[LAYOUT] = layout

    with values.session(in_unit=values.SOURCE_UNIT) as reading:
        index = None
        for variable, assets_ in groupby(rows, key=lambda row: row.variable):
            assets_ = list(assets_)
            fields = read_fields(reading, assets_, beat=beat)
            height, width = set_grid(root, fields[0])
            if index is None:
                index = _period_index(root, start, slots)
                span = slice(index * slots, (index + 1) * slots)
                if whole:
                    stamps = np.full(slots, NO_TIME, dtype=np.int64)
                    stamps[: len(times)] = times
                    root[TIME][span] = stamps
            block = np.full((slots, height, width), np.nan, dtype=np.float32)
            for asset, field in zip(assets_, fields, strict=True):
                require_grid(root, asset, field)
                block[slot_of[epoch_seconds(asset.item.time)]] = field.data
            shape = (root[TIME].shape[0], height, width)
            array = variable_array(root, variable.slug, chunk, shape=shape, dimension_names=[TIME, "y", "x"])
            write_tiles(array, span, block, beat=beat)

    if whole:
        # A Variable the period has no asset of holds nothing for it, not what an earlier write held.
        written = {row.variable.slug for row in rows}
        for name in variable_arrays(root):
            if name not in written:
                root[name][span] = np.nan
                beat()


def _record(store, start: datetime, assets: str, *, snapshot_id: str) -> None:
    """Record the period committed at ``snapshot_id`` over assets fingerprinting as ``assets``."""
    update(
        store,
        {
            "committed_periods": {**store.committed_periods, start.isoformat(): assets},
            "committed_snapshot_id": snapshot_id or "",
            "last_commit_at": timezone.now(),
        },
    )


def _drop_period(store, start: datetime) -> str | None:
    """Empty the period's slots, if the store holds it, in one commit, and forget
    it committed; the snapshot, or None when nothing was committed."""
    import zarr

    snapshot_id = None
    if store.committed_snapshot_id:
        session = repository(store.repo_path).writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        held = [int(value) for value in root[PERIOD][:]] if PERIOD in root else []
        if epoch_seconds(start) in held:
            slots = int(store.chunk_shape[0])
            index = held.index(epoch_seconds(start))
            span = slice(index * slots, (index + 1) * slots)
            root[TIME][span] = NO_TIME
            for name in variable_arrays(root):
                root[name][span] = np.nan
            snapshot_id = commit(store, session, f"drop {store.period} from {start.isoformat()}")
            logger.info("Timeseries store %s: dropped the %s from %s", store.repo_path, store.period, start)
    committed = {stamp: value for stamp, value in store.committed_periods.items() if stamp != start.isoformat()}
    fields = {"committed_periods": committed}
    if snapshot_id:
        fields["committed_snapshot_id"] = snapshot_id
    update(store, fields)
    if snapshot_id:
        let_go_of_grid_if_empty(store)
    return snapshot_id


def _period_index(root, start: datetime, slots: int) -> int:
    """The index of the period starting at ``start``, appending it, and its slots, if the store lacks it."""
    index = coordinate(root, PERIOD, [epoch_seconds(start)])[epoch_seconds(start)]
    periods = root[PERIOD].shape[0]
    if TIME not in root:
        root.create_array(TIME, shape=(0,), chunks=(slots,), dtype="int64", fill_value=NO_TIME, dimension_names=[TIME])
    if root[TIME].shape[0] != periods * slots:
        root[TIME].resize((periods * slots,))
    for name in variable_arrays(root):
        if root[name].shape[0] != periods * slots:
            root[name].resize((periods * slots, *root[name].shape[1:]))
    return index


def backfill(store, slug: str, facts) -> int:
    """Write kept Variable ``slug`` into every period the store has committed, then
    record it held (#911); commits made. Until then a reader reads it directly.

    A period revised since it was committed is passed over (:data:`.shared.PASSED_OVER`):
    it is pending, and is written whole, with this Variable, when its turn comes
    (#1081). So is one this Variable cannot be written into, which is failing."""
    commits = 0
    for start in sorted(store.committed_period_starts()):
        facts.advance(0, label=f"{slug} {start.isoformat()}")
        if start not in answerable_periods(store, [start]):
            update(store, {"committed_periods": {**store.committed_periods, start.isoformat(): PASSED_OVER}})
        elif period_assets(store, start, store.period).filter(variable__slug=slug).exists():
            try:
                write_period(store, start, only=slug, beat=partial(facts.advance, 0))
            except refusals.OffGrid as off:
                refuse_variable(store, slug, _within(start, store.period), str(off))
                return commits
            except refusals.Unwritable as failed:
                update(store, {"committed_periods": {**store.committed_periods, start.isoformat(): PASSED_OVER}})
                note_failing_period(store, start, store.period, str(failed))
                continue
            commits += 1
    update(store, {"held_variables": sorted({*store.held_variables, slug})})
    if commits:
        logger.info("Timeseries store %s: backfilled %s over %d period(s)", store.repo_path, slug, commits)
    return commits


def bring_up_to_date(store, facts, *, at_most: int | None = None) -> int:
    """Drop every left-out Variable's array, backfill every kept Variable the store
    does not hold, then write the ended periods the store has not committed
    (:func:`next_period`) — ``at_most`` of them, or all; how many periods were
    written. One on another grid than the store's is refused, and passed over; one
    that cannot be written is left for later (``refusals``). When none ever could be, and one has more steps than its
    slots, it raises that one's reason: it asks whether the time resolution is right.

    The update task asks for one (#910): a long archive is a chain of tasks, one
    period each, the next queued while any is left (``writer.needs_update``)."""
    if not (store.period and store.committed_snapshot_id):
        facts.phase("layout")  # it reads a file
    if not choose_layout(store, beat=partial(facts.advance, 0)):
        facts.phase("periods", total=0)
        return 0
    drop_left_out(store)
    backfill_missing(store, facts, backfill, then="periods")
    total = len(pending_periods(store)[:at_most])
    beat = partial(facts.advance, 0)

    def turns():
        while (start := next_period(store)) is not None:
            yield start, partial(write_period, store, start, beat=beat)

    written = write_in_turn(
        store,
        facts,
        turns(),
        phase="periods",
        total=total,
        note=lambda start, why: note_failing_period(store, start, store.period, why),
        refuse=lambda start, why: refuse_period(
            store, start, store.period, held=store.committed_period_starts() - {start}, why=why
        ),
    )
    if not store.committed_snapshot_id and next_period(store) is None and (why := _too_many_steps(store)):
        raise refusals.TooManySteps(why)
    return written


def _too_many_steps(store) -> str | None:
    """Why the latest failing period with more steps than its slots could not be written, or None without one."""
    for start, failure in sorted(failing_periods(store, store.period).items(), reverse=True):
        steps = period_assets(store, start, store.period).order_by().values("item__time").distinct().count()
        if steps > store.chunk_shape[0]:
            return failure.why
    return None
