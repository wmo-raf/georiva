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

The record keeps, for each committed period, a fingerprint of the assets
written (:func:`fingerprint`): how many, and when the newest last changed. A
step arriving in a period after it was committed is not in the store; a read
asking for it finds the store cannot answer and reads the series directly
(ADR 0058 §4). Rewriting such a period is a revision (ADR 0058 §8).
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from itertools import groupby

import numpy as np
from django.conf import settings
from django.utils import timezone

from georiva.core import values
from georiva.core.values.timeseries_store import LAYOUT, NO_TIME, PERIOD, TIME, epoch_seconds, repository

from .layout import NoPeriod, period_end, period_has_ended, period_layout

logger = logging.getLogger(__name__)

#: The coordinate arrays of a store without runs; every other array is a Variable's.
COORDINATES = (PERIOD, TIME)


def keeps_periods(collection) -> bool:
    """Whether ``collection``'s store is written by period rather than by run: it is not a forecast."""
    return not collection.is_forecast


def grace() -> timedelta:
    """How long after a period's end its late files may still arrive before it is written."""
    return timedelta(hours=settings.GEORIVA_TIMESERIES_STORE_PERIOD_GRACE_HOURS)


def blocked_reason(collection) -> str | None:
    """Why ``collection``'s store cannot be written by period, or None."""
    try:
        period_layout(time_resolution=collection.time_resolution, height=1, width=1)
    except NoPeriod as exc:
        return str(exc)
    return None


def assets(collection):
    """The local COG assets of no run, every kept Variable's (#911): what a store by period holds."""
    from .writer import _local_cogs

    return _local_cogs(collection, item__reference_time__isnull=True)


def period_assets(collection, start: datetime, period: str):
    return assets(collection).filter(item__time__gte=start, item__time__lt=period_end(start, period))


def fingerprint(rows) -> str:
    """What was written for a period: how many assets, and when the newest last changed."""
    newest = max((row.modified for row in rows), default=None)
    return f"{len(rows)}@{newest.isoformat() if newest else ''}"


def ended_periods(store, now: datetime | None = None, *, period: str | None = None) -> list[datetime]:
    """The starts of the periods holding an asset whose period has ended, oldest first:
    the store's periods, or ``period``'s (a rewrite's, #915)."""
    from django.db.models.functions import Trunc

    period = period or store.period
    if not period:
        return []
    now = now or timezone.now()
    starts = (
        assets(store.collection)
        .annotate(start=Trunc("item__time", period, tzinfo=UTC))
        .values_list("start", flat=True)
        .distinct()
    )
    return sorted(start for start in starts if period_has_ended(start, period, now=now, grace=grace()))


def pending_periods(store, now: datetime | None = None) -> list[datetime]:
    """The ended periods the store has not committed, oldest first."""
    committed = store.committed_period_starts()
    return [start for start in ended_periods(store, now) if start not in committed]


def choose_layout(store) -> bool:
    """Choose the store's period and chunk from the Collection's cadence and grid,
    if not chosen yet; whether the store has them. The grid is the first asset's."""
    if store.period:
        return True
    first = assets(store.collection).order_by("item__time").first()
    if first is None:
        return False
    with values.session(in_unit=values.SOURCE_UNIT) as reading:
        field = reading.field(first)
    layout = wanted_layout(store.collection, height=field.height, width=field.width)
    fields = {"period": layout.period, "chunk_shape": list(layout.chunk)}
    type(store).objects.filter(pk=store.pk).update(**fields)
    for name, value in fields.items():
        setattr(store, name, value)
    return True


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
    """Whether a build would write anything: an ended period uncommitted, or a layout not yet chosen over assets."""
    if not store.period:
        return assets(store.collection).exists()
    return bool(pending_periods(store, now))


def notice_ended_periods(now: datetime | None = None) -> int:
    """Mark stale the store of every Collection without runs on Full Zarr that has
    something to write; make the record of one that has none yet. How many were marked.

    The sweep's first job: a period ends without any event to say so.
    """
    from georiva.core.models import Collection

    from .models import TimeseriesStore

    marked = 0
    collections = Collection.objects.filter(
        timeseries_route=Collection.TimeseriesRoute.FULL_ZARR, is_forecast=False
    ).select_related("catalog__organisation")
    for collection in collections:
        if not assets(collection).exists():
            continue
        store = TimeseriesStore.of(collection)
        if blocked_reason(collection) is None and needs_update(store, now):
            store.mark_stale()
            marked += 1
    return marked


def write_period(store, start: datetime, *, only: str | None = None) -> str | None:
    """Write the period starting at ``start`` into the store in one commit, and record it committed.

    With ``only`` (a Variable's slug), write that Variable alone and leave the
    others' cells as they are: a backfill (#911).

    Returns the snapshot committed, or None when the period has no asset."""
    import zarr

    every = period_assets(store.collection, start, store.period).select_related("item", "variable")
    rows = list((every.filter(variable__slug=only) if only else every).order_by("variable__slug", "item__time"))
    if not rows:
        _record(store, start, rows, snapshot_id=store.committed_snapshot_id)
        return None

    session = repository(store.repo_path, create=True).writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    _write_period_into(root, store, start, rows, every, period=store.period, chunk=tuple(store.chunk_shape), only=only)

    what = f"backfill {only} " if only else ""
    snapshot_id = session.commit(f"{what}{store.period} from {start.isoformat()}")
    _record(store, start, list(every) if only else rows, snapshot_id=snapshot_id)
    logger.info("Timeseries store %s: wrote the %s from %s", store.repo_path, store.period, start)
    return snapshot_id


def _write_period_into(root, store, start: datetime, rows, every, *, period: str, chunk, only=None) -> None:
    """Write the period starting at ``start`` — its ``rows`` — into the open store
    ``root``, uncommitted, by ``period`` in ``chunk``. ``every`` is all the period's
    assets: the slots are their times, every Variable's together."""
    from .writer import _grid

    slots = int(chunk[0])
    # The period's slots are its steps in time order, every Variable's together.
    times = sorted({row.item.time for row in (every if only else rows)})
    if len(times) > slots:
        raise ValueError(
            f"The {period} from {start:%Y-%m-%d} holds {len(times)} steps; the store's period has {slots} "
            "slots. Is the collection's time resolution right?"
        )
    slot = {time: index for index, time in enumerate(times)}

    layout = {"period": period, "slots": slots}
    if root.attrs.get(LAYOUT, layout) != layout:
        raise ValueError(f"The store at {store.repo_path} is laid out as {root.attrs[LAYOUT]}, not {layout}.")
    root.attrs[LAYOUT] = layout

    with values.session(in_unit=values.SOURCE_UNIT) as reading:
        index = None
        for variable, assets_ in groupby(rows, key=lambda row: row.variable):
            assets_ = list(assets_)
            fields = [reading.field(asset) for asset in assets_]
            height, width = _grid(root, fields[0])
            if index is None:
                index = _period_index(root, start, slots)
                span = slice(index * slots, (index + 1) * slots)
                stamps = np.full(slots, NO_TIME, dtype=np.int64)
                stamps[: len(times)] = [epoch_seconds(time) for time in times]
                root[TIME][span] = stamps
            block = np.full((slots, height, width), np.nan, dtype=np.float32)
            for asset, field in zip(assets_, fields, strict=True):
                if field.data.shape != (height, width):
                    raise ValueError(
                        f"{asset.href} is {field.data.shape[0]}×{field.data.shape[1]} cells; the store's grid is "
                        f"{height}×{width}."
                    )
                block[slot[asset.item.time]] = field.data
            _array(root, variable.slug, chunk)[span] = block

    if not only:
        # A Variable the period has no asset of holds nothing for it, not what an earlier write held.
        written = {row.variable.slug for row in rows}
        for name in _variable_arrays(root):
            if name not in written:
                root[name][span] = np.nan


def _record(store, start: datetime, rows, *, snapshot_id: str) -> None:
    committed = dict(store.committed_periods)
    committed[start.isoformat()] = fingerprint(rows)
    fields = {"committed_periods": committed, "committed_snapshot_id": snapshot_id or ""}
    if rows:
        fields["last_commit_at"] = timezone.now()
    type(store).objects.filter(pk=store.pk).update(**fields)
    for name, value in fields.items():
        setattr(store, name, value)


def _period_index(root, start: datetime, slots: int) -> int:
    """The index of the period starting at ``start``, appending it, and its slots, if the store lacks it."""
    from .writer import _coordinate

    index = _coordinate(root, PERIOD, [epoch_seconds(start)])[epoch_seconds(start)]
    periods = root[PERIOD].shape[0]
    if TIME not in root:
        root.create_array(TIME, shape=(0,), chunks=(slots,), dtype="int64", fill_value=NO_TIME, dimension_names=[TIME])
    if root[TIME].shape[0] != periods * slots:
        root[TIME].resize((periods * slots,))
    for name in _variable_arrays(root):
        if root[name].shape[0] != periods * slots:
            root[name].resize((periods * slots, *root[name].shape[1:]))
    return index


def _variable_arrays(root) -> list[str]:
    return [name for name in root.array_keys() if name not in COORDINATES]


def _array(root, name: str, chunk):
    """The Variable's array, made with ``chunk`` if the store has none yet."""
    from zarr.codecs import ZstdCodec

    from georiva.core.values.timeseries_store import GRID

    if name not in root:
        grid = root.attrs[GRID]
        root.create_array(
            name,
            shape=(root[TIME].shape[0], int(grid["height"]), int(grid["width"])),
            chunks=tuple(chunk),
            dtype="float32",
            fill_value=np.nan,
            compressors=[ZstdCodec(level=3)],
            dimension_names=[TIME, "y", "x"],
        )
    return root[name]


def backfill(store, slug: str) -> int:
    """Write kept Variable ``slug`` into every period the store has committed, then
    record it held (#911); commits made. Until then a reader reads it directly."""
    from .writer import _update

    commits = 0
    for start in sorted(store.committed_period_starts()):
        if period_assets(store.collection, start, store.period).filter(variable__slug=slug).exists():
            write_period(store, start, only=slug)
            commits += 1
    _update(store, {"held_variables": sorted({*store.held_variables, slug})})
    if commits:
        logger.info("Timeseries store %s: backfilled %s over %d period(s)", store.repo_path, slug, commits)
    return commits


def bring_up_to_date(store, facts, *, at_most: int | None = None) -> int:
    """Drop every left-out Variable's array, backfill every kept Variable the store
    does not hold, then write the ended periods the store has not committed,
    oldest first — ``at_most`` of them, or all; how many periods were written.

    The update task asks for one (#910): a long archive is a chain of tasks, one
    period each, the next queued while any is left (``writer.needs_update``)."""
    from .writer import drop_left_out, kept_variables

    facts.expect("periods")
    if not choose_layout(store):
        facts.phase("periods", total=0)
        return 0
    drop_left_out(store)
    for slug in sorted(kept_variables(store.collection) - set(store.held_variables)):
        backfill(store, slug)
    starts = pending_periods(store)[:at_most]
    facts.phase("periods", total=len(starts))
    written = 0
    for start in starts:
        facts.advance(0, label=start.isoformat())
        if write_period(store, start) is not None:
            written += 1
        facts["runs_written"] = written
        facts["snapshot_id"] = store.committed_snapshot_id
        facts.advance()
    return written
