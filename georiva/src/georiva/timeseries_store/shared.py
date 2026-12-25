"""What a Timeseries store by run (``writer``) and one by period (``periods``) share (ADR 0058).

The local COGs a store copies and their fingerprints, the Variables it keeps,
and the zarr helpers both layouts write with. Both modules import this one, and
neither the other's privates.
"""

from __future__ import annotations

import logging
from itertools import islice

import numpy as np
from django.utils.dateparse import parse_datetime

from georiva.core import values
from georiva.core.values.timeseries_store import GRID, PERIOD, REFERENCE_TIME, STEP, TIME, repository
from georiva.formats.grid import SPACING_TOLERANCE_CELLS

from . import refusals
from .refusals import AT, FAILING, VARIABLES

logger = logging.getLogger(__name__)

#: The coordinate arrays — of a store by run, and of one by period; every other
#: array in the store is a Variable's.
COORDINATES = (REFERENCE_TIME, STEP, PERIOD, TIME)

#: The fingerprint of no asset at all.
NO_ASSETS = "0@"

#: The fingerprint of a run or period a backfill passed over: no assets have it, so it is read directly until it is
#: written whole, even once its assets are those it was committed over again.
PASSED_OVER = ""

#: The longest reason kept of what could not be written: a pointer to what is wrong, not the whole story.
WHY_LENGTH = 500


def local_cogs(collection, *, kept_only: bool = True, leaving_out=(), **filters):
    """``collection``'s local COGs matching ``filters``: those of the Variables
    kept in its store (#911), or every Variable's unless ``kept_only``; less the
    Variables whose slugs are in ``leaving_out``."""
    from georiva.core.models import Asset

    if kept_only:
        filters["variable__in_timeseries_store"] = True
    assets = Asset.objects.filter(variable__collection=collection, item__collection=collection, **filters)
    if leaving_out:
        assets = assets.exclude(variable__slug__in=list(leaving_out))
    return values.local_cogs(assets)


def fingerprints(collection, group, **filters) -> dict:
    """The fingerprint of ``collection``'s local COGs matching ``filters``, by
    ``group`` (an expression): how many, and when the newest last changed.

    Over every Variable's COGs, kept in the store or not, so keeping or leaving
    one out changes no fingerprint. A group without assets is absent: its
    fingerprint is :data:`NO_ASSETS`."""
    from django.db.models import Count, Max

    rows = (
        local_cogs(collection, kept_only=False, **filters)
        .order_by()
        .annotate(group=group)
        .values("group")
        .annotate(count=Count("pk"), newest=Max("modified"))
    )
    return {row["group"]: f"{row['count']}@{row['newest'].isoformat()}" for row in rows}


def kept_variables(collection) -> set[str]:
    """The slugs of ``collection``'s Variables kept in its store."""
    return set(collection.variables.filter(in_timeseries_store=True).values_list("slug", flat=True))


def refused_variables(store) -> dict[str, str]:
    """The kept Variables that could not be backfilled, being on another grid than the store's, by slug: why.
    One is tried again once its files there change."""
    entries = store.refused.get(VARIABLES, {})
    if not entries:
        return {}
    kept = kept_variables(store.collection)
    return {
        slug: entry["why"]
        for slug, entry in entries.items()
        if slug in kept and entry["over"] == _files_of(store, slug, entry["at"])
    }


def written_variables(store) -> set[str]:
    """The slugs of the Variables written in the store: those kept in it, less those it had to refuse."""
    return kept_variables(store.collection) - set(refused_variables(store))


def refuse_variable(store, slug: str, items: dict, why: str) -> None:
    """Remember that ``slug`` cannot be written, judged over its files of ``items`` (a filter of Assets)."""
    at = {name: value.isoformat() for name, value in items.items()}
    entry = {"at": at, "over": _files_of(store, slug, at), "why": why}
    logger.warning("Timeseries store %s: %s is left out of it: %s", store.repo_path, slug, why)
    update(store, {"refused": {**store.refused, VARIABLES: {**store.refused.get(VARIABLES, {}), slug: entry}}})


def _files_of(store, slug: str, at: dict) -> str:
    from django.db.models import Count, Max

    found = local_cogs(store.collection, kept_only=False, variable__slug=slug, **at).aggregate(
        count=Count("pk"), newest=Max("modified")
    )
    return f"{found['count']}@{found['newest'].isoformat() if found['newest'] else ''}"


def judged_over(store, states: dict) -> dict:
    """What a refusal is judged over, by start: the run's or period's own ``states`` and the Variables written."""
    written = ",".join(sorted(written_variables(store)))
    return {at: f"{state} {written}" for at, state in states.items()}


def noted_starts(store) -> set:
    """The runs or periods the record has a refusal or a failure of, standing or not."""
    return {parse_datetime(stamp) for kept in (AT, FAILING) for stamp in store.refused.get(kept, {})}


def note_failure(store, at, *, states: dict, why: str) -> None:
    """Remember that the run or period at ``at`` could not be written, why, and when to try it again."""
    entries = refusals.with_failure(
        store.refused.get(FAILING, {}), at, judged_over(store, states), why[:WHY_LENGTH], waits=store.BACKOFF
    )
    logger.warning("Timeseries store %s: %s could not be written: %s", store.repo_path, at.isoformat(), why)
    update(store, {"refused": {**store.refused, FAILING: entries}})


def forget_failure(store, at) -> None:
    """The run or period at ``at`` was written, or refused for its grid: it is not to be tried again."""
    entries = store.refused.get(FAILING, {})
    if at.isoformat() not in entries:
        return
    kept = {stamp: entry for stamp, entry in entries.items() if stamp != at.isoformat()}
    refused = {name: value for name, value in store.refused.items() if name != FAILING}
    update(store, {"refused": {**refused, **({FAILING: kept} if kept else {})}})


def forget_failures(store) -> None:
    """Have every run or period that could not be written tried again now: what it could not be written in changed."""
    if FAILING in store.refused:
        update(store, {"refused": {name: value for name, value in store.refused.items() if name != FAILING}})


def read_fields(reading, assets, *, beat) -> list:
    """The field of each of ``assets`` (:func:`read_field`), with a ``beat`` after each."""
    fields = []
    for asset in assets:
        fields.append(read_field(reading, asset))
        beat()
    return fields


def read_field(reading, asset):
    """The asset's field, or :class:`.refusals.Unwritable` when its file is what is wrong: missing, or not readable.

    Storage that does not answer is no file's fault: its own error is raised, and the store fails. GDAL says the same
    of a file it could not fetch as of one it cannot decode, so a file is blamed only once storage has served every
    byte of it, and it still could not be read."""
    from rasterio.errors import RasterioError

    unreadable = (RasterioError, FileNotFoundError, ValueError)  # rasterio's CRSError is a ValueError
    try:
        return reading.field(asset)
    except unreadable as exc:
        where = f"{asset.href} ({asset.variable.slug})"
        if not asset.location.is_stored():
            raise refusals.Unwritable(f"{where} is not in storage.") from exc
        asset.location.fetch()
    try:
        return reading.field(asset)
    except unreadable as exc:
        raise refusals.Unwritable(f"{where} cannot be read: {exc}") from exc


def is_emptied(store) -> bool:
    """Whether the store has a grid but nothing on it: all it held was dropped."""
    return (
        bool(store.committed_snapshot_id)
        and not store.committed_periods
        and all(store.committed_run_assets.get(stamp) == NO_ASSETS for stamp in store.committed_runs)
    )


def let_go_of_grid_if_empty(store) -> None:
    """Have a store holding nothing any more take the grid of what is written next: the one it had is nobody's.
    What was refused for that one is tried again, and its repository is written afresh."""
    if not is_emptied(store):
        return
    logger.info("Timeseries store %s: nothing is left on its grid; it takes the next one's", store.repo_path)
    failing = {name: value for name, value in store.refused.items() if name == FAILING}
    update(store, {"committed_snapshot_id": "", "refused": failing})


def refuse(store, at, *, states: dict, held, why: str) -> None:
    """Remember that the run or period at ``at`` was not written, and why."""
    forget_failure(store, at)
    over = judged_over(store, states)
    entries = store.refused.get(AT, {})
    entries = refusals.with_refusal(
        entries, at, over.get(at, ""), why, stands=refusals.standing(entries, over), held=held
    )
    logger.warning("Timeseries store %s: %s is left out of it: %s", store.repo_path, at.isoformat(), why)
    update(store, {"refused": {**store.refused, AT: entries}})


def drop_left_out(store) -> str | None:
    """Drop the array of every Variable left out of the store, in one commit; the snapshot, or None if none was."""
    import zarr

    kept = written_variables(store)
    held = [slug for slug in store.held_variables if slug in kept]
    snapshot_id = None
    if store.committed_snapshot_id:
        session = repository(store.repo_path).writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        dropped = [name for name in variable_arrays(root) if name not in kept]
        for name in dropped:
            del root[name]
        if dropped:
            snapshot_id = commit(store, session, f"drop {', '.join(sorted(dropped))}")
            logger.info("Timeseries store %s: dropped %s", store.repo_path, ", ".join(sorted(dropped)))
    fields = {"held_variables": held}
    if snapshot_id:
        fields["committed_snapshot_id"] = snapshot_id
    update(store, fields)
    return snapshot_id


def backfill_missing(store, facts, backfill, *, then: str) -> None:
    """``backfill(store, slug, facts)`` every written Variable the store does not hold, in a phase of its own, before
    the phase named ``then``."""
    missing = sorted(written_variables(store) - set(store.held_variables))
    facts.expect(*(["backfill"] if missing else []), then)
    if not missing:
        return
    facts.phase("backfill", total=len(missing))
    for slug in missing:
        backfill(store, slug, facts)
        facts.advance()


def update(store, fields: dict) -> None:
    """Save ``fields`` on the store's record, and in memory, as long as the build holds it (``save_build``)."""
    store.save_build(**fields)


def commit(store, session, message: str) -> str:
    """Commit what ``session`` wrote, as long as the build holds the store; the snapshot."""
    store.require_claim()
    return session.commit(message)


def write_in_turn(store, facts, turns, *, phase: str, total: int, note, refuse) -> int:
    """Write up to ``total`` of ``turns`` — ``(start, write)`` of each run or period, the next asked for once the one
    before is settled — in ``phase``; how many were written. One that cannot be is noted (``note(start, why)``), one
    on another grid refused (``refuse(start, why)``)."""
    facts.phase(phase, total=total)
    written = refused = failing = 0
    for start, write in islice(turns, total):
        facts.advance(0, label=start.isoformat())
        try:
            if write() is not None:
                written += 1
            forget_failure(store, start)
        except refusals.Unwritable as failed:
            note(start, str(failed))
            failing += 1
            facts.count("failing", failing)
        except refusals.OffGrid as off:
            refuse(start, str(off))
            refused += 1
            facts.count("refused", refused)
        facts["runs_written"] = written
        facts["snapshot_id"] = store.committed_snapshot_id
        facts.advance()
    return written


def grid(root, field) -> tuple[int, int]:
    """The store's grid, set from ``field`` by the first write: every array in it is on that one, and
    :func:`require_grid` refuses a field on another."""
    if GRID not in root.attrs:
        root.attrs[GRID] = {
            "transform": list(field.transform)[:6],
            "crs": field.crs,
            "height": field.height,
            "width": field.width,
        }
    held = root.attrs[GRID]
    return int(held["height"]), int(held["width"])


def require_grid(root, asset, field) -> None:
    """Refuse (:class:`.refusals.OffGrid`) a field that is not on the store's grid: it would be answered for at
    other places than its own.

    Variables of one Collection may be on grids of their own (``core.grids``); one store holds one."""
    held = root.attrs[GRID]
    height, width = int(held["height"]), int(held["width"])
    where = f"{asset.href} ({asset.variable.slug})"
    if field.data.shape != (height, width):
        raise refusals.OffGrid(f"{where} is {field.height}×{field.width} cells; the store's grid is {height}×{width}.")
    mine, theirs = np.array(list(field.transform)[:6]), np.array(held["transform"][:6])
    a, _, _, _, e, _ = theirs
    # Judged at both ends of the grid, in cells: the rounding of a file's coordinates is a small part of one.
    corners = np.array([[0, 0, 1], [width, height, 1]]).T
    apart = np.abs((mine - theirs).reshape(2, 3) @ corners) / np.abs([[a], [e]])
    if field.crs != held["crs"] or apart.max() > SPACING_TOLERANCE_CELLS:
        near = field.crs == held["crs"] and apart.max() < 1
        raise refusals.OffGrid(
            f"{where} is on other cells than the store's, as many of them"
            + (
                ", less than a cell away: as a global grid's files from before and after the upgrade that corrected "
                "where they are placed."
                if near
                else "."
            )
        )


def coordinate(root, name: str, wanted: list[int]) -> dict[int, int]:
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


def no_beat() -> None:
    """The ``beat`` of a write nobody is watching."""


def write_tiles(array, at, block, *, beat) -> None:
    """Write ``block`` into a Variable's ``array`` at ``at`` of its first axis, one row of tiles at a time, with a
    ``beat`` after each: a long period on a large grid is gigabytes, and takes minutes to put."""
    for top in range(0, block.shape[-2], array.chunks[-2]):
        rows = slice(top, top + array.chunks[-2])
        array[at, ..., rows, :] = block[..., rows, :]
        beat()


def variable_arrays(root) -> list[str]:
    """The names of the store's Variable arrays: every array but the coordinates."""
    return [name for name in root.array_keys() if name not in COORDINATES]


def variable_array(root, name: str, chunk, *, shape: tuple, dimension_names: list[str]):
    """The Variable's array, made ``shape`` with ``chunk`` if the store has none yet."""
    from zarr.codecs import ZstdCodec

    if name not in root:
        root.create_array(
            name,
            shape=shape,
            chunks=tuple(chunk),
            dtype="float32",
            fill_value=np.nan,
            compressors=[ZstdCodec(level=3)],
            dimension_names=dimension_names,
        )
    return root[name]
