"""What a Timeseries store by run (``writer``) and one by period (``periods``) share (ADR 0058).

The local COGs a store copies and their fingerprints, the Variables it keeps,
and the zarr helpers both layouts write with. Both modules import this one, and
neither the other's privates.
"""

from __future__ import annotations

import logging

import numpy as np

from georiva.core import values
from georiva.core.values.timeseries_store import GRID, PERIOD, REFERENCE_TIME, STEP, TIME, repository
from georiva.formats.grid import SPACING_TOLERANCE_CELLS

logger = logging.getLogger(__name__)

#: The coordinate arrays — of a store by run, and of one by period; every other
#: array in the store is a Variable's.
COORDINATES = (REFERENCE_TIME, STEP, PERIOD, TIME)

#: The fingerprint of no asset at all.
NO_ASSETS = "0@"


def local_cogs(collection, *, kept_only: bool = True, **filters):
    """``collection``'s local COGs matching ``filters``: those of the Variables
    kept in its store (#911), or every Variable's unless ``kept_only``."""
    from georiva.core.models import Asset

    if kept_only:
        filters["variable__in_timeseries_store"] = True
    return values.local_cogs(
        Asset.objects.filter(variable__collection=collection, item__collection=collection, **filters)
    )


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


def drop_left_out(store) -> str | None:
    """Drop the array of every Variable left out of the store, in one commit; the snapshot, or None if none was."""
    import zarr

    kept = kept_variables(store.collection)
    held = [slug for slug in store.held_variables if slug in kept]
    snapshot_id = None
    if store.committed_snapshot_id:
        session = repository(store.repo_path).writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        dropped = [name for name in variable_arrays(root) if name not in kept]
        for name in dropped:
            del root[name]
        if dropped:
            snapshot_id = session.commit(f"drop {', '.join(sorted(dropped))}")
            logger.info("Timeseries store %s: dropped %s", store.repo_path, ", ".join(sorted(dropped)))
    fields = {"held_variables": held}
    if snapshot_id:
        fields["committed_snapshot_id"] = snapshot_id
    update(store, fields)
    return snapshot_id


def update(store, fields: dict) -> None:
    """Save ``fields`` on the store's record, and in memory."""
    type(store).objects.filter(pk=store.pk).update(**fields)
    for name, value in fields.items():
        setattr(store, name, value)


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
    """Refuse a field that is not on the store's grid: it would be answered for at other places than its own.

    Variables of one Collection may be on grids of their own (``core.grids``); one store holds one."""
    held = root.attrs[GRID]
    height, width = int(held["height"]), int(held["width"])
    where = f"{asset.href} ({asset.variable.slug})"
    advice = "Leave its Variable out of the timeseries store, or rebuild the store if every Variable has changed grid."
    if field.data.shape != (height, width):
        raise ValueError(
            f"{where} is {field.height}×{field.width} cells; the store's grid is {height}×{width}. {advice}"
        )
    mine, theirs = np.array(list(field.transform)[:6]), np.array(held["transform"][:6])
    a, _, _, _, e, _ = theirs
    # Judged at both ends of the grid, in cells: the rounding of a file's coordinates is a small part of one.
    corners = np.array([[0, 0, 1], [width, height, 1]]).T
    apart = np.abs((mine - theirs).reshape(2, 3) @ corners) / np.abs([[a], [e]])
    if field.crs != held["crs"] or apart.max() > SPACING_TOLERANCE_CELLS:
        raise ValueError(f"{where} is on other cells than the store's, as many of them. {advice}")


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
