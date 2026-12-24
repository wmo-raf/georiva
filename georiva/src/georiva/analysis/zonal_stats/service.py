from __future__ import annotations

import logging
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np
import shapely
from django.db import transaction

from georiva.geoprocessing.zonal import zonal_stats_from_array

if TYPE_CHECKING:
    from datetime import datetime

    from adminboundarymanager.models import AdminBoundary
    from affine import Affine
    from shapely.geometry.base import BaseGeometry

    from georiva.core.models import Asset, Item, Variable

    #: ``(boundary id, geometry)`` pairs in EPSG:4326, the geometry None where it does not parse.
    Shapes = list[tuple[int, BaseGeometry | None]]

logger = logging.getLogger(__name__)

#: How long reading one field from an Upstream store may take in all, in seconds:
#: about twice the slowest first read measured (28 s, GFS, #984).
STORE_READ_SECONDS = 60


#: The last read of each store, by its address, given up on in this process. It
#: runs on until the store's library ends it, holding no slot: while it does, no
#: other read of that store is started here, so retries cannot pile up behind it.
_given_up: dict[str, Future] = {}


class UpstreamNotAnswering(Exception):
    """A Store asset's field could not be read: its Upstream failed, or took too long."""


# ---------------------------------------------------------------------------
# Core computation — Django adapter over geoprocessing.zonal
# ---------------------------------------------------------------------------


def _shape_of(boundary_id, geom):
    """``(boundary id, shapely geometry)`` of a GEOS geometry, None where it does not parse."""
    try:
        return boundary_id, shapely.from_wkb(bytes(geom.wkb))
    except Exception as exc:
        logger.warning("Failed to parse geometry for boundary %s: %s", boundary_id, exc)
        return boundary_id, None


def _stats_of_shapes(data: np.ndarray, transform, crs: str, shapes: Shapes) -> list[dict]:
    """One dict per boundary: ``boundary_id`` + the six stat keys of ``geoprocessing.zonal.mask_and_aggregate``."""
    rows = zonal_stats_from_array(data, transform, crs, shapes)
    for row in rows:
        row["boundary_id"] = row.pop("key")
    return rows


def compute_stats_from_array(
    data: np.ndarray,
    transform,
    crs: str,
    boundaries: list[AdminBoundary],
) -> list[dict]:
    """
    Compute zonal statistics for all boundaries against one 2-D numpy array.

    Thin Django adapter over the shared ``geoprocessing.zonal`` library, which
    reprojects to the raster CRS and does the masking and aggregation.

    Returns one dict per boundary: ``boundary_id`` + six stat keys.
    Boundaries off the grid return all-None stats; one too small to hold a
    cell's centre has the value of the cell it lies in and a ``count`` of 0.
    """
    return _stats_of_shapes(data, transform, crs, [_shape_of(b.pk, b.geom) for b in boundaries])


@dataclass(frozen=True)
class Band:
    """Band 1 of an asset, nodata as NaN, with the georeferencing to cut it by."""

    data: np.ndarray
    transform: Affine
    crs: str


def read_band(asset: Asset) -> Band:
    """Read ``asset``'s field, in its source unit, through the read module (ADR 0046 §10).

    Local or remote, a COG is read by range, never pulled into memory as
    bytes first (ADR 0043 §7); a Store asset from its Upstream store. Read once
    per asset however many boundary levels are computed from it.
    """
    from georiva.core import values

    field = _store_field(asset) if asset.location.is_store else values.field(asset.location)
    return Band(data=field.data, transform=field.transform, crs=field.crs)


def _store_field(asset: Asset):
    """A Store asset's field as held, given :data:`STORE_READ_SECONDS`, from a
    store this process may have open already: opening one is most of the wait.

    Raises ``values.StoreUnreadable`` where the store answers but the field
    cannot be read from it, and :class:`UpstreamNotAnswering` for any other failure.
    """
    from georiva.core import values

    # Asked here: the thread below would need a database connection of its own.
    wanted, written = values.store_slice(asset), asset.modified
    stuck = _given_up.get(wanted.store)
    if stuck is not None:
        if not stuck.done():
            raise UpstreamNotAnswering("an earlier read of this store is still waiting")
        _given_up.pop(wanted.store, None)

    def read():
        with values.session(stores_opened_since=written) as session:
            return session.field(wanted)

    # The store's library bounds each request, not all of them together. A read
    # that overruns is abandoned, and ends when the library's own limits end it.
    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="area-statistics-store")
    reading = pool.submit(read)
    try:
        return reading.result(timeout=STORE_READ_SECONDS)
    except values.StoreUnreadable:
        raise
    except Exception as exc:
        if not reading.done():
            _given_up[wanted.store] = reading
            raise UpstreamNotAnswering(f"no field within {STORE_READ_SECONDS} s") from exc
        raise UpstreamNotAnswering(str(exc)) from exc
    finally:
        pool.shutdown(wait=False)


def compute_stats_from_band(band: Band, shapes: Shapes) -> list[dict]:
    """Zonal statistics of every boundary of one level against one band read by :func:`read_band`."""
    with _shapes_lock:
        return _stats_of_shapes(band.data, band.transform, band.crs, shapes)


def compute_asset_stats(
    asset: Asset, *, overwrite: bool = False, only_level: int | None = None
) -> dict[int, int] | None:
    """
    Compute and save one COG's or Store asset's statistics at every level its collection lists
    that has boundaries loaded, or at ``only_level`` of them. Returns the rows written per level — empty when
    there is no such level — or None when the rows it has are up to date, in
    which case neither the field nor a shape is read. ``overwrite`` computes
    them all the same.

    ``asset`` must be freshly loaded: its ``modified`` is what its rows are
    stamped with.
    """
    levels = [level for level in asset.item.collection.boundary_stats_levels or [] if only_level in (None, level)]
    if not levels:
        return {}
    if not overwrite and has_current_stats(asset, levels):
        return None
    shapes_by_level = {level: shapes for level in levels if (shapes := shapes_of_level(level))}
    if not shapes_by_level:
        return {}

    # Read and computed before the transaction, which then holds only the writes.
    band = read_band(asset)
    rows_by_level = {level: compute_stats_from_band(band, shapes) for level, shapes in shapes_by_level.items()}
    # One transaction for every level, so an Item deleted since dispatch leaves
    # no level's rows behind.
    with transaction.atomic():
        return {
            level: persist_stats(asset.item, asset.variable, rows, as_of=asset.modified)
            for level, rows in rows_by_level.items()
        }


def has_current_stats(asset: Asset, levels: list[int]) -> bool:
    """
    Whether ``asset`` has a row for every boundary loaded at ``levels``, none
    older than the asset. False when no boundary is loaded there.
    """
    from adminboundarymanager.models import AdminBoundary

    from .models import BoundaryZonalStats

    loaded = AdminBoundary.objects.filter(level__in=levels).count()
    if not loaded:
        return False
    current = BoundaryZonalStats.objects.filter(
        time=asset.item.time,
        item=asset.item,
        variable=asset.variable,
        boundary__level__in=levels,
        modified__gte=asset.modified,
    ).count()
    return current == loaded


# ---------------------------------------------------------------------------
# Persistence
# ---------------------------------------------------------------------------


def persist_stats(
    item: Item,
    variable: Variable,
    stats_rows: list[dict],
    as_of: datetime | None = None,
) -> int:
    """
    Bulk upsert BoundaryZonalStats rows for one (item, variable) pair.

    ``as_of`` is the ``modified`` of the asset the rows were computed from, and
    becomes theirs. An asset rewritten while its statistics were being computed
    is then newer than the rows, so they count as out of date rather than as
    describing bytes they never saw. Without it they are stamped with now.

    Returns the number of rows written.
    """
    from .models import BoundaryZonalStats

    if not stats_rows:
        return 0

    objects = [
        BoundaryZonalStats(
            time=item.time,  # hypertable partition key
            item=item,
            variable=variable,
            boundary_id=row["boundary_id"],
            mean=row.get("mean"),
            min=row.get("min"),
            max=row.get("max"),
            sum=row.get("sum"),
            std=row.get("std"),
            count=row.get("count"),
        )
        for row in stats_rows
        if row.get("boundary_id") is not None
    ]

    if not objects:
        return 0

    if as_of is not None:
        for obj in objects:
            obj.modified = as_of
            obj.update_modified = False  # keeps the field from stamping now

    BoundaryZonalStats.objects.bulk_create(
        objects,
        update_conflicts=True,
        unique_fields=["time", "item", "variable", "boundary"],
        # `modified` too: a row older than its asset is stale (#717). A conflict
        # takes the stamp of the row that would have been inserted.
        update_fields=["mean", "min", "max", "sum", "std", "count", "modified"],
    )
    return len(objects)


# ---------------------------------------------------------------------------
# Boundary resolution
# ---------------------------------------------------------------------------


#: One level's shapes in this process, with the boundary ids they were loaded
#: from. shapely holds them compactly: as parsed GeoJSON a country's three
#: levels would take hundreds of MB in every worker process.
_shapes_held: dict[int, tuple[list[int], Shapes]] = {}

#: Held while shapes are loaded or used. A web process answers on several
#: threads, and GEOS builds a prepared geometry's index on first use without a
#: lock of its own: two threads testing cells against one shape at once corrupt
#: memory and end the process.
_shapes_lock = threading.RLock()


def shapes_of_level(level: int) -> Shapes:
    """
    The shapes of the boundaries loaded at ``level``, parsed once per process
    and kept until the level's boundaries change.

    The ids are read every time and tell when that is: a boundary load deletes
    a country's rows and inserts new ones, so the ids differ in every process
    at once, with nothing to announce. A geometry edited in place would go
    unnoticed, and nothing in GeoRiva does that.
    """
    from adminboundarymanager.models import AdminBoundary

    boundaries = AdminBoundary.objects.filter(level=level).order_by("pk")
    with _shapes_lock:
        held = _shapes_held.get(level)
        if held is not None and held[0] == list(boundaries.values_list("pk", flat=True)):
            return held[1]

        shapes = [_shape_of(pk, geom) for pk, geom in boundaries.values_list("pk", "geom")]
        _shapes_held[level] = ([pk for pk, _ in shapes], shapes)
        return shapes


# ---------------------------------------------------------------------------
# Retention — one rule, read by the pruner and the recovery sweep
# ---------------------------------------------------------------------------


def retained_items_q(collection, now, latest_reference_time, prefix: str = "item__"):
    """
    The ``Q`` over an Item's time fields matching what the collection's forecast
    retention keeps; ``None`` when it keeps everything.

    ``sweep_stale_boundary_stats`` deletes what this excludes and
    ``sweep_missing_boundary_stats`` recomputes only what this keeps, so the two
    cannot fight over a row.  ``latest_reference_time`` is the caller's notion of
    "the latest run" (the pruner's: runs with stats; the sweep's: runs with items).
    """
    from django.db.models import Q

    if not collection.is_forecast:
        return None

    kept = Q()
    if not collection.retain_past_forecasts:
        kept &= Q(**{f"{prefix}time__gte": now})
    if collection.retain_latest_run_only and latest_reference_time:
        kept &= Q(**{f"{prefix}reference_time": latest_reference_time})
    return kept or None


# ---------------------------------------------------------------------------
# Availability — what a viewer is offered
# ---------------------------------------------------------------------------


def offered_levels(collection) -> list[int]:
    """
    The boundary levels an area map of ``collection`` is offered at: those it
    lists that have boundaries loaded, none where it is Off. Whether their
    statistics are computed yet does not matter: picking a level computes what
    is missing (ADR 0065 §3).
    """
    from .tasks import loaded_levels

    return loaded_levels(collection) if collection.offers_area_statistics else []


def offered_levels_of(variable: Variable) -> list[int]:
    """The boundary levels ``variable``'s area map is offered at: its collection's
    (:func:`offered_levels`), none where its own area map is off."""
    return offered_levels(variable.collection) if variable.has_area_map else []


def extent_with_values(asset: Asset, level: int, statistic: str) -> list[float] | None:
    """``[west, south, east, north]`` of the boundaries of ``level`` that have
    ``statistic`` for ``asset``, ``None`` when none has. One too small for the
    grid has a mean and no sum."""
    from django.contrib.gis.db.models import Extent

    from .models import BoundaryZonalStats

    extent = BoundaryZonalStats.objects.filter(
        time=asset.item.time,
        item=asset.item,
        variable=asset.variable,
        boundary__level=level,
        **{f"{statistic}__isnull": False},
    ).aggregate(extent=Extent("boundary__geom"))["extent"]
    return list(extent) if extent else None


def tiles_version(asset: Asset, level: int) -> str:
    """
    What an area map's tiles are drawn from, for their address: the bytes the
    rows describe, how many of the boundaries have a value, the boundaries
    loaded and the Variable's conversion to its served unit. A tile cached before any of them changed, by Martin or a
    browser, is then at another address and never shown.
    """
    from adminboundarymanager.models import AdminBoundary
    from django.db.models import Max

    from .models import BoundaryZonalStats

    newest = AdminBoundary.objects.filter(level=level).aggregate(pk=Max("pk"))["pk"]
    variable = asset.variable
    # Rows from before #985 left areas too small for the grid blank. Computed
    # again they have values, and still carry the stamp of the same asset.
    valued = BoundaryZonalStats.objects.filter(
        time=asset.item.time, item=asset.item, variable=variable, boundary__level=level, mean__isnull=False
    ).count()
    return f"{asset.modified.timestamp():.6f}-{valued}-{newest}-{variable.scale}-{variable.offset}"


# ---------------------------------------------------------------------------
# Areas too small for the grid (#985)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SmallAreas:
    """How many of the boundaries of ``level`` hold no cell's centre of a collection's grid."""

    level: int
    small: int
    total: int


def small_areas(collection) -> list[SmallAreas]:
    """
    The boundary levels, of all those loaded, with areas too small for
    ``collection``'s grid, lowest first. Empty too where its grid is not known.

    Counted on the grid of its newest Item to record one, or the coarsest of
    them where its Variables are on several. A harvested Item, virtual ones
    included, does not record its grid, and a store is slow to open, so there it
    is read from the statistics computed at each level: nothing is said of a
    level until it has some, and an area whose one cell has no value is not
    counted.
    """
    from adminboundarymanager.models import AdminBoundary
    from django.db.models import Count

    from georiva.core.models.collection import ADM_LEVEL_CHOICES

    offered = [level for level, _label in ADM_LEVEL_CHOICES]
    loaded = AdminBoundary.objects.filter(level__in=offered).values("level").annotate(total=Count("pk"))
    totals = dict(loaded.order_by("level").values_list("level", "total"))
    grid = _grid_of(collection) if totals else None
    counted = {
        level: _small_on_grid(grid, level) if grid else _small_in_newest_stats(collection, level) for level in totals
    }
    return [SmallAreas(level, small, totals[level]) for level, small in counted.items() if small]


def _grid_of(collection) -> Band | None:
    """The grid ``collection``'s newest Item to record one is read on (``Grid.as_read``), every cell of it 0; None
    without one. Of an Item whose Assets are on several, the coarsest: an area too small on any is too small on
    that one."""
    from django.db.models import Exists, OuterRef, Q
    from rasterio.transform import from_bounds

    from georiva.core.grids import Grid
    from georiva.core.models import Asset

    recorded = Exists(Asset.objects.filter(item=OuterRef("pk"), raster_bounds__isnull=False, width__gt=0))
    item = (
        # Kept copies of an Upstream's files aside, as every harvested Item.
        collection.items.filter(Q(width__gt=0, height__gt=0) | Q(recorded, harvested_by__isnull=True))
        .exclude(bounds=None)
        .order_by("-time")
        .first()
    )
    if item is None:
        return None
    if item.width:
        grid = Grid(tuple(item.grid_bounds), item.crs or "EPSG:4326", item.width, item.height)
    else:
        grid = min((a.grid for a in item.assets.all() if a.grid is not None), key=_cells_per_degree)
    grid = grid.as_read
    zeros = np.broadcast_to(np.float32(0), (grid.height, grid.width))  # one cell in memory, however fine the grid
    return Band(data=zeros, transform=from_bounds(*grid.bounds, grid.width, grid.height), crs=grid.crs)


def _cells_per_degree(grid) -> float:
    """How many of the grid's cells lie in a square degree, on average."""
    west, south, east, north = grid.extent
    return grid.width * grid.height / ((east - west) * (north - south))


def _small_on_grid(grid: Band, level: int) -> int:
    return sum(row["count"] == 0 for row in compute_stats_from_band(grid, shapes_of_level(level)))


def _small_in_newest_stats(collection, level: int) -> int:
    from .models import BoundaryZonalStats

    rows = BoundaryZonalStats.objects.filter(variable__collection=collection, boundary__level=level)
    # The newest with any: rows from before #985 left such areas blank, and may be of a later time.
    newest = rows.filter(count=0).order_by("-time").values("time", "item", "variable").first()
    return rows.filter(**newest, count=0).count() if newest else 0
