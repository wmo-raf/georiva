"""Where the cells of an Asset's raster are, and what its Item says of them (#1074).

Several files can fill one Item, each with some of its Variables and on a grid of its own, so the grid is
each **Asset's** to say: ``raster_bounds``, ``crs``, ``width`` and ``height``. Ask ``asset.grid`` for where its
cells are and ``asset.extent`` for the area it covers in longitude and latitude; never the Item.

It is where the cells are **in the file**, as STAC says it of the file. ``core.values`` lays one kept on longitudes
0..360 out from 180 west as it reads it, so what is set beside values read is ``asset.grid.as_read`` (#1077).

The **Item** sums its Assets up, and :func:`settle` is the one place that writes it, whenever an Asset is written
or removed:

- ``bounds`` covers every Asset. The Collection's extent follows it.
- ``width``, ``height``, ``raster_bounds`` and ``resolution_x/y`` are the grid all its Assets share. Where they are
  on several, or the Assets are copies of an Upstream's files, all five are empty.
- ``crs`` is the one they share, or "" where they are in several.

An Asset written before grids were recorded says none (``raster_bounds`` is null). Its Item then speaks for it, as
it did, as long as the two are of one size: an Item already filled by files on two grids describes the last file's.
Before :func:`settle` changes what an Item says, it writes that down on the Assets the Item was speaking for.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from django.db import connections, transaction

#: Everything an Item says that :func:`settle` writes.
ITEM_FIELDS = ("bounds", "raster_bounds", "crs", "width", "height", "resolution_x", "resolution_y")


@dataclass(frozen=True)
class Grid:
    """A raster's cells: ``bounds``, its outer edges (west, south, east, north) in ``crs``, and how many it has."""

    bounds: tuple[float, float, float, float]
    crs: str
    width: int
    height: int

    @property
    def resolution(self) -> tuple[float, float]:
        """The size of a cell, across and down, in the units of ``crs``."""
        west, south, east, north = self.bounds
        return abs((east - west) / self.width), abs((north - south) / self.height)

    @property
    def extent(self) -> list[float]:
        """The area it covers in longitude and latitude, cut to -180..180 and -90..90."""
        return extent_of(self.bounds, self.crs)

    @property
    def as_read(self) -> Grid:
        """Where the cells are of what ``core.values`` reads from it. A recorded grid is the file's own, and one kept
        on longitudes 0..360 is read from 180 west (#1077): anything set beside values read is set beside this."""
        from rasterio.crs import CRS
        from rasterio.transform import from_bounds

        from .values.longitudes import laid_out_from_180_west

        own = from_bounds(*self.bounds, self.width, self.height)
        laid_out = laid_out_from_180_west(own, CRS.from_user_input(self.crs), self.width, self.height)
        if laid_out is None:
            return self
        columns, transform = laid_out
        _west, south, _east, north = self.bounds
        east = transform.c + transform.a * len(columns)
        return Grid((transform.c, south, east, north), self.crs, len(columns), self.height)

    @property
    def crs_label(self) -> str:
        from .raster_crs import label

        return label(self.crs)

    def same_as(self, other: Grid) -> bool:
        """Whether both have the same cells, to within the rounding of a file's coordinates."""
        from georiva.formats.grid import same_grid

        return self == other or same_grid(vars(self), vars(other))


def extent_of(bounds, crs) -> list[float]:
    from georiva.geoprocessing.placement import wgs84_extent

    return wgs84_extent(bounds, crs)


def recorded(bounds, crs: str, width: int | None = None, height: int | None = None) -> dict:
    """What an Asset records of the raster written for it or, without a size, of the area its shapes were drawn
    over."""
    from georiva.geoprocessing.placement import turned

    return {"raster_bounds": list(turned(bounds, crs)), "crs": crs, "width": width, "height": height}


def several_grids(item, assets: Iterable | None = None) -> bool:
    """Whether ``item``'s rasters are known to be on more than one grid, so that what is said of one is not true of
    another. Asked of ``assets``, or of ``item.assets.all()``: prefetch them for a list."""
    rasters = [asset for asset in (item.assets.all() if assets is None else assets) if asset.width]
    grids = [asset.grid for asset in rasters]
    known = [grid for grid in grids if grid is not None]
    if any(not grid.same_as(known[0]) for grid in known[1:]):
        return True
    # One that records no grid, of another size than its Item, or than the others where the Item says none.
    sizes = {(asset.width, asset.height) for asset in rasters}
    return len(sizes) > 1 or bool(item.width and sizes and sizes != {(item.width, item.height)})


def grid_labels(item, assets) -> list[tuple[str, Grid]]:
    """``(names, grid)`` of each grid ``item``'s ``assets`` are on, for a page: the Variables on it, by name. Empty
    where they are on one, which the Item says itself."""
    assets = list(assets)
    if not several_grids(item, assets):
        return []
    found: list[tuple[list[str], Grid]] = []
    for asset in assets:
        grid = asset.grid
        if grid is None:
            continue
        names = next((names for names, held in found if held.same_as(grid)), None)
        if names is None:
            found.append(([asset.variable.name], grid))
        elif asset.variable.name not in names:
            names.append(asset.variable.name)
    return [(", ".join(names), grid) for names, grid in found]


def settle(row, asset=None, *, added: bool = False) -> None:
    """Make Item ``row`` say what is true of its Assets.

    Call it after the write that changed them, in the same transaction, with ``row`` read under its lock:
    two files filling one Item then each see what the other wrote. ``asset`` is the one written, ``added`` whether
    it is new. The Collection is asked to narrow where the Item now covers less (``item_moved``), except when
    the Item had no Asset before: where it was said to be then was never recorded of the Collection.
    """
    if asset is not None and _says(row, asset):
        return
    from .extent_recalculation import item_moved
    from .models import Asset

    assets = list(Asset.objects.filter(item_id=row.pk).order_by("pk"))
    for other in assets:
        other.item = row
        if other.raster_bounds is None and (grid := other.grid) is not None:
            own = recorded(grid.bounds, grid.crs, grid.width, grid.height)
            Asset.objects.filter(pk=other.pk).update(**own)
            for name, value in own.items():
                setattr(other, name, value)
    if not any(other.raster_bounds for other in assets):
        return
    said = _said_by(row, assets, asset)
    was = row.bounds
    changed = [name for name, value in said.items() if getattr(row, name) != value]
    if not changed:
        return
    for name in changed:
        setattr(row, name, said[name])
    row.save(update_fields=changed)
    if "bounds" in changed and not (added and len(assets) == 1):
        item_moved(row, was)


def _says(row, asset) -> bool:
    """Whether the Item already says exactly the grid of ``asset``: it then says it of every other Asset too."""
    if not row.width or not asset.width:
        return False
    size = (row.width, row.height, row.crs)
    return (
        size == (asset.width, asset.height, asset.crs)
        and list(row.grid_bounds or ()) == list(asset.raster_bounds)
        and row.bounds == asset.extent
    )


def _said_by(row, assets, written) -> dict:
    """What the Item says of ``assets``, at least one of which records where it is."""
    placed = [asset for asset in assets if asset.raster_bounds]
    rasters = [asset for asset in placed if asset.width]
    if written is not None:
        # Of grids equal to within rounding, the last one written speaks.
        rasters.sort(key=lambda asset: asset.pk != written.pk)
    grids = [asset.grid for asset in rasters]
    copies = bool(rasters) and all(asset.harvested_by_id for asset in rasters)
    shared = bool(grids) and all(grid.same_as(grids[0]) for grid in grids[1:])
    # An Asset that says nowhere of itself: a Remote one, or one from before the record on another grid than its Item's.
    silent = [asset for asset in assets if not asset.raster_bounds]
    shared = shared and not any(asset.width for asset in silent)

    if shared:
        extents = [grids[0].extent, *(asset.extent for asset in placed if not asset.width)]
    else:
        extents = [asset.extent for asset in placed]
    if (silent or copies) and row.bounds:
        # What the Item said is all that is known of where those are; an Upstream's own statement stands.
        extents.append(row.bounds)
    several = {asset.crs for asset in rasters or placed}

    said = dict.fromkeys(ITEM_FIELDS)
    said["bounds"] = [edge(sides) for edge, sides in zip((min, min, max, max), zip(*extents, strict=True), strict=True)]
    said["crs"] = several.pop() if len(several) == 1 else ""
    if shared and not copies:
        grid = grids[0]
        said["width"], said["height"] = grid.width, grid.height
        if list(grid.bounds) != grid.extent:
            said["raster_bounds"] = list(grid.bounds)
        # A derived product's Item never said a resolution.
        if "derivation" not in (row.properties or {}):
            said["resolution_x"], said["resolution_y"] = grid.resolution
    return said


def settle_items(item_pks: Iterable[int]) -> int:
    """:func:`settle` each of these Items that an Asset was removed from, where that can change what it says: one
    on several grids. How many were asked."""
    from django.db.models import Exists, OuterRef

    from .extent_recalculation import moves_asked_once
    from .models import Asset, Item

    placed = Asset.objects.filter(item=OuterRef("pk"), raster_bounds__isnull=False)
    # An Item that says a size says it of all its Assets, whichever of them went.
    pks = Item.objects.filter(Exists(placed), pk__in=list(item_pks), width__isnull=True).values_list("pk", flat=True)
    asked = 0
    with moves_asked_once():
        for pk in list(pks):
            with transaction.atomic():
                row = Item.objects.select_for_update(of=("self",)).select_related("collection").filter(pk=pk).first()
                if row is not None:
                    settle(row)
                    asked += 1
    return asked


def latest_asset(variable):
    """The Asset of ``variable`` in its Collection's latest Item that has one, or ``None``."""
    from django.db.models import Exists, OuterRef

    from .models import Asset, Item

    held = Asset.objects.filter(item=OuterRef("pk"), variable=variable)
    item = Item.objects.filter(Exists(held), collection_id=variable.collection_id).order_by("-time", "-pk").first()
    if item is None:
        return None
    assets = list(item.assets.filter(variable=variable))
    # Where it has several (a raster and what was drawn from it), the one that says a grid.
    return next((asset for asset in assets if asset.grid is not None), assets[0] if assets else None)


# =============================================================================
# An Asset removed, its Item kept
# =============================================================================

#: Items per task.
CHUNK_SIZE = 500

_BUFFER_ATTR = "_georiva_items_to_settle"


class _Pending:
    """The Items one transaction has deleted Assets of, sent on its commit."""

    def __init__(self, using: str):
        self.using = using
        self.item_ids: set[int] = set()

    def flush(self):
        from .tasks import settle_item_grids

        connection = connections[self.using]
        if getattr(connection, _BUFFER_ATTR, None) is self:
            delattr(connection, _BUFFER_ATTR)
        pks = sorted(self.item_ids)
        for start in range(0, len(pks), CHUNK_SIZE):
            settle_item_grids.delay(pks[start : start + CHUNK_SIZE])


def asset_deleted(sender, instance, using, origin=None, **kwargs):
    """The ``post_delete`` receiver of Asset. One that says no size changes nothing its Item says."""
    from .models import Asset, Variable

    if not (instance.raster_bounds or instance.width):
        return
    # What began the delete. An Item, or what holds Items, takes them with it: nothing is left to settle.
    if origin is not None and getattr(origin, "model", type(origin)) not in (Asset, Variable):
        return
    connection = connections[using]
    pending = getattr(connection, _BUFFER_ATTR, None)
    # A rollback drops the flush and leaves the buffer: one whose flush is no longer pending is stale.
    if pending is None or not any(func == pending.flush for _, func, _ in connection.run_on_commit):
        pending = _Pending(using)
        setattr(connection, _BUFFER_ATTR, pending)
        pending.item_ids.add(instance.item_id)
        # Robust: the Asset is gone whether or not the broker answers.
        transaction.on_commit(pending.flush, using=using, robust=True)
    pending.item_ids.add(instance.item_id)
