"""GeoRiva's ``load_collection``: a published collection as a lazy data cube (ADR 0066 §16).

The cube is an ``xarray.DataArray`` with openEO's dimension names ``t, y, x``,
backed by dask: nothing is read until it is computed, and then each time step is
read through ``core.values`` in the reading session the run opened — so a local
COG, a Remote COG and a Store asset are all read the same way, and the values
guard holds.

It reads in the unit it is given (``units``), never one it infers: a product fills
that argument with the Variable's served unit when the product is created, so it
is part of the product's digest, and an admin changing the served unit later
changes no product's output (ADR 0066 §16, ADR 0046 §13). The cube's ``units``
attribute says it. The Variable's ``time_statistic``, ``statistic_window`` and ``statistic_reset_hours`` ride
along as attributes, so a later step can tell a running total from an
instantaneous field without asking the catalog again. So does how long the collection's
periods are (``time_resolution``), so a total over a window can tell a missing one; not for a
forecast run, whose steps may widen as it goes.

A product reads only collections its organisation can see: all of its own, and
the ``public`` collections of other organisations (``Collection.objects.readable_by_org``).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import numpy as np

from georiva.formats.grid import SPACING_TOLERANCE_CELLS
from georiva.geoprocessing.placement import is_geographic

from .processes import Field, Group, Kind, UnitRule, process

#: The cube's dimensions, in openEO's names.
DIMS = ("t", "y", "x")
#: The attribute saying how long the periods of a cube's steps are, as a ``Collection.time_resolution``.
TIME_RESOLUTION = "time_resolution"


class CollectionNotFound(LookupError):
    """``load_collection`` was given an id no collection of the organisation answers."""


@dataclass(frozen=True)
class CollectionRef:
    """Which collection a ``load_collection`` reads."""

    catalog: str
    collection: str
    #: Another organisation's slug; ``None`` for the running organisation's own.
    organisation: str | None = None

    @classmethod
    def parse(cls, collection_id: str) -> CollectionRef:
        """``"<catalog>/<collection>"`` of the running organisation, or
        ``"<organisation>/<catalog>/<collection>"`` of another, by slug."""
        parts = str(collection_id).split("/")
        if len(parts) not in (2, 3) or not all(parts):
            raise CollectionNotFound(
                "A collection id is '<catalog>/<collection>', or '<organisation>/<catalog>/<collection>' for "
                f"another organisation's, not {collection_id!r}"
            )
        if len(parts) == 3:
            return cls(parts[1], parts[2], organisation=parts[0])
        return cls(parts[0], parts[1])


def find_collection(organisation, collection_id: str):
    """The collection ``collection_id`` names, if ``organisation`` may read it."""
    from georiva.core.models import Collection

    ref = CollectionRef.parse(collection_id)
    owner = {"catalog__organisation__slug": ref.organisation} if ref.organisation else {}
    if not owner:
        owner = {"catalog__organisation": organisation}
    found = (
        Collection.objects.readable_by_org(organisation)
        .filter(catalog__slug=ref.catalog, slug=ref.collection, **owner)
        .select_related("catalog", "catalog__organisation")
        .first()
    )
    if found is None:
        raise CollectionNotFound(f"No collection {collection_id!r} this organisation can read")
    return found


def find_variable(collection, bands=None):
    """The Variable a load reads: the one band named, or the collection's only Variable."""
    variables = list(collection.variables.select_related("unit", "source_unit"))
    if bands:
        if len(bands) != 1:
            raise ValueError("load_collection reads one band (Variable) at a time")
        named = [v for v in variables if v.slug == bands[0]]
        if not named:
            raise CollectionNotFound(f"Collection {collection.slug!r} has no Variable {bands[0]!r}")
        return named[0]
    if len(variables) != 1:
        raise ValueError(f"Collection {collection.slug!r} has {len(variables)} Variables; name one in bands")
    return variables[0]


def _instant(value) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        moment = value
    else:
        # The parser hands a temporal extent's ends over as its own objects; their text is ISO 8601.
        moment = datetime.fromisoformat(str(getattr(value, "root", value)).replace("Z", "+00:00"))
    if moment.tzinfo is None:
        from datetime import UTC

        moment = moment.replace(tzinfo=UTC)
    return moment


def temporal_bounds(temporal_extent) -> tuple[datetime | None, datetime | None]:
    """openEO's ``[start, end)`` interval; either end may be open (``None``)."""
    if temporal_extent is None:
        return None, None
    ends = list(getattr(temporal_extent, "root", temporal_extent))
    if len(ends) != 2:
        raise ValueError(f"A temporal extent is [start, end], not {temporal_extent!r}")
    return _instant(ends[0]), _instant(ends[1])


def load_inputs(collection, variable, temporal_extent=None, reference_time=None) -> list:
    """The ``(item, asset)`` pairs a load reads, in time order: what it is derived from.

    One readable asset of ``variable`` per Item whose time is in ``temporal_extent``,
    of the forecast run at ``reference_time`` when one is named: a forecast is loaded
    one run at a time. The engine resolves a run's inputs with this too, so the
    lineage it writes is exactly what the cube read.
    """
    from georiva.core import values
    from georiva.core.models import Asset

    start, end = temporal_bounds(temporal_extent)
    assets = values.readable(Asset.objects.filter(item__collection=collection, variable=variable))
    if start is not None:
        assets = assets.filter(item__time__gte=start)
    if end is not None:
        assets = assets.filter(item__time__lt=end)
    if reference_time is not None:
        assets = assets.filter(item__reference_time=_instant(reference_time))
    elif assets.exclude(item__reference_time=None).exists():
        raise ValueError(f"{collection.name} is a forecast: name the run it loads (reference_time)")
    assets = assets.select_related("item", "variable").order_by("item__time", "item__reference_time")
    return [(asset.item, asset) for asset in assets]


def reduction(width: int, max_width: int | None) -> int:
    """Read every how-many-th cell, so a field ``width`` cells wide is at most ``max_width`` wide."""
    if not max_width or width <= max_width:
        return 1
    return -(-width // max_width)


def _grid(asset) -> tuple[np.ndarray, np.ndarray] | None:
    """Cell-centre ``(y, x)`` coordinates of an Asset's grid, row 0 north; ``None`` when it records none.

    A COG we wrote says its grid (``Asset.grid``), given here as its values are read (``Grid.as_read``); a Remote
    COG or a Store asset does not, and its grid is the one its values are read on (:func:`_field_grid`).
    """
    if asset.grid is None:
        return None
    grid = asset.grid.as_read
    _require_degrees(grid.crs)
    west, _south, _east, north = grid.bounds
    dx, dy = grid.resolution
    x = west + dx * (np.arange(grid.width) + 0.5)
    y = north - dy * (np.arange(grid.height) + 0.5)
    return y, x


def _same_cells(one, other) -> bool:
    """Whether two grids' ``(y, x)`` name the same places, to within the rounding of their coordinates."""
    return _apart(one, other) <= SPACING_TOLERANCE_CELLS


def _apart(one, other) -> float:
    """How far apart two grids' ``(y, x)`` are at most, in cells of the first; infinite where one has more cells."""
    furthest = 0.0
    for mine, theirs in zip(one, other, strict=True):
        if len(mine) != len(theirs):
            return np.inf
        # A single row or column does not say how high or wide it is: one of a degree, then.
        cell = abs(mine[-1] - mine[0]) / (len(mine) - 1) if len(mine) > 1 else 1.0
        furthest = max(furthest, np.abs(mine - theirs).max() / cell)
    return furthest


def _described(grid) -> str:
    y, x = grid
    return f"{len(x)} × {len(y)} cells from {x[0]:g}, {y[0]:g} to {x[-1]:g}, {y[-1]:g}"


def on_grid_of(field, other, *, names=("the first field", "the second")):
    """``other``, on ``field``'s own ``y`` and ``x``, so the two combine cell by cell; refused when it is on
    another grid, ``names`` saying which two in words.

    The coordinates of a product's output are worked out again from the edges it was stored with, and can come
    back a rounding away from those of the data it was made from. xarray matches coordinates bit for bit, and
    drops the rows that differ.
    """
    if not all(axis in cube.coords for cube in (field, other) for axis in ("y", "x")):
        return other
    mine, theirs = ((np.atleast_1d(cube["y"].values), np.atleast_1d(cube["x"].values)) for cube in (field, other))
    if not _same_cells(mine, theirs):
        raise ValueError(
            f"{names[0][:1].upper()}{names[0][1:]} and {names[1]} are not on one grid ({_described(mine)}, and "
            f"{_described(theirs)}); match one to the other's grid first"
        )
    return other.assign_coords(y=field["y"], x=field["x"])


def _require_degrees(crs) -> None:
    """Refuse a grid in a projected CRS: every step of a product takes ``x`` and ``y`` for longitude and latitude."""
    if not is_geographic(crs):
        raise ValueError(
            f"Its grid is in the projected CRS {crs[:60]}. A product reads grids in longitude and latitude only: "
            "ingest the data reprojected onto a regular latitude-longitude grid to use it here"
        )


def _field_grid(field) -> tuple[np.ndarray, np.ndarray]:
    """Cell-centre ``(y, x)`` coordinates of a field read through ``core.values`` (north-up)."""
    _require_degrees(field.crs)
    t = field.transform
    x = t.c + t.a * (np.arange(field.width) + 0.5)
    y = t.f + t.e * (np.arange(field.height) + 0.5)
    return y, x


@process(
    standard=True,
    label="Load dataset",
    group=Group.LOAD,
    palette=True,
    accepts=Kind.NONE,
    units=UnitRule.GIVEN,
    takes_run=True,
    # The dataset is asked as one, its unit given with it; a run's binding is made with the step.
    fields={
        "id": Field.DATASET,
        "temporal_extent": Field.YEARS,
        "bands": Field.HIDDEN,
        "units": Field.HIDDEN,
        "spatial_extent": Field.HIDDEN,
        "properties": Field.HIDDEN,
        "reference_time": Field.HIDDEN,
    },
    labels={
        "id": "Dataset",
        "temporal_extent": "Time",
        "bands": "Variable",
        "units": "Read in",
        "spatial_extent": "Area",
        "reference_time": "Forecast run",
        "properties": "Filters",
    },
    extra_parameters=[
        {
            "name": "units",
            "description": (
                "GeoRiva: the unit the values are read in. Filled with the Variable's served unit when a "
                "product is created, and kept: it is never inferred as the product runs."
            ),
            "schema": {"type": "string"},
        },
        {
            "name": "reference_time",
            "description": (
                "GeoRiva: the forecast run read, by its reference time (ISO 8601). A forecast is loaded one "
                "run at a time; a product run per forecast run names its run with the parameter 'run'."
            ),
            "schema": [{"type": "string", "format": "date-time"}, {"type": "null"}],
            "optional": True,
            "default": None,
        },
    ],
)
def load_collection(
    run,
    id,  # noqa: A002 — openEO's name for it
    spatial_extent=None,
    temporal_extent=None,
    bands=None,
    properties=None,
    units=None,
    reference_time=None,
):
    """The collection ``id`` as a lazy ``t, y, x`` cube, read in ``units``.

    Read through the run's reading session (``core.values``), from the collections
    the run's organisation may read. Every Asset read must be on the first one's grid, the one it records
    or, for one that records none, the one its values are read on; one on another is refused by name.
    """
    import dask
    import dask.array as da
    import pandas as pd
    import xarray as xr

    from ..products import unit_list

    if spatial_extent is not None or properties:
        raise NotImplementedError("load_collection takes no spatial_extent or properties yet")
    if not units:
        raise ValueError(
            f"load_collection of {id!r} is given no unit to read in; a product names it when it is created"
        )
    collection = find_collection(run.organisation, id)
    variable = find_variable(collection, bands)
    inputs = load_inputs(collection, variable, temporal_extent, reference_time)
    if not inputs:
        raise ValueError(f"Nothing to load from {id!r} in {temporal_extent!r}")

    session = run.session
    first_item, first_asset = inputs[0]
    first = None
    grid = _grid(first_asset)
    if grid is None:
        # The grid is the values' own: the first step is read now, and kept for the cube.
        first = session.field(first_asset, in_unit=units)
        grid = _field_grid(first)
    whole = y, x = grid

    def require_same_grid(item, asset, other):
        if other is not None and not _same_cells(whole, other):
            if _apart(whole, other) < 1:
                advice = (
                    "They are less than a cell apart, as a global grid's files from before and after the upgrade that "
                    "corrected where it is placed are: ingest the older files again"
                )
            else:
                advice = "Ingest its files again on the same one"
            raise ValueError(
                f"{collection.name}'s {variable.name} is on one grid at {first_item.time:%Y-%m-%d %H:%M} "
                f"({_described(whole)}) and on another at {item.time:%Y-%m-%d %H:%M} (asset {asset.pk}, "
                f"{_described(other)}). A product reads one grid. {advice}"
            )

    for item, asset in inputs[1:]:
        require_same_grid(item, asset, _grid(asset))
    widths_read = getattr(run, "widths_read", None)
    if widths_read is not None:
        widths_read.append(len(x))
    # A preview reads every ``step``-th cell, at most ``max_width`` wide (ADR 0066 §25).
    step = reduction(len(x), getattr(run, "max_width", None))
    y, x = y[::step], x[::step]
    shape = (len(y), len(x))

    def read(item, asset):
        field = first if first is not None and asset is first_asset else session.field(asset, in_unit=units)
        require_same_grid(item, asset, _field_grid(field))
        return field.data[::step, ::step]

    steps = [da.from_delayed(dask.delayed(read)(item, asset), shape=shape, dtype="float32") for item, asset in inputs]
    times = pd.DatetimeIndex([item.time for item, _ in inputs]).tz_convert(None)
    cadence = unit_list.cadence(collection) if reference_time is None else ""
    cube = xr.DataArray(
        da.stack(steps),
        dims=DIMS,
        coords={"t": times, "y": y, "x": x},
        name=variable.slug,
        attrs={
            "units": units,
            "time_statistic": variable.time_statistic,
            "statistic_window": variable.statistic_window,
            **({"statistic_reset_hours": variable.statistic_reset_hours} if variable.statistic_reset_hours else {}),
            "crs": "EPSG:4326",
            **({TIME_RESOLUTION: cadence} if cadence else {}),
            **({"reference_time": str(reference_time)} if reference_time is not None else {}),
        },
    )
    return _with_slots(cube, [item for item, _ in inputs])


def _with_slots(cube, items):
    """A collection of calendar-slot Items (ADR 0066 §17) gets a ``slot`` coordinate along ``t``, each
    Item's slot index, and the slots' resolution in ``slot_resolution``: what a reader matches on."""
    from georiva.geoprocessing import slots

    from .climate import SLOT_COORD, SLOT_RESOLUTION

    held = [(item.properties or {}).get("georiva:slot") for item in items]
    if not all(slots.is_slot(slot) for slot in held) or len({slot["resolution"] for slot in held}) != 1:
        return cube
    cube = cube.assign_coords({SLOT_COORD: ("t", [slot["index"] for slot in held])})
    cube.attrs[SLOT_RESOLUTION] = held[0]["resolution"]
    return cube
