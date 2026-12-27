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

from bisect import bisect_left
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime

import numpy as np

from georiva.formats.grid import SPACING_TOLERANCE_CELLS
from georiva.geoprocessing.placement import is_lon_lat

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


# ---- asked once, for many units of a product ----


@dataclass
class _Answers:
    """What was asked inside :func:`asking_once`, and found."""

    collections: dict = field(default_factory=dict)
    variables: dict = field(default_factory=dict)
    #: The latest few of what :func:`load_inputs` found: thousands of steps each, perhaps.
    inputs: dict = field(default_factory=dict)
    #: What :func:`look_ahead` read: ``(start, end, times, pairs)`` of a series, and the pairs of each run.
    spans: dict = field(default_factory=dict)
    runs: dict = field(default_factory=dict)
    #: What :func:`answered_once` was asked.
    others: dict = field(default_factory=dict)


_answers: ContextVar[_Answers | None] = ContextVar("georiva_load_answers", default=None)

#: How many answers of :func:`load_inputs` are kept at once.
INPUTS_KEPT = 16


@contextmanager
def asking_once():
    """What is found inside is kept, and asked of the database once: which collection and Variable a load reads,
    and its steps. For looking over many units of one product, never for running one: what is written
    meanwhile is not seen."""
    token = _answers.set(_Answers())
    try:
        yield
    finally:
        _answers.reset(token)


def answered_once(key, ask):
    """What ``ask()`` returns; inside :func:`asking_once`, what it first returned for ``key``."""
    answers = _answers.get()
    if answers is None:
        return ask()
    if key not in answers.others:
        answers.others[key] = ask()
    return answers.others[key]


def look_ahead(collection, variable, *, span=None, runs=None) -> None:
    """Inside :func:`asking_once`, read at once the steps ``[start, end)`` of a series, or of the forecast
    ``runs``, that :func:`load_inputs` is about to be asked for by parts. Only the latest are kept."""
    answers = _answers.get()
    if answers is None:
        return
    series = (collection.pk, variable.pk)
    if span is not None:
        start, end = temporal_bounds(span)
        pairs = _load_inputs(collection, variable, start, end, None)
        answers.spans[series] = (start, end, [item.time for item, _ in pairs], pairs)
    if runs is not None:
        by_run = {_instant(run): [] for run in runs}
        for item, asset in _pairs(_assets(collection, variable).filter(item__reference_time__in=list(by_run))):
            by_run[item.reference_time].append((item, asset))
        answers.runs[series] = by_run


def find_collection(organisation, collection_id: str):
    """The collection ``collection_id`` names, if ``organisation`` may read it."""
    answers = _answers.get()
    if answers is None:
        return _find_collection(organisation, collection_id)
    key = (organisation.pk, str(collection_id))
    if key not in answers.collections:
        answers.collections[key] = _find_collection(organisation, collection_id)
    return answers.collections[key]


def _find_collection(organisation, collection_id: str):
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
    answers = _answers.get()
    if answers is None:
        return _find_variable(collection, bands)
    key = (collection.pk, tuple(bands or ()))
    if key not in answers.variables:
        answers.variables[key] = _find_variable(collection, bands)
    return answers.variables[key]


def _find_variable(collection, bands=None):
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
    start, end = temporal_bounds(temporal_extent)
    run = _instant(reference_time)
    answers = _answers.get()
    if answers is None:
        return _load_inputs(collection, variable, start, end, run)
    series = (collection.pk, variable.pk)
    if run is not None and start is None and end is None and run in answers.runs.get(series, {}):
        return answers.runs[series][run]
    if run is None and start is not None and end is not None and series in answers.spans:
        first, last, times, pairs = answers.spans[series]
        if first <= start and end <= last:
            return pairs[bisect_left(times, start) : bisect_left(times, end)]
    key = (*series, start, end, run)
    if key not in answers.inputs:
        if len(answers.inputs) >= INPUTS_KEPT:
            answers.inputs.clear()
        answers.inputs[key] = _load_inputs(collection, variable, start, end, run)
    return answers.inputs[key]


def _load_inputs(collection, variable, start, end, run) -> list:
    assets = _assets(collection, variable)
    if start is not None:
        assets = assets.filter(item__time__gte=start)
    if end is not None:
        assets = assets.filter(item__time__lt=end)
    if run is not None:
        assets = assets.filter(item__reference_time=run)
    elif assets.exclude(item__reference_time=None).exists():
        raise ValueError(f"{collection.name} is a forecast: name the run it loads (reference_time)")
    return _pairs(assets)


def _assets(collection, variable):
    from georiva.core import values
    from georiva.core.models import Asset

    return values.readable(Asset.objects.filter(item__collection=collection, variable=variable))


def _pairs(assets) -> list:
    found = assets.select_related("item", "variable").order_by("item__time", "item__reference_time")
    return [(asset.item, asset) for asset in found]


def reduction(width: int, max_width: int | None) -> int:
    """Read every how-many-th cell, so a field ``width`` cells wide is at most ``max_width`` wide."""
    if not max_width or width <= max_width:
        return 1
    return -(-width // max_width)


#: How far around what a preview's output is cut to its fields are read, in degrees: past the gaps a clean-up
#: closes and the cells an outline is drawn between, so that what is inside is drawn as from the whole field.
NEAR_MARGIN = 2.0


def around(coords, low: float, high: float) -> slice:
    """The cells of ``coords`` (centres, in either order) from ``low`` to ``high``, :data:`NEAR_MARGIN` around;
    all of them where none is."""
    found = np.flatnonzero((coords >= low - NEAR_MARGIN) & (coords <= high + NEAR_MARGIN))
    return slice(int(found[0]), int(found[-1]) + 1) if len(found) else slice(None)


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
    """Refuse a grid in any other coordinates: every step of a product takes ``x`` and ``y`` for longitude and
    latitude."""
    if not is_lon_lat(crs):
        raise ValueError(
            f"Its grid is in the CRS {crs[:60]}, whose coordinates are not longitudes and latitudes. A product reads "
            "grids in longitude and latitude only: "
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
    max_width = getattr(run, "max_width", None)
    near = getattr(run, "near", None)
    rows = columns = slice(None)
    if near is not None and reduction(len(x), max_width) > 1:
        # Too wide for a preview to read whole: only what is around the output's boundary, so at a finer step.
        west, south, east, north = near
        rows, columns = around(y, south, north), around(x, west, east)
        y, x = y[rows], x[columns]
    widths_read = getattr(run, "widths_read", None)
    if widths_read is not None:
        widths_read.append(len(x))
    # A preview reads every ``step``-th cell, at most ``max_width`` wide (ADR 0066 §25).
    step = reduction(len(x), max_width)
    y, x = y[::step], x[::step]
    shape = (len(y), len(x))

    def read(item, asset):
        field = first if first is not None and asset is first_asset else session.field(asset, in_unit=units)
        require_same_grid(item, asset, _field_grid(field))
        return field.data[rows, columns][::step, ::step]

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
