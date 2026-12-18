"""GeoRiva's ``load_collection``: a published collection as a lazy data cube (ADR 0066 §16).

The cube is an ``xarray.DataArray`` with openEO's dimension names ``t, y, x``,
backed by dask: nothing is read until it is computed, and then each time step is
read through ``core.values`` in the reading session the run opened — so a local
COG, a Remote COG and a Store asset are all read the same way, and the values
guard holds.

Its ``units`` attribute is the unit the values are read in: the Variable's served
unit (ADR 0046). The Variable's ``time_statistic`` and ``statistic_window`` ride
along as attributes, so a later step can tell a running total from an
instantaneous field without asking the catalog again.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import numpy as np

#: The cube's dimensions, in openEO's names.
DIMS = ("t", "y", "x")


class CollectionNotFound(LookupError):
    """``load_collection`` was given an id no collection of the organisation answers."""


@dataclass(frozen=True)
class CollectionRef:
    """Which collection, and which of its Variables, a ``load_collection`` reads."""

    catalog: str
    collection: str

    @classmethod
    def parse(cls, collection_id: str) -> CollectionRef:
        """``"<catalog>/<collection>"``, by slug, within the running organisation."""
        catalog, sep, collection = str(collection_id).partition("/")
        if not sep or not catalog or not collection or "/" in collection:
            raise CollectionNotFound(f"A collection id is '<catalog>/<collection>', not {collection_id!r}")
        return cls(catalog, collection)


def find_collection(organisation, collection_id: str):
    """The organisation's collection named by ``collection_id``."""
    from georiva.core.models import Collection

    ref = CollectionRef.parse(collection_id)
    found = (
        Collection.objects.filter(catalog__organisation=organisation, catalog__slug=ref.catalog, slug=ref.collection)
        .select_related("catalog")
        .first()
    )
    if found is None:
        raise CollectionNotFound(f"No collection {collection_id!r} in this organisation")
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


def load_inputs(collection, variable, temporal_extent=None) -> list:
    """The ``(item, asset)`` pairs a load reads, in time order: what it is derived from.

    One readable asset of ``variable`` per Item whose time is in ``temporal_extent``.
    The engine resolves a run's inputs with this too, so the lineage it writes is
    exactly what the cube read.
    """
    from georiva.core import values
    from georiva.core.models import Asset

    start, end = temporal_bounds(temporal_extent)
    assets = values.readable(Asset.objects.filter(item__collection=collection, variable=variable))
    if start is not None:
        assets = assets.filter(item__time__gte=start)
    if end is not None:
        assets = assets.filter(item__time__lt=end)
    assets = assets.select_related("item", "variable").order_by("item__time", "item__reference_time")
    if assets.exclude(item__reference_time=None).exists():
        raise NotImplementedError("A forecast collection is loaded one run at a time; not yet in this spike")
    return [(asset.item, asset) for asset in assets]


def _grid(item) -> tuple[np.ndarray, np.ndarray]:
    """Cell-centre ``(y, x)`` coordinates of an Item's grid, row 0 north."""
    if not item.bounds or not item.width or not item.height:
        raise ValueError(f"Item {item.pk} has no grid (bounds, width, height) to load")
    west, south, east, north = item.bounds
    dx = (east - west) / item.width
    dy = (north - south) / item.height
    x = west + dx * (np.arange(item.width) + 0.5)
    y = north - dy * (np.arange(item.height) + 0.5)
    return y, x


def load_collection(
    organisation,
    session,
    id,  # noqa: A002 — openEO's name for it
    spatial_extent=None,
    temporal_extent=None,
    bands=None,
    properties=None,
):
    """The collection ``id`` (``"<catalog>/<collection>"``) as a lazy ``t, y, x`` cube.

    Read through ``session`` (``core.values``), in the Variable's served unit.
    Every Item read must share the first one's grid.
    """
    import dask
    import dask.array as da
    import pandas as pd
    import xarray as xr

    if spatial_extent is not None or properties:
        raise NotImplementedError("load_collection takes no spatial_extent or properties yet")
    collection = find_collection(organisation, id)
    variable = find_variable(collection, bands)
    in_unit = variable.unit.symbol
    inputs = load_inputs(collection, variable, temporal_extent)
    if not inputs:
        raise ValueError(f"Nothing to load from {id!r} in {temporal_extent!r}")

    y, x = _grid(inputs[0][0])
    shape = (len(y), len(x))

    def read(asset):
        data = session.field(asset, in_unit=in_unit).data
        if data.shape != shape:
            raise ValueError(f"Asset {asset.pk} is {data.shape}, not the collection's grid {shape}")
        return data

    steps = [da.from_delayed(dask.delayed(read)(asset), shape=shape, dtype="float32") for _, asset in inputs]
    times = pd.DatetimeIndex([item.time for item, _ in inputs]).tz_convert(None)
    return xr.DataArray(
        da.stack(steps),
        dims=DIMS,
        coords={"t": times, "y": y, "x": x},
        name=variable.slug,
        attrs={
            "units": in_unit,
            "time_statistic": variable.time_statistic,
            "statistic_window": variable.statistic_window,
            "crs": "EPSG:4326",
        },
    )
