"""What values an asset holds, wherever its bytes are (ADR 0046 §10).

``core.storage.asset_location`` answers *where* an asset's bytes are; this
package answers *what values* they hold. Every Django-side reader of values
reads through it — derivation, timeseries, zonal statistics — and a core test
fails any other way of opening raster bytes (ADR 0046 §19,
``core/tests/test_values_guard.py``).

Reads happen in a session::

    from georiva.core import values

    with values.session() as s:
        field = s.field(asset)                   # the whole field
        part = s.window(asset, (w, s_, e, n))    # the cells under a WGS84 box
        v = s.point(asset, lon, lat)             # one cell
        series = s.point_series(assets, lon, lat)

and each call has a one-call helper (``values.field(asset)`` …) that is a
session of its own. A field is north-up float32 with NaN for nodata, from 180 west
where it is kept on longitudes 0..360 (``longitudes.py``), with its georeferencing (:class:`Field`).

What is read: a core ``Asset`` or its :class:`AssetLocation` — a local COG,
read by range from the assets bucket, or a Remote COG, read by range from its
href — or any object in any bucket named as :class:`Stored`. A Store asset — or a :class:`StoreSlice`, the
field it names — is read from its Upstream store, opened with its harvest feed's
Pinned locations only, once per session and at one snapshot for the session's
life (``store.py``).

``values.session(stores_opened_since=...)`` reads stores the process kept open
from earlier sessions, for a reader somebody waits on (#984).

In what unit: every value is held in its Variable's source unit and returned
in its served unit, or in the unit a session names —
``values.session(in_unit="degC")``, ``values.point(asset, lon, lat,
in_unit="K")`` — refused with :class:`ConversionRefused` before anything is
read when the source unit cannot reach it (ADR 0046 §11, ``units.py``). Bytes
no Variable describes (an :class:`AssetLocation`, a :class:`Stored` key, a bare
:class:`StoreSlice`) are read as they are, and refuse an ``in_unit``.
``in_unit=values.SOURCE_UNIT`` reads any of them as they are held, in their
source unit. A single read can name a unit of its own —
``s.field(asset, in_unit="K")`` — as a derived product's inputs do (ADR 0046 §13).

What it fetched: ``s.fetched`` is the bytes a session's Store reads have pulled
so far, and how many reads they took (:class:`Fetched`), for a build to show
(#838). Not what the store's library fetches for itself (its snapshots and
manifests); a COG's bytes are fetched by GDAL and not counted.

A Collection's Timeseries store (ADR 0058) is read as :class:`TimeseriesStoreStep`
values — one run's valid time of one Variable, at the snapshot its record
committed — in ``point_series`` beside assets: each run's steps under the point
in one read (``timeseries_store.py``). Its writer opens the repository through
``timeseries_store.repository`` too.

Which assets it can read: ``values.readable(assets)`` narrows a queryset of
assets to those a session gives values for — COGs, local or Remote, and Store
assets. Callers ask it rather than filter on ``format`` (#759); ``values.cogs``
narrows them to the raster files (no Store asset), ``values.local_cogs`` to
those in our assets bucket, and ``values.is_local_cog`` asks it of one row.
"""

from georiva.core.unit_utils import ConversionRefused

from .session import (
    Field,
    Session,
    SessionClosed,
    Stored,
    area,
    cogs,
    field,
    is_local_cog,
    local_cogs,
    point,
    readable,
    session,
    window,
)
from .store import (
    Fetched,
    StepNotHeld,
    StoreAddressRefused,
    StoreDataNotPinned,
    StoreNotAnswering,
    StoreSlice,
    StoreUnreadable,
    store_slice,
)
from .timeseries_store import TimeseriesStoreStep, TimeseriesStoreUnreadable
from .units import SOURCE_UNIT, Conversion, conversion_for

__all__ = [
    "SOURCE_UNIT",
    "Conversion",
    "ConversionRefused",
    "Fetched",
    "Field",
    "Session",
    "SessionClosed",
    "StepNotHeld",
    "StoreAddressRefused",
    "StoreDataNotPinned",
    "StoreNotAnswering",
    "StoreSlice",
    "StoreUnreadable",
    "Stored",
    "TimeseriesStoreStep",
    "TimeseriesStoreUnreadable",
    "area",
    "cogs",
    "conversion_for",
    "field",
    "is_local_cog",
    "local_cogs",
    "point",
    "readable",
    "session",
    "store_slice",
    "window",
]
