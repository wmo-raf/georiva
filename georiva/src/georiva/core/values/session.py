"""The reading session and the one-call helpers built on it (ADR 0046 §10, §12)."""

from __future__ import annotations

import math
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime

import numpy as np
from affine import Affine
from django.db.models import Q, QuerySet

from georiva.core.storage import BucketType, storage
from georiva.core.storage.asset_location import AssetLocation, local_q, store_q
from georiva.core.storage.manager import RASTER_OPEN_OPTIONS
from georiva.geoprocessing.window import cells_under

from .longitudes import from_180_west
from .store import Fetched, OpenStores, StoreSlice, store_slices
from .timeseries_store import OpenTimeseriesStores, TimeseriesStoreStep
from .units import Conversion, Conversions

#: A read in the unit its session reads in.
_SESSION = object()

#: Upstream reads in flight at once for one series. Each is a few small range
#: requests; the wait is the upstream's latency, not our CPU.
SERIES_READ_WORKERS = 8

#: How the cells inside an area are aggregated.
AGGREGATIONS = ("mean", "sum", "min", "max", "std")

WGS84 = "EPSG:4326"


class SessionClosed(RuntimeError):
    """A session was read from after it ended."""


@dataclass(frozen=True)
class Stored:
    """An object in one of our buckets, named by its key: what an asset bucket key
    without a row is read as."""

    bucket_type: BucketType
    key: str

    def open_raster(self):
        return storage.bucket(self.bucket_type).open_raster(self.key)


@dataclass(frozen=True)
class Field:
    """Values over a grid: 2-D float32, row 0 north, NaN where there is no value."""

    data: np.ndarray
    #: The north-up transform of ``data``: ``e`` is negative.
    transform: Affine
    crs: str

    @property
    def height(self) -> int:
        return self.data.shape[0]

    @property
    def width(self) -> int:
        return self.data.shape[1]

    @property
    def bounds(self) -> tuple[float, float, float, float]:
        """``(west, south, east, north)`` in :attr:`crs`."""
        t = self.transform
        west, north = t.c, t.f
        east, south = t * (self.width, self.height)
        return (west, south, east, north)


class _RasterEnv:
    """The storage credentials and GDAL options a session's rasters are opened
    and read in, set up once for the session and shared by its read threads (#900).

    rasterio's environment is per thread, so each read enters an ``Env`` of its
    own; what they share is its credentials session. Built afresh — as rasterio
    does for every open and read outside one — it is a boto3 Session, more
    work than a small read, and it holds the GIL: a threaded series of them ran
    slower than a serial one.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._credentials = None

    def __call__(self):
        import rasterio

        with self._lock:
            if self._credentials is None:
                # The credentials rasterio would pick for an Env of its own.
                self._credentials = rasterio.Env(**RASTER_OPEN_OPTIONS).session
        return rasterio.Env(session=self._credentials, **RASTER_OPEN_OPTIONS)


class Session:
    """One batch of reads. Use :func:`session`, which ends it.

    It holds the stores it opened, each at the snapshot it was opened on, and
    the fields it decoded from them, until it ends (ADR 0046 §12).
    """

    def __init__(self, *, in_unit: str | None = None, stores_opened_since: datetime | None = None):
        self._open = True
        self._stores = OpenStores(stores_opened_since)
        self._timeseries_stores = OpenTimeseriesStores()
        self._raster_env = _RasterEnv()
        #: The unit every value is returned in; ``None`` for each Variable's served unit.
        self.in_unit = in_unit
        self._conversions = Conversions(in_unit)
        #: Conversions for reads that name a unit of their own, by that unit.
        self._other_units: dict[str, Conversions] = {}

    @property
    def open_stores(self) -> int:
        """How many Upstream stores this session holds open."""
        return len(self._stores)

    @property
    def held_fields(self) -> int:
        """How many decoded Store fields this session holds — never more than
        :data:`~.store.HELD_FIELDS`, however many it has read."""
        return self._stores.held_fields

    @property
    def held_field_bytes(self) -> int:
        """The memory this session's held Store fields take."""
        return self._stores.held_field_bytes

    @property
    def fetched(self) -> Fetched:
        """The bytes this session's Store reads fetched so far, and how many store
        reads they took (#838). Not what the store's library fetches for itself
        (snapshots, manifests), nor a Remote COG, read by GDAL."""
        return self._stores.fetched

    def close(self) -> None:
        self._open = False
        self._stores.close()
        self._timeseries_stores.close()

    # ---- reads ---------------------------------------------------------------

    def field(self, asset, *, in_unit=_SESSION) -> Field:
        """The asset's whole field. ``in_unit``, on this or any read, names a unit
        for this read alone; by default it is the session's."""
        to = self._conversion(asset, in_unit)
        with self._raster(asset) as src:
            return _read(src, to=to)

    def window(self, asset, bbox: Sequence[float], *, in_unit=_SESSION) -> Field:
        """The cells under ``bbox`` — ``(west, south, east, north)`` in WGS84 —
        read by range: only the blocks under it are fetched."""
        to = self._conversion(asset, in_unit)
        with self._raster(asset) as src:
            return _read(src, _window(src, _in_crs_of(src, bbox)), to=to)

    def point(self, asset, lon: float, lat: float, *, in_unit=_SESSION) -> float:
        """The value of the cell containing ``(lon, lat)``; NaN outside the field or on nodata."""
        return self._point_at(_location(asset), lon, lat, self._conversion(asset, in_unit))

    def area(self, asset, geometry: dict, aggregation: str, *, in_unit=_SESSION) -> float:
        """``aggregation`` over the cells whose centres fall inside a WGS84 GeoJSON
        ``geometry``; NaN where there are none with a value."""
        if aggregation not in AGGREGATIONS:
            raise ValueError(f"Unsupported aggregation {aggregation!r}. Choose from: {sorted(AGGREGATIONS)}")
        return self._area_at(_location(asset), geometry, aggregation, self._conversion(asset, in_unit))

    def point_series(self, assets: Sequence, lon: float, lat: float) -> list[float]:
        """:meth:`point` of each asset, in the order given. A read that fails raises.

        A :class:`TimeseriesStoreStep` among them is read from its Timeseries
        store (ADR 0058), each run's steps under the point in one read."""
        return self._stitched(
            assets,
            lambda steps: self._timeseries_stores.points(steps, lon, lat, convert=self._conversion),
            lambda location, to: self._point_at(location, lon, lat, to, hold=False),
        )

    def area_series(self, assets: Sequence, geometry: dict, aggregation: str) -> list[float]:
        """:meth:`area` of each asset, in the order given. A read that fails raises.

        A :class:`TimeseriesStoreStep` among them is read from its Timeseries
        store (ADR 0058): each run's steps over the polygon's cells in one read,
        aggregated by the same cell rule."""
        if aggregation not in AGGREGATIONS:
            raise ValueError(f"Unsupported aggregation {aggregation!r}. Choose from: {sorted(AGGREGATIONS)}")

        def from_store(steps):
            with self._raster_env():
                return self._timeseries_stores.areas(steps, geometry, aggregation, convert=self._conversion)

        return self._stitched(
            assets, from_store, lambda location, to: self._area_at(location, geometry, aggregation, to, hold=False)
        )

    # ---- helpers -------------------------------------------------------------

    def _point_at(self, location, lon: float, lat: float, to: Conversion, *, hold: bool = True) -> float:
        with self._raster(location, hold=hold) as src:
            return _point(src, lon, lat, to)

    def _area_at(self, location, geometry: dict, aggregation: str, to: Conversion, *, hold: bool = True) -> float:
        with self._raster(location, hold=hold) as src:
            return _area(src, geometry, aggregation, to)

    def _stitched(self, assets: Sequence, from_store, read) -> list[float]:
        """One value per asset, in the order given: the :class:`TimeseriesStoreStep`
        among them answered together by ``from_store(steps)``, every other asset
        by ``read(location, conversion)``."""
        assets = list(assets)
        stored = [i for i, asset in enumerate(assets) if isinstance(asset, TimeseriesStoreStep)]
        if not stored:
            return self._each(assets, read)
        for asset in assets:
            # Every conversion first: one that is refused is refused before any read.
            self._conversion(asset)
        answered: list[float] = [math.nan] * len(assets)
        for i, value in zip(stored, from_store([assets[i] for i in stored]), strict=True):
            answered[i] = value
        taken = set(stored)
        rest = [i for i in range(len(assets)) if i not in taken]
        for i, value in zip(rest, self._each([assets[i] for i in rest], read), strict=True):
            answered[i] = value
        return answered

    def _each(self, assets: Sequence, read) -> list[float]:
        """``read(location, conversion)`` of each asset, several at a time.

        Every conversion first: one that is refused is refused before any read.
        Where each asset is, is asked here too: it may take the database, and a
        reading thread would need a connection of its own (#780)."""
        from concurrent.futures import ThreadPoolExecutor

        assets = list(assets)
        if not assets:
            return []
        conversions = [self._conversion(asset) for asset in assets]
        locations = _locations(assets)
        self._stores.open(location for location in locations if isinstance(location, StoreSlice))
        with ThreadPoolExecutor(max_workers=min(SERIES_READ_WORKERS, len(assets))) as pool:
            return list(pool.map(read, locations, conversions))

    def _conversion(self, asset, in_unit=_SESSION) -> Conversion:
        """How ``asset``'s raw values become values in the unit this read is in."""
        self._check_open()
        conversions = self._conversions
        if in_unit is not _SESSION and in_unit != self.in_unit:
            conversions = self._other_units.setdefault(in_unit, Conversions(in_unit))
        return conversions.of(getattr(asset, "variable_id", None))

    @contextmanager
    def _raster(self, asset, *, hold: bool = True):
        """``asset``'s raster, open — and read — in this session's raster environment,
        one kept on longitudes 0..360 laid out from 180 west (:mod:`.longitudes`).
        A Store field is held for the session's next reads of it, unless ``hold`` is false."""
        self._check_open()
        location = _location(asset)
        if isinstance(location, StoreSlice):
            yield from_180_west(self._stores.source(location) if hold else self._stores.passing(location))
            return
        with self._raster_env(), location.open_raster() as src:
            yield from_180_west(src)

    def _check_open(self) -> None:
        if not self._open:
            raise SessionClosed("This reading session has ended; open another to read.")


@contextmanager
def session(*, in_unit: str | None = None, stores_opened_since: datetime | None = None) -> Iterator[Session]:
    """A reading session, ended when the block is left.

    Every value is returned in its Variable's served unit, or in ``in_unit``
    when one is named (ADR 0046 §11). A unit the source unit cannot reach is
    refused — :class:`ConversionRefused` — before anything is read.

    ``stores_opened_since`` lets the session read a store this process already
    has open, if it was opened then or later, and leaves the ones it opens for
    the next (:class:`~.store.KeptStores`): for a reader somebody waits on. A
    Store asset's ``modified`` is the time to name: a harvest writes the asset
    once the store holds its step. Without it, the session opens its own.
    """
    s = Session(in_unit=in_unit, stores_opened_since=stores_opened_since)
    try:
        yield s
    finally:
        s.close()


def field(asset, *, in_unit: str | None = None) -> Field:
    with session(in_unit=in_unit) as s:
        return s.field(asset)


def window(asset, bbox: Sequence[float], *, in_unit: str | None = None) -> Field:
    with session(in_unit=in_unit) as s:
        return s.window(asset, bbox)


def point(asset, lon: float, lat: float, *, in_unit: str | None = None) -> float:
    with session(in_unit=in_unit) as s:
        return s.point(asset, lon, lat)


def area(asset, geometry: dict, aggregation: str, *, in_unit: str | None = None) -> float:
    with session(in_unit=in_unit) as s:
        return s.area(asset, geometry, aggregation)


def readable(assets: QuerySet) -> QuerySet:
    """The assets of ``assets`` this module gives values for: COGs, local or
    Remote, and Store assets. Not a texture (PNG, WebP, JPEG), nor any format
    a session cannot read.

    Callers narrow to readable assets through this, not by filtering on
    ``format`` themselves, so what a session can read is said in one place.
    """
    from georiva.core.models import Asset  # late: the models import the storage seam

    return assets.filter(Q(format=Asset.Format.COG) | store_q())


def cogs(assets: QuerySet) -> QuerySet:
    """The assets of ``assets`` read as raster files: COGs, local or Remote —
    the readable ones that are no Store asset."""
    return readable(assets).exclude(store_q())


def local_cogs(assets: QuerySet) -> QuerySet:
    """The COGs of ``assets`` held in our assets bucket: what a Timeseries store copies (ADR 0058)."""
    return cogs(assets).filter(local_q())


def is_local_cog(asset) -> bool:
    """Whether ``asset`` (a row) is one :func:`local_cogs` would answer."""
    from georiva.core.models import Asset  # late: the models import the storage seam

    return asset.format == Asset.Format.COG and not asset.location.is_remote


# ---- reading one open raster ------------------------------------------------------


def _location(asset):
    """Where the bytes of whatever was asked for are: a raster to open, or a
    Store asset's field (:class:`StoreSlice`)."""
    return _locations([asset])[0]


def _locations(assets: Sequence) -> list:
    """:func:`_location` of each of ``assets``, asking the database once for all
    the Store assets among them."""
    located = [_named(asset) for asset in assets]
    # A bare location of a store names no field of it: only a row does.
    rows = [i for i, asset in enumerate(assets) if not isinstance(asset, AssetLocation | Stored | StoreSlice)]
    stores = [i for i in rows if located[i].is_store]
    for i, wanted in zip(stores, store_slices([assets[i] for i in stores]), strict=True):
        located[i] = wanted
    return located


def _named(asset):
    """``asset`` itself where it is a location already, or its row's."""
    if isinstance(asset, AssetLocation | Stored | StoreSlice):
        return asset
    if getattr(type(asset), "location", None) is not None:
        return asset.location
    raise TypeError(f"Cannot read values from {asset!r}")


def _values(src, to: Conversion, window=None) -> np.ndarray:
    """Band 1's cells as float32 values: nodata, non-finite and what the file's mask or alpha
    band hides as NaN, the band's own scale and offset applied, then converted ``to`` the unit
    read in. A copy a harvest makes of a file has gaps in the same cells (``harvest.materialize``)."""
    from rasterio.enums import MaskFlags

    raw = src.read(1, window=window)
    data = raw.astype(np.float32)
    if any(MaskFlags.per_dataset in flags for flags in src.mask_flag_enums):
        data[src.read_masks(1, window=window) == 0] = np.nan
    if src.nodata is not None and not math.isnan(src.nodata):
        data[raw == src.nodata] = np.nan
    data[~np.isfinite(data)] = np.nan
    scale, offset = src.scales[0], src.offsets[0]
    if scale != 1.0 or offset != 0.0:
        data = (data * scale + offset).astype(np.float32)
    return to.array(data)


def _read(src, window=None, *, to: Conversion) -> Field:
    if window is None:
        return _north_up(_values(src, to), src.transform, src)
    transform = src.window_transform(window)
    if window.width == 0 or window.height == 0:
        # Nothing under the box: an empty field, read from nowhere.
        return _north_up(np.empty((0, 0), dtype=np.float32), transform, src)
    return _north_up(_values(src, to, window), transform, src)


def _north_up(data: np.ndarray, transform: Affine, src) -> Field:
    """Row 0 north: a south-up grid (``e > 0``) is flipped, and its transform with it."""
    if transform.e > 0:
        data = np.flipud(data)
        transform = Affine(
            transform.a, transform.b, transform.c, transform.d, -transform.e, transform.f + transform.e * data.shape[0]
        )
    crs = src.crs.to_string() if src.crs else WGS84
    return Field(data=np.ascontiguousarray(data), transform=transform, crs=crs)


def _in_wgs84(src) -> bool:
    return src.crs is None or src.crs.to_epsg() == 4326


def reached(project):
    """What ``project()`` answers, or None where the raster's projection does not reach the place
    it was asked for: a satellite's, say, has no coordinates for the far side of the Earth (#1077)."""
    from rasterio._err import CPLE_BaseError

    try:
        return project()
    except (CPLE_BaseError, SystemError):  # the second is how rasterio raises GDAL's errors it does not know
        return None


def _in_crs_of(src, bbox: Sequence[float]) -> tuple[float, float, float, float] | None:
    """A WGS84 ``(west, south, east, north)`` in the raster's CRS, or None where that does not reach it."""
    if _in_wgs84(src):
        return tuple(bbox)
    from rasterio.warp import transform_bounds

    return reached(lambda: transform_bounds(WGS84, src.crs, *bbox))


def shape_in_crs(geometry: dict, crs) -> tuple[dict, tuple[float, float, float, float]] | None:
    """A WGS84 GeoJSON ``geometry`` in ``crs``, and its bounds there; None where any of it is past
    what the projection reaches: the cells on this side of it alone would pass for the whole area's."""
    from rasterio.features import bounds as geometry_bounds

    from georiva.geoprocessing.zonal import reproject_geometry

    shape = geometry if crs is None else reached(lambda: reproject_geometry(geometry, crs))
    if shape is None:
        return None
    bounds = geometry_bounds(shape)
    return (shape, bounds) if np.isfinite(bounds).all() else None


def point_in_crs(lon: float, lat: float, crs) -> tuple[float, float] | None:
    """A longitude and latitude in ``crs``, or None where the projection does not reach it."""
    from rasterio.warp import transform

    placed = reached(lambda: transform(WGS84, crs, [lon], [lat]))
    if placed is None or not np.isfinite(placed).all():
        return None
    return placed[0][0], placed[1][0]


def _window(src, bounds: Sequence[float] | None):
    """The window of the cells under ``bounds`` (in the raster's CRS), clipped to the raster.
    Empty where there are none the raster's projection reaches.

    By the rule ingestion crops with (``geoprocessing.window``), so a read inside
    a catalog's boundary reads the same cells whether or not the catalog clips."""
    from rasterio.windows import Window

    if bounds is None or not np.isfinite(bounds).all():
        return Window(0, 0, 0, 0)
    col0, row0, cols, rows = cells_under(src.transform, src.width, src.height, bounds)
    return Window(col0, row0, cols, rows)


def _point(src, lon: float, lat: float, to: Conversion) -> float:
    from rasterio.windows import Window

    place = (lon, lat) if _in_wgs84(src) else point_in_crs(lon, lat, src.crs)
    if place is None:
        return math.nan
    row, col = src.index(*place)
    if not (0 <= row < src.height and 0 <= col < src.width):
        return math.nan
    return float(_values(src, to, Window(col, row, 1, 1))[0, 0])


def _area(src, geometry: dict, aggregation: str, to: Conversion) -> float:
    placed = shape_in_crs(geometry, src.crs)
    if placed is None:
        return math.nan
    shape, bounds = placed
    # Each cell is converted before it is aggregated: a sum gains the offset
    # once per cell, a spread none (ADR 0046 §7).
    field = _read(src, _window(src, bounds), to=to)
    if field.data.size == 0:
        return math.nan
    return _aggregate(field.data, _cells_inside(shape, field), aggregation)


def _aggregate(data: np.ndarray, inside: np.ndarray, aggregation: str) -> float:
    """``aggregation`` over the cells of ``data`` that are ``inside`` and hold a
    value; NaN where there are none."""
    cells = data[inside]
    cells = cells[np.isfinite(cells)]
    if cells.size == 0:
        return math.nan
    return float(getattr(np, aggregation)(cells.astype(np.float64)))


def _cells_inside(shape: dict, field: Field) -> np.ndarray:
    """Which of ``field``'s cells have their centre inside ``shape``, as
    ``rasterio.features.geometry_mask(..., invert=True)`` answers.

    Burned into a MEM dataset opened in the session's raster environment, not
    into the one ``geometry_mask`` makes for itself: that one sets up a fresh
    credentials session each call (#900)."""
    import rasterio
    from rasterio.features import rasterize

    height, width = field.data.shape
    with rasterio.open(
        "", "w+", driver="MEM", width=width, height=height, count=1, dtype="uint8", transform=field.transform
    ) as mask:
        rasterize([(shape, 1)], dst_path=mask, transform=field.transform)
        return mask.read(1).astype(bool)
