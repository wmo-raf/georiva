"""Reading a Store asset's values (ADR 0046 §10, §12; ADR 0044 §9, §11).

A **Store asset** is not a file. Its href is a whole Icechunk repository, and
which field it means is its item's reference time and valid time and an
array's path in the store (:class:`StoreSlice`). This module opens the store,
decodes that field and hands it to the session as a raster held in memory, so
a window, a point or an area of it is cut exactly as a COG's is.

**It follows only what an operator pinned.** The store is opened by core's one
store-opening function, ``harvest.upstream.open_repository``: the feed's Pinned
locations replace the repository's own word on where its data lives, so a
chunk anywhere else fails to read — :class:`StoreDataNotPinned`, naming the
place.

**It is core's one store decoder.** How a store is reached over HTTP
(:func:`repository_storage`), where a dimension's coordinate is found and how
its times are decoded (:func:`store_coordinate`), how a packed field's numbers
become its real values (:func:`unpacked`), and what the store's library says of
a read it would not follow (:func:`refused_place`) are here, and the Upstream
client (``harvest.upstream``) reads stores through them. Titiler keeps its own
copy, across the process boundary (``titiler-app/app/store.py``).

**A session holds what it opened** (:class:`OpenStores`): each store opened
once, read-only at the snapshot it was opened on, for the session's life — a
batch reads one moment of a store that commits every few seconds — and its most
recently decoded fields (:data:`HELD_FIELDS`), as float32, so a point, window and
area of one field decode it once. A field is a whole map — a global one is
millions of cells — so a session that reads hundreds of them, as a publication
over a whole forecast does, holds only the last few, and a point or area series,
which reads each field once, holds none of its own. Closing the session lets go
of all of it, unless the session asked for kept stores.

**A process may keep stores between sessions** (:class:`KeptStores`), for a
reader somebody waits on: opening one takes 5 to 17 s, reading a field of one
already open 1 to 5 s (#984). Only a session that names how recently the store
must have been opened uses them; the fields it decodes are still its own.

**A session counts what its stores fetched** (:class:`Fetched`): the bytes of
every chunk and metadata document read through an opened store, and how many
reads they took, so a build can say how much it pulled from an upstream (#838).
A read is one the store answered, not an HTTP request: the store's library may
split or merge those. What it fetches for itself to find the chunks — its
snapshots and manifests — is not seen, so a cold store's first reads undercount,
and a Remote COG, read by GDAL, is not counted.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import re
import struct
import threading
from collections import OrderedDict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import numpy as np
from affine import Affine

from georiva.core.selection import Selection, index_of, selection_of

from . import longitudes as layout

if TYPE_CHECKING:
    from georiva.core.models.variable import VectorComponents

#: The branch a store is read at: its tip, as the session opens it (ADR 0044 §10).
BRANCH = "main"

#: How long one request to an upstream store may take, and to connect.
READ_TIMEOUT = "30s"
CONNECT_TIMEOUT = "5s"

#: How many decoded fields a session holds at once, most recently read first. Each
#: is a whole map (a 0.25° global one is 4 MB as float32): enough for the reads of
#: one field to share one decode. A series holds none of those it reads.
HELD_FIELDS = 8

#: How many stores a process keeps open between sessions, the least recently read
#: let go first. One holds 45 to 115 MB of snapshots, manifests and chunks, measured on four
#: forecast stores, and the memory does not all go back to the system with it.
KEPT_STORES = 4

#: How long after it was opened a kept store may be read, however much it is. An
#: older one is let go when a session next asks for any kept store.
KEPT_FOR = timedelta(minutes=10)

#: An address in what the store's library says of a read it would not make.
_ADDRESS = re.compile(r"[a-z][a-z0-9+.-]*://[^\s()'\"]+", re.IGNORECASE)


def refused_place(said: str) -> str | None:
    """Where a read the store's library would not follow would have gone, from
    what it said; ``None`` when it said no such thing (another failure)."""
    if "virtual chunk" not in said:
        return None
    address = _ADDRESS.search(said)
    return address.group(0) if address else ""


_TIMEDELTA_UNITS = frozenset({"days", "hours", "minutes", "seconds", "milliseconds", "microseconds", "nanoseconds"})


class StoreUnreadable(ValueError):
    """A Store asset's field could not be read: the store is not laid out as a
    map-shaped store is, or does not hold the step."""


class StepNotHeld(StoreUnreadable):
    """The store, at the snapshot this session reads, does not hold the field's step."""


class StoreDataNotPinned(StoreUnreadable):
    """The field's data is in a place the feed's Pinned locations do not include (ADR 0044 §11)."""

    def __init__(self, place: str):
        super().__init__(
            f"This field's data is kept at {place or 'a place'}, which the harvest feed's pinned locations do "
            "not include. Re-check the upstream to confirm where its data lives."
        )
        self.place = place


class StoreAddressRefused(StoreUnreadable):
    """The store's address is one its reader may not open: plain ``http`` where it was not allowed (ADR 0042 §9)."""


class StoreNotAnswering(OSError):
    """The store could not be opened, or a read of it failed, for a reason that is
    not what it holds: its host is down or slow. Asked again, it may answer."""


@dataclass(frozen=True)
class StoreSlice:
    """One field of an Upstream store: what a Store asset names.

    ``chunk_locations`` are the harvest feed's Pinned locations — each place as
    the store declares it, with its region (empty where it has none) — the only
    places its data is followed into. ``allow_http`` is the feed's word on
    whether a plain ``http`` store may be opened at all.

    A vector field (ADR 0048) names no array: ``vector`` names the two it is
    computed from and which quantity of them it is. Both are read at the same
    step from the same opening of the store.

    An array with extra axes — ensemble members, statistics, levels — is read
    at one value of each, its ``selection`` (#830): found by value among the
    store's own coordinate as the store is read, so a member or level the
    Upstream inserts does not shift it. A vector's u and v are both read at it.
    """

    store: str
    array: str
    time: datetime
    reference_time: datetime | None = None
    chunk_locations: Mapping[str, str] = field(default_factory=dict, hash=False, compare=False)
    allow_http: bool = False
    vector: VectorComponents | None = None
    selection: Selection = ()

    @property
    def key(self) -> tuple:
        """What tells two slices apart: the same field read with the same pins, opened the same way."""
        return (
            self.store,
            self.array,
            self.selection,
            self.vector,
            self.time,
            self.reference_time,
            self.pins,
            self.allow_http,
        )

    def components(self) -> tuple[StoreSlice, StoreSlice]:
        """The u and v fields a vector field is computed from."""
        return tuple(
            replace(self, array=path, vector=None, selection=self.vector.selection) for path in self.vector.paths
        )

    @property
    def pins(self) -> tuple[tuple[str, str], ...]:
        return tuple(sorted((str(prefix), str(region or "")) for prefix, region in self.chunk_locations.items()))


def store_slice(asset) -> StoreSlice:
    """The field a Store asset row names, with its harvest feed's Pinned locations
    and its word on plain ``http``. A row whose feed is gone pins nothing, so its
    data is followed nowhere, and allows no plain ``http``."""
    return store_slices([asset])[0]


def store_slices(assets) -> list[StoreSlice]:
    """:func:`store_slice` of each of ``assets``, their feeds looked up once for all of them."""
    from georiva.core.machine_plane.remote_assets import NO_FEED, feed_store_access

    access = feed_store_access(asset.harvested_by_id for asset in assets)
    return [_slice(asset, access.get(asset.harvested_by_id, NO_FEED)) for asset in assets]


def _slice(asset, access) -> StoreSlice:
    item = asset.item
    wanted = StoreSlice(
        store=asset.href,
        array=asset.store_array,
        time=item.time,
        reference_time=item.reference_time,
        chunk_locations=access.chunk_locations,
        allow_http=access.allow_http,
        selection=selection_of(asset.store_selection),
    )
    # A vector Variable's asset names no array: its Variable names two (ADR 0048).
    return replace(wanted, vector=asset.store_vector)


def repository_storage(href: str, *, allow_http: bool = False, timeout: str = READ_TIMEOUT):
    """Where the repository at ``href`` is read from: over HTTP, every request bounded by ``timeout``.

    Plain ``http`` only where the caller says it is allowed — a harvest feed's
    ``allow_http`` (ADR 0042 §9); otherwise :class:`StoreAddressRefused`, and nothing is opened.
    """
    import icechunk

    options = {"timeout": timeout, "connect_timeout": CONNECT_TIMEOUT}
    if href[: len("http://")].lower() == "http://":
        if not allow_http:
            raise StoreAddressRefused("This upstream store is at a plain http address, which its feed does not allow.")
        options["allow_http"] = "true"
    # A closing slash, as some publishers spell a store's address, makes every key `…//repo`, which no
    # object store answers (#825): the address is the same store without it.
    return icechunk.http_storage(href.rstrip("/"), opts=options)


# ---- what a session fetched ----------------------------------------------------------


@dataclass(frozen=True)
class Fetched:
    """What a session's stores fetched so far: the bytes, and how many store reads they took."""

    bytes: int = 0
    reads: int = 0


class _Tally:
    """A running :class:`Fetched`, added to from every thread reading through the session."""

    def __init__(self):
        self._lock = threading.Lock()
        self._bytes = 0
        self._reads = 0

    def add(self, buffers) -> None:
        got = [len(buffer) for buffer in buffers if buffer is not None]
        with self._lock:
            self._bytes += sum(got)
            self._reads += len(got)

    @property
    def fetched(self) -> Fetched:
        with self._lock:
            return Fetched(bytes=self._bytes, reads=self._reads)


def _counted(store, tally: _Tally):
    """``store``, counting into ``tally`` every read it answers."""
    from zarr.storage import WrapperStore

    class Counted(WrapperStore):
        def _with_store(self, store):
            return _counted(store, tally)

        async def get(self, key, prototype, byte_range=None):
            buffer = await self._store.get(key, prototype, byte_range)
            tally.add([buffer])
            return buffer

        async def get_partial_values(self, prototype, key_ranges):
            buffers = await self._store.get_partial_values(prototype, key_ranges)
            tally.add(buffers)
            return buffers

    return Counted(store)


# ---- what a session holds open ------------------------------------------------------


class OpenStores:
    """The stores one session opened, the fields it decoded from them, and what they fetched.

    With ``opened_since`` it reads the stores its process keeps (:data:`KEPT`),
    of those opened no earlier. ``fetched`` then leaves out what it reads from
    one an earlier session opened."""

    def __init__(self, opened_since: datetime | None = None):
        self._opened_since = opened_since
        self._lock = threading.Lock()
        self._tally = _Tally()
        self._stores: dict[tuple, _OpenStore] = {}
        self._store_locks: dict[tuple, threading.Lock] = {}
        self._fields: OrderedDict[tuple, _ArraySource] = OrderedDict()
        self._field_locks: dict[tuple, threading.Lock] = {}

    def __len__(self) -> int:
        return len(self._stores)

    @property
    def fetched(self) -> Fetched:
        """What the stores have fetched since the session began."""
        return self._tally.fetched

    @property
    def held_fields(self) -> int:
        """How many decoded fields are held."""
        with self._lock:
            return len(self._fields)

    @property
    def held_field_bytes(self) -> int:
        """The memory the held fields' values take."""
        with self._lock:
            return sum(source.nbytes for source in self._fields.values())

    def source(self, wanted: StoreSlice) -> _ArraySource:
        """The decoded field ``wanted`` names, as a raster held in memory — held
        while it is one of the :data:`HELD_FIELDS` most recently read."""
        key = wanted.key
        with self._lock_for(self._field_locks, key):
            with self._lock:
                held = self._fields.get(key)
                if held is not None:
                    self._fields.move_to_end(key)
                    return held
            decoded = self._computed(wanted, self.source) if wanted.vector else self._read(wanted)
            with self._lock:
                self._fields[key] = decoded
                while len(self._fields) > HELD_FIELDS:
                    evicted, _source = self._fields.popitem(last=False)
                    self._field_locks.pop(evicted, None)
            return decoded

    def passing(self, wanted: StoreSlice) -> _ArraySource:
        """As :meth:`source`, but not held: for a series, which reads each whole
        map for one value and does not come back to it. One already held is read as it is."""
        with self._lock:
            held = self._fields.get(wanted.key)
        if held is not None:
            return held
        return self._computed(wanted, self.passing) if wanted.vector else self._read(wanted)

    def _computed(self, wanted: StoreSlice, source) -> _ArraySource:
        """A vector field, from its u and v (ADR 0048), each got from ``source``."""
        from georiva.core.models import Variable
        from georiva.geoprocessing.wind import wind_from_direction, wind_speed

        vector = wanted.vector
        u, v = (source(part) for part in wanted.components())
        if u.transform != v.transform or u.shape != v.shape:
            raise StoreUnreadable(f"The upstream arrays “{vector.u}” and “{vector.v}” are not on one grid.")
        compute = wind_speed if vector.transform == Variable.TransformType.VECTOR_MAGNITUDE else wind_from_direction
        with np.errstate(invalid="ignore"):
            data = np.asarray(compute(u.read(1), v.read(1)), dtype=np.float32)
        return _ArraySource(data, u.transform)

    def close(self) -> None:
        with self._lock:
            self._stores.clear()
            self._store_locks.clear()
            self._fields.clear()
            self._field_locks.clear()

    def open(self, wanted: Iterable[StoreSlice]) -> None:
        """Open the store of each of ``wanted``, once each, ahead of reading them from
        several threads: one that does not answer is then tried once, not by each thread."""
        for one in {self._store_key(one): one for one in wanted}.values():
            with _answering():
                self._store(one)

    @staticmethod
    def _store_key(wanted: StoreSlice) -> tuple:
        return (wanted.store, wanted.pins, wanted.allow_http)

    def _store(self, wanted: StoreSlice) -> _OpenStore:
        key = self._store_key(wanted)
        with self._lock_for(self._store_locks, key):
            if key not in self._stores:

                def opening():
                    return _open(wanted.store, dict(wanted.pins), allow_http=wanted.allow_http, tally=self._tally)

                since = self._opened_since
                self._stores[key] = opening() if since is None else KEPT.store(key, since, opening)
            return self._stores[key]

    def _read(self, wanted: StoreSlice) -> _ArraySource:
        with _answering():
            store = self._store(wanted)
            try:
                return store.field(wanted)
            except StoreUnreadable:
                # The store answered: opened again it would say the same.
                raise
            except Exception:
                KEPT.let_go(store)
                raise

    def _lock_for(self, locks: dict, key) -> threading.Lock:
        with self._lock:
            return locks.setdefault(key, threading.Lock())


@contextlib.contextmanager
def _answering():
    """Raise any failure that is not the store's own answer as :class:`StoreNotAnswering`."""
    try:
        yield
    except StoreUnreadable:
        raise
    except Exception as exc:
        raise StoreNotAnswering(str(exc)) from exc


class KeptStores:
    """The stores this process keeps open between sessions: at most
    :data:`KEPT_STORES`, none read once older than :data:`KEPT_FOR`."""

    def __init__(self):
        self._lock = threading.Lock()
        self._stores: OrderedDict[tuple, tuple[datetime, _OpenStore]] = OrderedDict()
        self._opening: dict[tuple, threading.Lock] = {}

    def store(self, key: tuple, since: datetime, opening) -> _OpenStore:
        """The store under ``key``, opened at ``since`` or later: the one kept, or
        what ``opening()`` answers, kept from now on. Callers that need one
        store opened wait on a single opening."""
        with self._lock:
            lock = self._opening.setdefault(key, threading.Lock())
        with lock:
            kept = self._kept(key, since)
            if kept is not None:
                return kept
            # Before it is opened: what is committed meanwhile may not be seen.
            at = datetime.now(UTC)
            opened = opening()
            with self._lock:
                self._stores[key] = (at, opened)
                self._stores.move_to_end(key)
                while len(self._stores) > KEPT_STORES:
                    self._stores.popitem(last=False)
            return opened

    def _kept(self, key: tuple, since: datetime) -> _OpenStore | None:
        oldest = datetime.now(UTC) - KEPT_FOR
        with self._lock:
            for aged in [k for k, (at, _store) in self._stores.items() if at <= oldest]:
                del self._stores[aged]
            at, store = self._stores.get(key, (None, None))
            if store is None or at < since:
                return None
            self._stores.move_to_end(key)
            return store

    def let_go(self, store: _OpenStore) -> None:
        """Keep ``store`` no longer, if it is kept: a read of it failed."""
        with self._lock:
            for key in [k for k, (_at, kept) in self._stores.items() if kept is store]:
                del self._stores[key]

    def clear(self) -> None:
        with self._lock:
            self._stores.clear()


#: The stores this process keeps.
KEPT = KeptStores()


def _open(href: str, chunk_locations: dict[str, str], *, allow_http: bool, tally: _Tally) -> _OpenStore:
    # Late: harvest is built on core, and its upstream client imports Django models.
    from georiva.harvest import upstream

    repository = upstream.open_repository(repository_storage(href, allow_http=allow_http), chunk_locations)
    return _OpenStore(_counted(repository.readonly_session(BRANCH).store, tally))


class _OpenStore:
    """A store opened read-only at one snapshot, with its arrays and coordinates as they are read."""

    def __init__(self, store):
        self.store = store
        self._arrays: dict = {}
        self._coordinates: dict = {}
        self._lock = threading.Lock()

    def field(self, wanted: StoreSlice) -> _ArraySource:
        selected = dict(wanted.selection)
        array, axes, measured = self._measured(wanted.array, selected)
        # The Selection first: a value that is gone is a misdescribed store, whatever the step (#830).
        chosen = {}
        for name, value in selected.items():
            position = axes.index(name)
            index = index_of(measured[position], value)
            if index is None:
                raise StoreUnreadable(f"The upstream store has no “{value}” among the values of “{name}”.")
            if not one_per_file(array, position):
                raise StoreUnreadable(f"This upstream store does not keep one map per “{name}” value.")
            chosen[name] = index
        at = _where(dict(zip(axes, measured, strict=True)), wanted.time, wanted.reference_time)
        for part in at:
            if not one_per_file(array, axes.index(part)):
                raise StoreUnreadable("This upstream store does not keep one map per time step.")
        at = {**chosen, **at}
        cell = tuple(at.get(part, 0) for part in axes)
        if not asyncio.run(self.store.exists(f"{wanted.array}/{array.metadata.encode_chunk_key(cell)}")):
            raise StepNotHeld(f"The upstream store does not hold {wanted.array} at {_when(wanted)}.")
        try:
            raw = np.asarray(array[tuple(at.get(part, slice(None)) for part in axes)])
        except Exception as exc:
            place = refused_place(str(exc))
            if place is not None:
                raise StoreDataNotPinned(place) from exc
            raise
        # float32, as every value a session returns is: a float64 store's field
        # held as stored would cost twice the memory for nothing.
        data = unpacked(raw, array.attrs)
        if axes.index("x") < axes.index("y"):
            data = data.T
        return _ArraySource(data, _grid(measured[axes.index("y")], measured[axes.index("x")], data.shape))

    def _array(self, path: str):
        import zarr

        with self._lock:
            if path not in self._arrays:
                try:
                    self._arrays[path] = zarr.open_array(self.store, path=path, mode="r")
                except (FileNotFoundError, KeyError, zarr.errors.ArrayNotFoundError) as exc:
                    raise StoreUnreadable(f"The upstream store has no array “{path}”.") from exc
            return self._arrays[path]

    def _coordinate(self, path: str, name: str) -> np.ndarray:
        with self._lock:
            decoded = store_coordinate(self.store, path, name, self._coordinates)
        if decoded is None:
            raise StoreUnreadable(f"The upstream store has no “{name}” to place its maps by.")
        if decoded.ndim != 1:
            raise StoreUnreadable(f"The upstream store's “{name}” is not a list of values.")
        return decoded

    def _measured(self, path: str, selected: Mapping | None = None):
        """The array at ``path``, each dimension's part, and each one's coordinate.
        A dimension in ``selected`` is an extra axis, its part its own name (#830)."""
        selected = selected or {}
        array = self._array(path)
        names = getattr(array.metadata, "dimension_names", None)
        # How many dimensions it has is judged by `_axes`, which names one it does not know.
        if not names or len(names) != array.ndim:
            raise StoreUnreadable(f"The upstream array “{path}” is not one map per time step.")
        names = [str(name) for name in names]
        for name, value in selected.items():
            if name not in names:
                raise StoreUnreadable(f"The upstream array “{path}” has no “{name}” to read at “{value}”.")
        measured = [self._coordinate(path, name) for name in names]
        return array, _axes(names, measured, frozenset(selected)), measured


# ---- a decoded field as a raster -------------------------------------------------------


class _ArraySource:
    """A decoded field, offering the part of a rasterio dataset the session reads through."""

    nodata = None
    scales = (1.0,)
    offsets = (0.0,)
    #: No mask beside its values: its gaps are NaN already.
    mask_flag_enums = ((),)
    colorinterp = ()

    def __init__(self, data: np.ndarray, transform: Affine):
        from rasterio.crs import CRS

        self._data = data
        self.nbytes = data.nbytes
        self.transform = transform
        self.crs = CRS.from_epsg(4326)
        self.height, self.width = data.shape

    @property
    def shape(self) -> tuple[int, int]:
        return (self.height, self.width)

    def read(self, band: int, window=None) -> np.ndarray:
        if window is None:
            return self._data
        row, col = int(window.row_off), int(window.col_off)
        return self._data[row : row + int(window.height), col : col + int(window.width)]

    def window_transform(self, window) -> Affine:
        from rasterio.windows import transform

        return transform(window, self.transform)

    def index(self, x: float, y: float) -> tuple[int, int]:
        from rasterio.transform import rowcol

        row, col = rowcol(self.transform, x, y)
        return int(row), int(col)


def _grid(latitudes: np.ndarray, longitudes: np.ndarray, shape: tuple[int, int]) -> Affine:
    """The transform placing a field on its regular latitude/longitude cell centres, as stored:
    rows south first where the latitudes rise (the session turns such a field north-up)."""
    latitudes, longitudes = latitudes.astype("f8"), longitudes.astype("f8")
    if shape != (len(latitudes), len(longitudes)) or min(shape) < 2:
        raise StoreUnreadable("This upstream map does not match its own latitudes and longitudes.")
    x_step = (longitudes[-1] - longitudes[0]) / (len(longitudes) - 1)
    y_step = (latitudes[-1] - latitudes[0]) / (len(latitudes) - 1)
    regular = np.allclose(np.diff(longitudes), x_step, rtol=1e-4) and np.allclose(np.diff(latitudes), y_step, rtol=1e-4)
    if x_step <= 0 or y_step == 0 or not regular:
        raise StoreUnreadable("This upstream map is not on a regular latitude/longitude grid.")
    return Affine(x_step, 0.0, longitudes[0] - x_step / 2, 0.0, y_step, latitudes[0] - y_step / 2)


#: The names a map's rows and columns go by in a store.
LATITUDE_NAMES = ("lat", "latitude", "y")
LONGITUDE_NAMES = ("lon", "longitude", "x")


def why_array_misplaced(store, path: str, dimensions: Iterable[str], known: dict) -> str:
    """Why the maps of the array at ``path``, whose ``dimensions`` are given in its order, could not be
    placed, or places on them would be missed: for an operator, after what it is said of. Empty where
    neither is so, and where its latitudes and longitudes are not to be read. ``known`` is as
    :func:`store_coordinate` has it."""
    names = [(name, name.lower()) for name in dimensions]
    rows = [name for name, lowered in names if lowered in LATITUDE_NAMES]
    columns = [name for name, lowered in names if lowered in LONGITUDE_NAMES]
    if len(rows) != 1 or len(columns) != 1:
        return ""
    try:
        latitudes, longitudes = (store_coordinate(store, path, name, known) for name in (rows[0], columns[0]))
    except Exception:  # kept where a reader with no pins does not follow, or packed as none here unpacks
        return ""
    if latitudes is None or longitudes is None or latitudes.ndim != 1 or longitudes.ndim != 1:
        return ""
    try:
        _grid(latitudes, longitudes, (len(latitudes), len(longitudes)))
    except StoreUnreadable:
        return "its map is not on evenly spaced latitudes and longitudes, west to east, so GeoRiva cannot place it"
    return layout.why_cells_misplaced(latitudes, longitudes)


def _axes(names: list[str], measured: list[np.ndarray], selected: frozenset = frozenset()) -> list[str]:
    """Which part each dimension is — "run", "step", "time", "y", "x" — or,
    for one in ``selected``, its own name: an extra axis read at one value (#830)."""
    axes = []
    for name, coordinate in zip(names, measured, strict=True):
        lowered = name.lower()
        if name in selected:
            axes.append(name)
        elif coordinate.dtype.kind == "M":
            axes.append("time")
        elif coordinate.dtype.kind == "m":
            axes.append("step")
        elif lowered in LATITUDE_NAMES:
            axes.append("y")
        elif lowered in LONGITUDE_NAMES:
            axes.append("x")
        else:
            raise StoreUnreadable(f"This upstream array is divided up in a way maps are not read from (“{name}”).")
    if "step" in axes and axes.count("time") == 1:
        axes[axes.index("time")] = "run"
    plain = sorted(part for part in axes if part not in selected)
    if plain not in (sorted(["run", "step", "y", "x"]), sorted(["time", "y", "x"])):
        raise StoreUnreadable("This upstream array is not one map per time step on a latitude/longitude grid.")
    return axes


def _where(coordinates: dict[str, np.ndarray], time: datetime, reference_time: datetime | None) -> dict[str, int]:
    """The index of the field's run and step, or time, found by value among the store's own coordinates."""
    if "time" in coordinates:
        return {"time": _index(coordinates["time"], np.datetime64(_naive(time), "us"), time)}
    if reference_time is None:
        raise StoreUnreadable("A forecast field needs its reference time.")
    return {
        "run": _index(coordinates["run"], np.datetime64(_naive(reference_time), "us"), reference_time),
        "step": _index(coordinates["step"], np.timedelta64(time - reference_time, "us"), time),
    }


def _index(coordinate: np.ndarray, wanted, said) -> int:
    found = np.flatnonzero(coordinate == wanted)
    if not len(found):
        raise StepNotHeld(f"The upstream store has no step at {said.isoformat()}.")
    return int(found[0])


def _naive(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(tzinfo=None)


def _when(wanted: StoreSlice) -> str:
    if wanted.reference_time is None:
        return wanted.time.isoformat()
    return f"{wanted.time.isoformat()} (run {wanted.reference_time.isoformat()})"


def store_coordinate(store, path: str, name: str, known: dict) -> np.ndarray | None:
    """The decoded values a dimension of the array at ``path`` is measured on —
    beside the array or at the store's root, under the dimension's own name —
    or ``None`` when the store has none. ``known`` caches them by where they were found."""
    import zarr

    group = path.rpartition("/")[0]
    for at in dict.fromkeys([f"{group}/{name}" if group else name, name]):
        if at in known:
            return known[at]
        try:
            coordinate = zarr.open_array(store, path=at, mode="r")
        except (FileNotFoundError, KeyError, zarr.errors.ArrayNotFoundError):
            continue
        known[at] = _decoded(np.asarray(coordinate[:]), coordinate.attrs)
        return known[at]
    return None


def one_per_file(array, position: int) -> bool:
    """Whether each file of `array` spans one step of the dimension at `position`. A file is one of its shards, for
    an array that keeps several chunks in a file, else one of its chunks. Whether a step is held is asked of
    the store by file, so a file of more than one step cannot say which of them it holds (#1077)."""
    return (array.shards or array.chunks)[position] == 1


def unpacked(raw: np.ndarray, attrs) -> np.ndarray:
    """A field's real values, as float32, from the numbers its array stores: what its CF attributes
    say, applied as xarray applies them. The cells holding its `_FillValue` or its `missing_value`
    are gaps (NaN), and the rest are scaled by its `scale_factor` and then moved by its
    `add_offset`. Whole numbers it says are `_Unsigned` are read so first.

    Titiler has the same function (``titiler-app/app/store.py``), and must read every array alike."""
    return np.asarray(_real_values(raw, attrs), dtype=np.float32)


def _real_values(raw: np.ndarray, attrs) -> np.ndarray:
    """:func:`unpacked`, before it is rounded to float32."""
    bits = 8 * raw.dtype.itemsize
    unsigned = raw.dtype.kind == "i" and str(attrs.get("_Unsigned")).lower() == "true"
    if unsigned:
        raw = raw.astype(f"u{raw.dtype.itemsize}")
    missing = np.zeros(raw.shape, bool)
    for fill in _numbers(attrs.get("_FillValue")) + _numbers(attrs.get("missing_value")):
        if unsigned and fill < 0:
            fill += 2**bits  # said as the signed number it is stored as
        # A real number is compared as the array's own type rounds it, or -9999.9 would match no float32.
        with np.errstate(over="ignore"):
            missing |= raw == (raw.dtype.type(fill) if raw.dtype.kind == "f" else fill)
    packing = [_numbers(attrs.get(name, neutral)) for name, neutral in (("scale_factor", 1.0), ("add_offset", 0.0))]
    if any(len(numbers) != 1 for numbers in packing):
        raise StoreUnreadable("The upstream store does not say in numbers how this array's values are packed.")
    (scale,), (offset,) = packing
    values = np.where(missing, np.nan, raw) if missing.any() else raw
    if (scale, offset) != (1.0, 0.0):
        values = values.astype("f8") * scale + offset
    return values


def _numbers(said) -> list[float]:
    """The numbers an attribute gives: one, or each of a list. Text is read as the number it spells, or as xarray
    writes a real number's fill value in Zarr version 3: its eight bytes in base64. Any other text gives none."""
    found = []
    for one in said if isinstance(said, list | tuple) else [said]:
        if isinstance(one, str):
            with contextlib.suppress(ValueError, struct.error):
                found += struct.unpack("<d", base64.b64decode(one, validate=True))
                continue
        with contextlib.suppress(TypeError, ValueError):
            found.append(float(one))
    return found


def _decoded(raw: np.ndarray, attrs) -> np.ndarray:
    """A coordinate's values, with times as numpy dates or lengths of time, as xarray writes them:
    whole numbers counting what their attributes say, the missing ones as the smallest int64 or a
    declared fill. Any other packed as a field may be is its real values (:func:`unpacked`)."""
    if raw.dtype.kind in "Mm" or raw.dtype.kind not in "iuf":
        return raw
    units = str(attrs.get("units") or "")
    if " since " not in units and units not in _TIMEDELTA_UNITS:
        return _real_values(raw, attrs) if "scale_factor" in attrs or "add_offset" in attrs else raw
    from xarray.coding.times import decode_cf_datetime, decode_cf_timedelta

    numbers = raw
    if raw.dtype.kind in "iu":
        missing = raw == np.iinfo(np.int64).min if raw.dtype.kind == "i" else np.zeros(raw.shape, bool)
        fill = attrs.get("_FillValue")
        if fill is not None:
            missing |= raw == fill
        numbers = np.where(missing, np.nan, raw.astype("f8")) if missing.any() else raw
    if " since " in units:
        return np.asarray(decode_cf_datetime(numbers, units, attrs.get("calendar")))
    return np.asarray(decode_cf_timedelta(numbers, units))
