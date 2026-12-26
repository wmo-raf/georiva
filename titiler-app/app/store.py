"""How this service reads a map from an Upstream store (ADR 0044 §9, §11).

A **Store asset** is not a file. Its href is a whole Icechunk repository — every
run, every step, every array — and which field it means is its Item's reference
time and valid time plus an array's path in the store. Django publishes those,
with the feed's Pinned locations for the store's data, beside a Remote COG's
href (``dependencies.remote_source``); this module is what turns them into
something the COG reader can tile.

**It follows only what an operator pinned.** A virtual store's chunks are
references into its producer's buckets, and the repository carries its own word
on where those are and how to reach them — any endpoint, any credentials. That
word is discarded on opening: the reader's container settings are built from the
published pins alone, anonymously, at the provider's public endpoint, no further
than each prefix. A chunk anywhere else fails to read, and the response says the
map's data is kept somewhere this feed was not allowed to read.

**It opens plain HTTP only where Django said so** (ADR 0042 §9). A store at an
``http://`` address is opened only when its published entry says its feed allows
plain HTTP; the tile server makes no decision of its own (ADR 0043 §3). An entry
that does not say so does not allow it.

**It keeps a store open.** Opening one costs seconds, reading a field does not
(#656), so one open store is kept per process for each (address, pins, plain
HTTP allowed), and its
coordinates and arrays with it. The same function in core opens a store the same
way (``harvest.upstream.open_repository``); tests on each side keep the two in
agreement.

**It reads one whole field, and writes nothing.** The field is decoded by
whatever chain the store names — for a virtual store, ``gribberish`` — and then
by its array's CF attributes: missing cells become gaps, packed numbers their
real values (:func:`unpacked`). Its unit is whatever that yields. It is georeferenced from the
store's own latitude and longitude, handed to the COG reader as an in-memory
raster, and from there renders exactly as a COG does: the same rescale,
palette and crop. Every upstream read is bounded in time, and a failure is an
error for the request in hand and nothing else.

**It computes a vector field from two** (ADR 0048). Wind speed and direction
are not arrays of a store: Django publishes a vector Variable's timestep as the
store and its u and v, and the field drawn is their magnitude or the bearing
the wind blows from, computed from the two fields read at the same step through
the same open store. Both parts and the result are kept like any field.

**It reads an array with extra axes at its Selection** (wmo-raf/georiva#830).
A store may keep more than one map per step — one per ensemble member,
statistic or pressure level. An entry's ``selection`` names one value of each
such axis; each is found among the store's own coordinates by value and the map
read at that index, both u and v of a vector at the same one. A value the store
does not have, an axis the array does not have, or one not kept one map per
value is a misdescribed store — an error, never a blank tile. A selected map
missing at a step is that step not held. An axis not selected is refused as
before, and an entry with no selection reads exactly as it always has.

**It refreshes on a missing step, and never draws a blank one** (ADR 0044 §10).
The store is kept open at the snapshot it was opened on, and an Upstream store
commits several times a minute while a run arrives: a row can name a step that
came after. In the older snapshot that step is simply empty, and an empty step
reads back as a field of NaN — so before drawing, the reader asks whether the
step is *held*, by key, decoding nothing. If not, the branch is reopened once,
replacing the open store for this process, and asked again; still not held is
an error saying the step is not available upstream. Concurrent misses share
one reopen, and a reopen that fails leaves the open store as it was. A field
that is held and all NaN — a masked variable — is drawn as it is.

A step still not held after a reopen is remembered for ``STORE_MISS_TTL``
seconds (#677): a row can offer a step the store has lost, and without this
each request for it would pay a reopen. A request for a remembered step still
asks the open store, so one another request's reopen has found is drawn.

**It is warmed at start, and kept warm** (#684, #706). Each worker opens the
stores of published Store assets as it comes up, and each store published while
it runs, in the background, through :func:`opened_store` and
:meth:`OpenStore.warm`, so the open recorded above is paid before a user's first
map asks. A store no published asset names any more is let go with
:func:`forget`. ``app.warm`` says how.

**It keeps the fields it decoded** (ADR 0044 §13; #663). A store's chunk is one
whole field and every tile of a map needs all of it, so each process keeps up
to ``STORE_FIELD_CACHE_BYTES`` of decoded fields, least recently used out
first, and concurrent requests for a field not yet kept wait on one read. A
failed read is not kept: the next request reads again. A held step's field
does not change, so a reopen keeps them all; a store rewritten upstream may be
drawn as it was until its fields are evicted. COG tiles are not kept here —
they range-read only the bytes they need (ADR 0043 §9).
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import logging
import re
import struct
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import TimeoutError as TimedOut
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from time import monotonic

import numpy as np

from app.config import STORE_CONNECT_TIMEOUT, STORE_FIELD_CACHE_BYTES, STORE_MISS_TTL, STORE_READ_TIMEOUT

logger = logging.getLogger(__name__)

#: The branch a store is read at: its tip, not a snapshot a harvest saw (ADR 0044 §10).
BRANCH = "main"

# ---------------------------------------------------------------------------
# What a request asks for
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Vector:
    """What a vector field (ADR 0048) is computed from: its eastward (``u``) and
    northward (``v``) arrays, and which of :data:`VECTOR_TRANSFORMS` it is.
    Django's ``VectorComponents``, as a published entry names it."""

    u: str
    v: str
    transform: str

    @property
    def arrays(self) -> tuple[str, str]:
        return (self.u, self.v)


@dataclass(frozen=True)
class StoreSlice:
    """One field of an Upstream store: what a Store asset at one timestep names.

    Handed to the reader in place of a COG's URL. ``chunk_locations`` are the
    feed's Pinned locations for the store's data, each prefix as the store
    declares it with its region (empty where it has none), sorted, so that two
    requests naming the same pins share one open store. ``allow_http`` is the
    feed's word on whether a plain ``http`` store may be opened.

    A vector field (ADR 0048) names no array: ``vector`` names the two it is
    computed from at the same step.

    ``selection`` is the Selection (#830): one value of each of the array's
    extra axes, as (dimension, value) pairs sorted by dimension; empty for none.
    """

    store: str
    array: str
    chunk_locations: tuple[tuple[str, str], ...]
    time: datetime
    reftime: datetime | None = None
    allow_http: bool = False
    vector: Vector | None = None
    selection: tuple[tuple[str, str | int | float], ...] = ()

    @classmethod
    def published(cls, entry: dict, time: datetime, reftime: datetime | None) -> StoreSlice:
        """The slice a published entry names at this timestep. Raises
        :class:`StoreMisdescribed` for an entry that is not Django's shape."""
        store, arrays, chunk_locations, allow_http = published_store(entry)
        vector = Vector(*arrays, transform=entry["vector"]["transform"]) if len(arrays) == 2 else None
        return cls(
            store=store,
            array="" if vector else arrays[0],
            vector=vector,
            chunk_locations=chunk_locations,
            time=time,
            reftime=reftime,
            allow_http=allow_http,
            selection=published_selection(entry),
        )

    def components(self) -> tuple[StoreSlice, StoreSlice]:
        """The u and v fields a vector field is computed from."""
        return tuple(replace(self, array=array, vector=None) for array in self.vector.arrays)

    def __str__(self) -> str:
        at = self.time.isoformat() if self.reftime is None else f"{self.reftime.isoformat()}+{self.time.isoformat()}"
        vector = self.vector
        arrays = f"{vector.transform}({vector.u},{vector.v})" if vector else self.array
        selected = "".join(f"[{name}={value}]" for name, value in self.selection)
        return f"{self.store}#{arrays}{selected}@{at}"


def is_store_entry(value: str) -> bool:
    """Whether a remote-assets hash value is a Store asset's entry rather than a
    Remote COG's href: an entry is a JSON object, and an href opens with its
    scheme. Told apart as Django tells them apart
    (``_is_store_entry`` in ``georiva/core/machine_plane/remote_assets.py``)."""
    return value.startswith("{")


#: What a vector field may be computed as, from its u and v (ADR 0048). Django's
#: ``Variable.TransformType`` values for them.
VECTOR_MAGNITUDE = "vector_magnitude"
VECTOR_DIRECTION = "vector_direction"
VECTOR_TRANSFORMS = (VECTOR_MAGNITUDE, VECTOR_DIRECTION)


def published_store(entry) -> tuple[str, tuple[str, ...], tuple[tuple[str, str], ...], bool]:
    """The store, the arrays read from it, the pins and whether plain HTTP is
    allowed, as a published entry names them, the pins as every request spells
    them. The arrays are one, or a vector's u and v. Raises
    :class:`StoreMisdescribed` for an entry that is not Django's shape, or for
    a plain ``http`` store its feed does not allow, or a selection that is not
    Django's shape (:func:`published_selection`). What a tile reads and what
    the warm-up opens are both named here, so a warmed store is the one a tile finds."""
    if not isinstance(entry, dict):
        entry = {}
    store, places = entry.get("store"), entry.get("chunk_locations") or {}
    arrays = _published_arrays(entry)
    if not isinstance(store, str) or arrays is None or not isinstance(places, dict):
        raise StoreMisdescribed("The published description of this upstream store is incomplete.")
    published_selection(entry)
    if not store.startswith(("https://", "http://")):
        raise StoreMisdescribed("The upstream store's address is not an http(s) URL.")
    # Only Django's own `true` allows it: anything else, or nothing, does not.
    allow_http = entry.get("allow_http") is True
    _may_open(store, allow_http)
    pins = tuple(sorted((str(prefix), str(region or "")) for prefix, region in places.items()))
    return store, arrays, pins, allow_http


def published_selection(entry: dict) -> tuple[tuple[str, str | int | float], ...]:
    """The Selection an entry names (#830), as (dimension, value) pairs sorted by
    dimension; empty where it names none. Raises :class:`StoreMisdescribed` for
    one that is not a JSON object naming each dimension's one value, a string
    or a number."""
    selection = entry.get("selection")
    if selection is None:
        return ()
    if not isinstance(selection, dict) or not all(
        isinstance(name, str) and name and isinstance(value, str | int | float) and not isinstance(value, bool)
        for name, value in selection.items()
    ):
        raise StoreMisdescribed("The published description of this upstream store is incomplete.")
    return tuple(sorted(selection.items()))


def _published_arrays(entry: dict) -> tuple[str, ...] | None:
    """The array an entry names, or a vector entry's u and v; ``None`` for neither."""
    vector = entry.get("vector")
    if vector is None:
        array = entry.get("array")
        return (array,) if isinstance(array, str) and array else None
    if not isinstance(vector, dict) or vector.get("transform") not in VECTOR_TRANSFORMS:
        return None
    u, v = vector.get("u"), vector.get("v")
    if not isinstance(u, str) or not isinstance(v, str) or not u or not v:
        return None
    return (u, v)


# ---------------------------------------------------------------------------
# What goes wrong, in words a map user can be shown
# ---------------------------------------------------------------------------


class StoreError(Exception):
    """A store read that failed. ``status_code`` and ``detail`` are the response."""

    status_code = 502

    def __init__(self, detail: str):
        super().__init__(detail)
        self.detail = detail


class StoreUnreachable(StoreError):
    """The store, or the place its data lives, did not answer in time or at all."""

    status_code = 504


class StoreMisdescribed(StoreError):
    """The store is not laid out as a map-shaped store is, or was published wrong."""

    status_code = 502


class StoreStepMissing(StoreError):
    """The store does not hold this time step. "time" is in every detail, so the
    WMTS shim blames TIME as it does for a COG that is not there."""

    status_code = 404


class StoreStepNotHeld(StoreStepMissing):
    """The open store does not hold this step: a newer snapshot may (ADR 0044 §10)."""


class StoreDataNotPinned(StoreError):
    """The field's data is in a place the feed's pins do not include.

    An operator may have declined a place the sampled run did not need and
    another run does (ADR 0044 §11). The cure is to re-check the Upstream, so
    that is what the response says.
    """

    status_code = 502


#: A step the open store does not hold; said to a map user once a reopen did not find it either.
NOT_HELD = "This time step is not available upstream yet."

NOT_PINNED = (
    "This map's data is kept somewhere this feed was not allowed to read. "
    "Re-check the upstream to confirm where its data lives."
)


# ---------------------------------------------------------------------------
# Where a store's data may be read
# ---------------------------------------------------------------------------

#: An S3 bucket's name, and a Google bucket's (dots and underscores allowed).
#: Spelled to match ``georiva/harvest/asset_hosts.py``.
_BUCKET_NAMES = {
    "s3": re.compile(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]"),
    "gs": re.compile(r"[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]"),
}

#: How a Google bucket is read: its public endpoint, anonymously. Options only
#: bound how long a read may take; nothing here names an address. A test points
#: this at a stand-in for the provider, which is the one reason it is a name.
_TIMEOUTS = {"timeout": f"{STORE_READ_TIMEOUT}s", "connect_timeout": f"{STORE_CONNECT_TIMEOUT}s"}
GCS_OPTIONS = dict(_TIMEOUTS)


#: A web place's host, as Django's ``chunk_place`` takes it: lower case,
#: dotted, ending in a label that is no number. Spelled to match it.
_HOST_NAME = re.compile(r"(?=.{1,253}\Z)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?")

#: How a web place is read: at its own address, anonymously, every request bounded.
HTTP_OPTIONS = dict(_TIMEOUTS)


def place_kind(prefix: str) -> str | None:
    """``"s3"`` or ``"gs"`` for a prefix naming a bucket of that kind, or a
    folder of one, and ``"https"`` for a folder of a web host spelled as the
    reader matches it; ending in a slash; ``None`` for anything else (ADR 0044 §11)."""
    if not prefix.endswith("/") or not prefix.isascii():
        return None
    if any(char.isspace() or not char.isprintable() or char == "\\" for char in prefix):
        return None
    scheme, separator, rest = prefix.partition("://")
    if not separator:
        return None
    if scheme == "https":
        host, _, path = rest.partition("/")
        folders = path[:-1].split("/") if path else []
        if not _HOST_NAME.fullmatch(host):
            return None
        if any(folder in ("", ".", "..") or not set(folder).isdisjoint("%?#") for folder in folders):
            return None
        return scheme
    name = _BUCKET_NAMES.get(scheme)
    if name is None or not name.fullmatch(rest.partition("/")[0]):
        return None
    return scheme


def _container(prefix: str, region: str):
    """The container settings and the credentials one pinned place is read with."""
    import icechunk

    kind = place_kind(prefix)
    if kind == "s3":
        reader = icechunk.s3_store(
            region=region or None, anonymous=True, network_stream_timeout_seconds=int(STORE_READ_TIMEOUT)
        )
        return icechunk.VirtualChunkContainer(prefix, reader), icechunk.s3_anonymous_credentials()
    if kind == "gs":
        reader = icechunk.gcs_store(dict(GCS_OPTIONS))
        return icechunk.VirtualChunkContainer(prefix, reader), icechunk.gcs_credentials(anonymous=True)
    if kind == "https":
        reader = icechunk.http_store(opts=dict(HTTP_OPTIONS))
        return icechunk.VirtualChunkContainer(prefix, reader), icechunk.credentials.HttpAccess
    # Django publishes no other kind. Meeting one means something else wrote
    # the entry, and a reader that guessed would be following it.
    raise StoreMisdescribed("This feed names a place for its data that maps are never read from.")


def _may_open(href: str, allow_http: bool) -> None:
    """Raise :class:`StoreMisdescribed` for a plain ``http`` store whose feed does not allow it."""
    if href[: len("http://")].lower() == "http://" and not allow_http:
        raise StoreMisdescribed("This upstream store is at a plain http address, which its feed does not allow.")


def storage(href: str, *, allow_http: bool = False):
    """The repository at ``href``, read over HTTP with every request bounded:
    over plain HTTP only where ``allow_http``, the feed's word as Django published it."""
    import icechunk

    _may_open(href, allow_http)
    options = dict(_TIMEOUTS)
    if allow_http and href[: len("http://")].lower() == "http://":
        options["allow_http"] = "true"
    # A closing slash, as some publishers spell a store's address, makes every key `…//repo`, which no
    # object store answers (#825): the address is the same store without it.
    return icechunk.http_storage(href.rstrip("/"), opts=options)


def open_repository(repository_storage, chunk_locations: tuple[tuple[str, str], ...]):
    """Open the repository in ``repository_storage``, following its data only
    into ``chunk_locations``.

    The container configuration inside the repository is discarded and one is
    built from the pins alone — anonymous, the provider's public endpoint, those
    prefixes only — whatever the repository says of where its chunks live or
    how to reach them. Everything else it says of itself is kept: it names no
    address, and a large store's own caching is what makes it quick to open.
    """
    import icechunk

    # Opened first with nowhere authorised: that reads its settings and none of its data.
    repository = icechunk.Repository.open(repository_storage)
    config = repository.config
    config.clear_virtual_chunk_containers()
    credentials = {}
    for prefix, region in chunk_locations:
        container, credential = _container(prefix, region)
        config.set_virtual_chunk_container(container)
        credentials[prefix] = credential
    return repository.reopen(
        config=config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(credentials) if credentials else None,
    )


# ---------------------------------------------------------------------------
# A store kept open
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Field:
    """One decoded field, rows north to south, on a regular latitude/longitude grid."""

    values: np.ndarray
    west: float
    north: float
    x_resolution: float
    y_resolution: float


class OpenStore:
    """A store opened read-only at the tip of its branch, with what has been
    learnt of it: arrays opened, coordinates read. Both are kept because
    opening an array was measured at seconds and coordinates are small.

    Coordinates are read once per open store. A store's coordinates only grow,
    and at the end, so a run or step found here stays where it was found.
    """

    def __init__(self, store):
        self.store = store
        self._arrays: dict = {}
        self._coordinates: dict = {}
        self._lock = threading.Lock()

    def _array(self, path: str):
        import zarr

        with self._lock:
            if path not in self._arrays:
                self._arrays[path] = zarr.open_array(self.store, path=path, mode="r")
            return self._arrays[path]

    def _coordinate(self, path: str, name: str) -> np.ndarray:
        """The values a dimension of the array at ``path`` is measured on. It sits
        beside the array or at the store's root, under the dimension's own name."""
        import zarr

        group = path.rpartition("/")[0]
        for at in dict.fromkeys([f"{group}/{name}" if group else name, name]):
            with self._lock:
                if at in self._coordinates:
                    return self._coordinates[at]
            try:
                coordinate = zarr.open_array(self.store, path=at, mode="r")
            except (FileNotFoundError, KeyError, zarr.errors.ArrayNotFoundError):
                continue
            values = _decoded(np.asarray(coordinate[:]), coordinate.attrs)
            if values.ndim != 1:
                raise StoreMisdescribed(f"The upstream store's “{name}” is not a list of values.")
            with self._lock:
                self._coordinates[at] = values
            return values
        raise StoreMisdescribed(f"The upstream store has no “{name}” to place its maps by.")

    def _dimensions(self, path: str):
        """The array at ``path``, its dimensions' names, and the coordinates each is measured on."""
        array = self._array(path)
        names = getattr(array.metadata, "dimension_names", None)
        if not names or len(names) != array.ndim or None in names:
            raise StoreMisdescribed("This upstream array is not one map per time step.")
        names = [str(name) for name in names]
        return array, names, [self._coordinate(path, name) for name in names]

    def warm(self, path: str) -> None:
        """Open the array at ``path`` and read its coordinates, decoding no field:
        all a first tile of it pays before its field (#684). The coordinates of
        any extra axes are read too, whatever a Selection will make of them."""
        self._dimensions(path)

    def field(
        self,
        path: str,
        time: datetime,
        reftime: datetime | None,
        selection: tuple[tuple[str, str | int | float], ...] = (),
    ) -> Field:
        array, names, measured = self._dimensions(path)
        chosen = dict(selection)
        for name, value in selection:
            if name not in names:
                raise StoreMisdescribed(
                    f"This upstream array has no “{name}” to read at “{value}”: it is divided up by "
                    + ", ".join(f"“{other}”" for other in names)
                    + "."
                )
        axes = _axes(names, measured, set(chosen))
        at: dict = {
            part: _selected_index(values, part.name, chosen[part.name])
            for part, values in zip(axes, measured, strict=True)
            if isinstance(part, Selected)
        }
        # Whether a step is held is asked by file, so one file must be one map: a
        # shard, where the array keeps several chunks in a file (#1077).
        spans = array.shards or array.chunks
        for part in at:
            if spans[axes.index(part)] != 1:
                raise StoreMisdescribed(f"This upstream store does not keep one map per “{part.name}” value.")
        when = _where(dict(zip(axes, measured, strict=True)), time, reftime)
        for part in when:
            if spans[axes.index(part)] != 1:
                raise StoreMisdescribed("This upstream store does not keep one map per time step.")
        at.update(when)

        cell = tuple(at.get(part, 0) for part in axes)
        if not self._held(f"{path}/{array.metadata.encode_chunk_key(cell)}"):
            raise StoreStepNotHeld(NOT_HELD)

        values = unpacked(np.asarray(array[tuple(at.get(part, slice(None)) for part in axes)]), array.attrs)
        if axes.index("x") < axes.index("y"):
            values = values.T
        y, x = measured[axes.index("y")], measured[axes.index("x")]
        return _georeferenced(values, y.astype("f8"), x.astype("f8"))

    def _held(self, key: str) -> bool:
        """Whether the store holds data at a chunk key: asked by key, nothing decoded."""
        return bool(asyncio.run(self.store.exists(key)))


def _where(coordinates: dict[str, np.ndarray], time: datetime, reftime: datetime | None) -> dict[str, int]:
    """The index of the requested run and step, or time, on each time axis.

    Selected by value: the run is the request's reftime and the step its time
    less its reftime, found among the store's own coordinates.
    """
    if "time" in coordinates:
        return {"time": _index(coordinates["time"], np.datetime64(_naive(time), "us"))}
    if reftime is None:
        raise StoreStepMissing("A forecast time step needs its reftime.")
    run = _index(coordinates["run"], np.datetime64(_naive(reftime), "us"))
    step = _index(coordinates["step"], np.timedelta64(time - reftime, "us"))
    return {"run": run, "step": step}


@dataclass(frozen=True)
class Selected:
    """The part a dimension a Selection names is (#830): read at one value of it."""

    name: str


def _axes(names: list[str], measured: list[np.ndarray], selected: set[str] = frozenset()) -> list[str | Selected]:
    """Which part each dimension is — "run", "step", "time", "y", "x" — from
    the coordinates it is measured on and, for the grid, its name; or
    :class:`Selected`, for a dimension in ``selected``, read at one value."""
    axes = []
    for name, values in zip(names, measured, strict=True):
        lowered = name.lower()
        if name in selected:
            axes.append(Selected(name))
        elif values.dtype.kind == "M":
            axes.append("time")
        elif values.dtype.kind == "m":
            axes.append("step")
        elif lowered in ("lat", "latitude", "y"):
            axes.append("y")
        elif lowered in ("lon", "longitude", "x"):
            axes.append("x")
        else:
            raise StoreMisdescribed(f"This upstream array is divided up in a way maps are not drawn from (“{name}”).")
    if "step" in axes and axes.count("time") == 1:
        axes[axes.index("time")] = "run"
    if sorted(part for part in axes if isinstance(part, str)) not in (
        sorted(["run", "step", "y", "x"]),
        sorted(["time", "y", "x"]),
    ):
        raise StoreMisdescribed("This upstream array is not one map per time step on a latitude/longitude grid.")
    return axes


def _selected_index(values: np.ndarray, name: str, wanted: str | int | float) -> int:
    """The index of ``wanted`` among the values of the dimension ``name``,
    the first where it is more than once (#830).

    A number matches a numeric coordinate by value (850 is 850.0); a string
    matches a coordinate of strings, bytes read as UTF-8. Nothing else matches,
    and a value not found is a misdescribed store: the store a Selection was
    made against no longer has it.
    """
    kind = values.dtype.kind
    found = []
    if isinstance(wanted, str) and kind in "USOT":
        texts = [_text(value) for value in values.tolist()]
        found = [index for index, text in enumerate(texts) if text == wanted]
    elif isinstance(wanted, int | float) and not isinstance(wanted, bool) and kind in "iuf":
        found = np.flatnonzero(values == wanted).tolist()
    if not found:
        raise StoreMisdescribed(f"The upstream store has no “{wanted}” among the values of “{name}”.")
    return int(found[0])


def _text(value) -> str:
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)


def _index(values: np.ndarray, wanted) -> int:
    found = np.flatnonzero(values == wanted)
    if not len(found):
        raise StoreStepNotHeld(NOT_HELD)
    return int(found[0])


def _naive(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(tzinfo=None)


def unpacked(raw: np.ndarray, attrs) -> np.ndarray:
    """A field's real values, from the numbers its array stores: what its CF attributes say, applied
    as xarray applies them. The cells holding its `_FillValue` or its `missing_value` are gaps
    (NaN), and the rest are scaled by its `scale_factor` and then moved by its `add_offset`. Whole
    numbers it says are `_Unsigned` are read so first. Real numbers keep the type they are stored
    in, and whole ones become float32.

    Core has the same function (``core/values/store.py``), and must read every array alike."""
    kept = np.result_type(raw.dtype if raw.dtype.kind == "f" else "f4", "f4")
    return _real_values(raw, attrs).astype(kept, copy=False)


def _real_values(raw: np.ndarray, attrs) -> np.ndarray:
    """:func:`unpacked`, before it is rounded to the type it is kept in."""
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
        raise StoreMisdescribed("This upstream store does not say in numbers how its values are packed.")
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


def _decoded(values: np.ndarray, attrs) -> np.ndarray:
    """A coordinate's values, with times as numpy dates or lengths of time.

    As xarray writes times: whole numbers, with what they count in their
    attributes — the missing ones as the smallest int64 or a declared fill.
    Any other packed as a field may be is its real values (:func:`unpacked`).
    """
    if values.dtype.kind in "Mm" or values.dtype.kind not in "iuf":
        return values
    units = str(attrs.get("units") or "")
    if " since " not in units and units not in _TIMEDELTA_UNITS:
        return _real_values(values, attrs) if "scale_factor" in attrs or "add_offset" in attrs else values
    from xarray.coding.times import decode_cf_datetime, decode_cf_timedelta

    numbers = values
    if values.dtype.kind in "iu":
        missing = values == np.iinfo(np.int64).min if values.dtype.kind == "i" else np.zeros(values.shape, bool)
        fill = attrs.get("_FillValue")
        if fill is not None:
            missing |= values == fill
        numbers = np.where(missing, np.nan, values.astype("f8")) if missing.any() else values
    if " since " in units:
        return np.asarray(decode_cf_datetime(numbers, units, attrs.get("calendar")))
    return np.asarray(decode_cf_timedelta(numbers, units))


_TIMEDELTA_UNITS = frozenset({"days", "hours", "minutes", "seconds", "milliseconds", "microseconds", "nanoseconds"})


def _georeferenced(values: np.ndarray, latitudes: np.ndarray, longitudes: np.ndarray) -> Field:
    """``values`` placed on the grid its coordinates describe, north-up.

    Coordinates are cell centres on a regular grid. A store decoded north-up
    (``gribberish``'s ``north_up``) needs no flip; one written south-up is
    flipped here, so the raster is north-up whichever it is.
    """
    if values.shape != (len(latitudes), len(longitudes)) or min(values.shape) < 2:
        raise StoreMisdescribed("This upstream map does not match its own latitudes and longitudes.")
    if latitudes[0] < latitudes[-1]:
        values, latitudes = values[::-1], latitudes[::-1]
    x_resolution = (longitudes[-1] - longitudes[0]) / (len(longitudes) - 1)
    y_resolution = (latitudes[0] - latitudes[-1]) / (len(latitudes) - 1)
    regular = np.allclose(np.diff(longitudes), x_resolution, rtol=1e-4) and np.allclose(
        -np.diff(latitudes), y_resolution, rtol=1e-4
    )
    if x_resolution <= 0 or y_resolution <= 0 or not regular:
        raise StoreMisdescribed("This upstream map is not on a regular latitude/longitude grid.")
    return Field(
        values=values,
        west=float(longitudes[0] - x_resolution / 2),
        north=float(latitudes[0] + y_resolution / 2),
        x_resolution=float(x_resolution),
        y_resolution=float(y_resolution),
    )


# ---------------------------------------------------------------------------
# One open store per process, per (address, pins)
# ---------------------------------------------------------------------------


@dataclass
class _Opened:
    stores: dict = field(default_factory=dict)
    locks: dict = field(default_factory=dict)
    #: The reopen under way for each store, which requests that miss meanwhile wait on.
    reopens: dict = field(default_factory=dict)
    #: Each step a reopened store still did not hold, and the ``monotonic()`` time it may be looked for again.
    misses: dict[StoreSlice, float] = field(default_factory=dict)
    #: How many times each store has been let go: an open begun before the
    #: latest is handed to its own request but not kept (#706).
    forgets: dict = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)


_opened = _Opened()


def _key_lock(key) -> threading.Lock:
    with _opened.lock:
        return _opened.locks.setdefault(key, threading.Lock())


def _open(href: str, chunk_locations: tuple[tuple[str, str], ...], allow_http: bool) -> OpenStore:
    """The store at ``href`` opened at the tip of its branch, and kept for this process.

    Unless it was let go while this opened: the request that opened it draws
    from it, and the next opens it again, rather than a store no published
    asset names coming back to stay.
    """
    key = (href, chunk_locations, allow_http)
    with _opened.lock:
        forgets = _opened.forgets.get(key, 0)
    repository = open_repository(storage(href, allow_http=allow_http), chunk_locations)
    opened = OpenStore(repository.readonly_session(BRANCH).store)
    with _opened.lock:
        if _opened.forgets.get(key, 0) == forgets:
            _opened.stores[key] = opened
    return opened


def opened_store(href: str, chunk_locations: tuple[tuple[str, str], ...], allow_http: bool = False) -> OpenStore:
    """The store at ``href`` read with these pins, opened once per process —
    over plain HTTP only where ``allow_http``.

    Concurrent first requests wait on one open rather than each paying for
    their own. An open that fails leaves nothing behind, so the next request
    tries again. Unbounded itself: :func:`read_field` bounds it with the read.
    """
    _may_open(href, allow_http)
    key = (href, chunk_locations, allow_http)
    with _opened.lock:
        if key in _opened.stores:
            return _opened.stores[key]
    with _key_lock(key):
        with _opened.lock:
            if key in _opened.stores:
                return _opened.stores[key]
        logger.info("Opening upstream store %s", href)
        return _open(href, chunk_locations, allow_http)


def reopened_store(
    href: str, chunk_locations: tuple[tuple[str, str], ...], allow_http: bool, stale: OpenStore
) -> OpenStore:
    """The store at ``href`` reopened at the tip of its branch, because ``stale``
    did not hold a step a request asked for.

    The reopened store replaces ``stale`` for every later request in this
    process. Requests that miss while a reopen is under way share it, whether
    it succeeds or fails; one that finds ``stale`` already replaced uses the
    replacement. A reopen that fails leaves ``stale`` open, so the steps it
    holds still draw.
    """
    key = (href, chunk_locations, allow_http)
    with _opened.lock:
        current = _opened.stores.get(key)
        if current is not None and current is not stale:
            return current
        underway = _opened.reopens.get(key)
        mine = underway is None
        if mine:
            underway = _opened.reopens[key] = Future()
    if not mine:
        return underway.result()
    try:
        logger.info("Reopening upstream store %s: a requested step is not in the snapshot it has open", href)
        with _key_lock(key):
            opened = _open(href, chunk_locations, allow_http)
    except BaseException as failed:
        underway.set_exception(failed)
        raise
    else:
        underway.set_result(opened)
        return opened
    finally:
        with _opened.lock:
            _opened.reopens.pop(key, None)


def open_keys() -> set[tuple[str, tuple[tuple[str, str], ...], bool]]:
    """The (address, pins, plain HTTP allowed) of every store this process has open."""
    with _opened.lock:
        return set(_opened.stores)


def forget(href: str, chunk_locations: tuple[tuple[str, str], ...], allow_http: bool = False) -> None:
    """Let go of the store at ``href`` read with these pins, and every field
    kept from it (#706). A request holding it already draws on; the next one
    opens it again.

    An open or reopen under way finishes for the request that began it, and is
    not kept; nor is a field still being read from it, nor a step such a read
    finds missing. The store's lock is
    kept, so a request that opens it again waits on one still opening.
    """
    key = (href, chunk_locations, allow_http)
    with _opened.lock:
        _opened.forgets[key] = _opened.forgets.get(key, 0) + 1
        _opened.stores.pop(key, None)
        for missed in [slice_ for slice_ in _opened.misses if _store_key(slice_) == key]:
            del _opened.misses[missed]
    _fields.forget(key)


def _store_key(target: StoreSlice) -> tuple[str, tuple[tuple[str, str], ...], bool]:
    return target.store, target.chunk_locations, target.allow_http


def forget_all() -> None:
    """Drop every open store and every field kept. For tests, which open a new local store each."""
    _fields.clear()
    with _opened.lock:
        _opened.stores.clear()
        _opened.locks.clear()
        _opened.reopens.clear()
        _opened.forgets.clear()
        _opened.misses.clear()


def read_field(target: StoreSlice) -> Field:
    """The field ``target`` names: kept by this process, or decoded now and kept.
    A vector field is computed from its u and v."""
    return _fields.kept_or_read(target, _computed if target.vector else _decode)


def _computed(target: StoreSlice) -> Field:
    """A vector field, from its u and v at the same step (ADR 0048): the speed
    or the bearing the wind blows from. The same arithmetic as core's
    ``geoprocessing.wind``, across the process boundary.

    Both parts kept already are used as they are. Otherwise both are decoded
    together — from one opening of the store, within one ``STORE_READ_TIMEOUT``
    — so a reopen for one part never pairs it with the other from an older
    snapshot; and both are kept, for a map of either."""
    parts = target.components()
    kept = [_fields.get(part) for part in parts]
    if None in kept:
        generation = _fields.generation(_store_key(target))
        kept = _decode_together(parts, missing=target)
        for part, found in zip(parts, kept, strict=True):
            _fields.put(part, found, forgets=generation)
    u, v = kept
    if u.values.shape != v.values.shape or (u.west, u.north, u.x_resolution, u.y_resolution) != (
        v.west,
        v.north,
        v.x_resolution,
        v.y_resolution,
    ):
        raise StoreMisdescribed(f"The upstream arrays “{target.vector.u}” and “{target.vector.v}” are not on one grid.")
    with np.errstate(invalid="ignore"):
        if target.vector.transform == VECTOR_MAGNITUDE:
            values = np.hypot(u.values, v.values)
        else:
            values = np.mod(np.degrees(np.arctan2(u.values, v.values)) + 180.0, 360.0)
            values = np.where(values >= 360.0, 0.0, values)
    return replace(u, values=np.asarray(values))


def _decode(target: StoreSlice) -> Field:
    """Decode the field ``target`` names (see :func:`_decode_together`)."""
    (found,) = _decode_together((target,), missing=target)
    return found


def _decode_together(parts: tuple[StoreSlice, ...], missing: StoreSlice) -> tuple[Field, ...]:
    """Decode the fields ``parts`` name, all of one store and step: opening the
    store if this process has not yet, reopening it once if a step is not held
    and reading every part again from the reopened one, all within one
    ``STORE_READ_TIMEOUT``. A step a reopen did not find is remembered as
    ``missing`` — the field asked for."""
    key = _store_key(missing)

    def read_all(opened: OpenStore) -> tuple[Field, ...]:
        return tuple(opened.field(part.array, part.time, part.reftime, part.selection) for part in parts)

    def read() -> tuple[Field, ...]:
        with _opened.lock:
            forgets = _opened.forgets.get(key, 0)
        opened = opened_store(*key)
        try:
            return read_all(opened)
        except StoreStepNotHeld:
            if _remembered_missing(missing):
                raise
            fresher = reopened_store(*key, stale=opened)
        try:
            return read_all(fresher)
        except StoreStepNotHeld:
            _remember_missing(missing, forgets)
            raise

    return _bounded(read)


class FieldCache:
    """Decoded fields, at most ``capacity`` bytes of them, least recently used out first.

    Keyed by the whole :class:`StoreSlice` — store, array, Selection, run and step, and the
    pins too, so a field read under one feed's pins is never handed to a request
    naming others. A field is kept read-only, since every request shares it. One
    larger than the whole cache is not kept, rather than emptying it for nothing.
    """

    def __init__(self, capacity: int):
        self.capacity = capacity
        self.size = 0
        self._kept: OrderedDict[StoreSlice, Field] = OrderedDict()
        #: The read under way for each field not yet kept, which requests for it meanwhile wait on.
        self._reads: dict[StoreSlice, Future] = {}
        #: How many times each store's fields have been let go: a read begun before the latest is not kept.
        self._forgets: dict[tuple[str, tuple[tuple[str, str], ...], bool], int] = {}
        self._lock = threading.Lock()

    def get(self, target: StoreSlice) -> Field | None:
        with self._lock:
            return self._get(target)

    def _get(self, target: StoreSlice) -> Field | None:
        found = self._kept.get(target)
        if found is not None:
            self._kept.move_to_end(target)
        return found

    def kept_or_read(self, target: StoreSlice, read: Callable[[StoreSlice], Field]) -> Field:
        """The field kept for ``target``, or ``read(target)`` kept and returned.

        Concurrent requests for a field not yet kept share one read, whether it
        succeeds or fails; a failure is not kept, so the next request reads again.
        """
        with self._lock:
            found = self._get(target)
            if found is not None:
                return found
            underway = self._reads.get(target)
            mine = underway is None
            if mine:
                underway = self._reads[target] = Future()
                forgets = self._forgets.get(_store_key(target), 0)
        if not mine:
            return underway.result()
        try:
            found = read(target)
        except BaseException as failed:
            underway.set_exception(failed)
            raise
        else:
            self.put(target, found, forgets=forgets)
            underway.set_result(found)
            return found
        finally:
            with self._lock:
                self._reads.pop(target, None)

    def put(self, target: StoreSlice, found: Field, forgets: int | None = None) -> None:
        """Keep ``found`` for ``target``; not if its store was let go since ``forgets`` was counted."""
        found.values.flags.writeable = False
        cost = found.values.nbytes
        if cost > self.capacity:
            return
        with self._lock:
            if forgets is not None and self._forgets.get(_store_key(target), 0) != forgets:
                return
            if target in self._kept:
                self.size -= self._kept.pop(target).values.nbytes
            while self._kept and self.size + cost > self.capacity:
                self.size -= self._kept.popitem(last=False)[1].values.nbytes
            self._kept[target] = found
            self.size += cost

    def generation(self, store_key: tuple[str, tuple[tuple[str, str], ...], bool]) -> int:
        """How many times the store at this (address, pins) has been let go: a
        read begun at one generation is kept only while it is still the current one."""
        with self._lock:
            return self._forgets.get(store_key, 0)

    def forget(self, store_key: tuple[str, tuple[tuple[str, str], ...], bool]) -> None:
        """Drop every field kept from the store at this (address, pins).

        A read under way finishes for the requests waiting on it, and is not kept.
        """
        with self._lock:
            self._forgets[store_key] = self._forgets.get(store_key, 0) + 1
            for target in [target for target in self._kept if _store_key(target) == store_key]:
                self.size -= self._kept.pop(target).values.nbytes

    def clear(self) -> None:
        with self._lock:
            self._kept.clear()
            self._reads.clear()
            self._forgets.clear()
            self.size = 0


_fields = FieldCache(STORE_FIELD_CACHE_BYTES)


def _forget_expired_misses(now: float) -> None:
    """Drop every remembered miss whose time has passed. Called holding ``_opened.lock``."""
    for expired in [slice_ for slice_, until in _opened.misses.items() if until <= now]:
        del _opened.misses[expired]


def _remembered_missing(target: StoreSlice) -> bool:
    """Whether a reopen looked for this step less than ``STORE_MISS_TTL`` seconds ago and did not find it."""
    with _opened.lock:
        _forget_expired_misses(monotonic())
        return target in _opened.misses


def _remember_missing(target: StoreSlice, forgets: int) -> None:
    """Remember that a reopened store does not hold this step, warning once per window.

    Not if the store was let go since ``forgets`` was counted, as the read began
    (#706): a miss is the store's, and goes with it.
    """
    now = monotonic()
    with _opened.lock:
        if _opened.forgets.get(_store_key(target), 0) != forgets:
            return
        _forget_expired_misses(now)
        if target in _opened.misses:  # a request that shared this reopen remembered it already
            return
        _opened.misses[target] = now + STORE_MISS_TTL
    logger.warning(
        "Upstream step %s is not held even after reopening the store; not looking again for %g seconds",
        target,
        STORE_MISS_TTL,
    )


#: How icechunk says a chunk lies outside every container the reader was given,
#: or in one it was not authorised for. Other failures that mention virtual
#: chunks — a truncated or rewritten object in a pinned place — are not this.
_NOT_FOLLOWED = (
    "resolves to the url prefix",
    "no virtual chunk container can handle",
    "no matching virtual chunk container",
    "authorize the virtual chunk container",
)


def _bounded(call: Callable):
    """``call()``, in a thread of its own, given ``STORE_READ_TIMEOUT`` seconds.

    The library's own timeouts bound each request it makes; this bounds them all
    together, so a store that answers slowly but steadily cannot hold the tile
    longer either. Whatever the library raises becomes a :class:`StoreError`.
    A call that overruns is abandoned, not stopped: its thread ends when the
    library's own timeouts end it.
    """
    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="store-read")
    try:
        return pool.submit(call).result(timeout=STORE_READ_TIMEOUT)
    except TimedOut as late:
        raise StoreUnreachable(f"The upstream store did not answer within {int(STORE_READ_TIMEOUT)} seconds.") from late
    except StoreError:
        raise
    except Exception as exc:
        said = str(exc)
        if any(phrase in said for phrase in _NOT_FOLLOWED):
            logger.warning("Upstream store data outside the pinned places: %s", said.splitlines()[0])
            raise StoreDataNotPinned(NOT_PINNED) from exc
        logger.warning("Upstream store read failed: %s", said.splitlines()[0] if said else type(exc).__name__)
        raise StoreUnreachable("The upstream store could not be opened or read.") from exc
    finally:
        pool.shutdown(wait=False, cancel_futures=True)


# ---------------------------------------------------------------------------
# What the COG reader is handed
# ---------------------------------------------------------------------------


@contextlib.contextmanager
def open_field(target: StoreSlice) -> Iterator:
    """The field ``target`` names, as a rasterio dataset in memory: one band,
    EPSG:4326, NaN as nodata, the values exactly as decoded."""
    from rasterio.io import MemoryFile
    from rasterio.transform import from_origin

    found = read_field(target)
    height, width = found.values.shape
    dtype = found.values.dtype if found.values.dtype.kind == "f" else np.dtype("f8")
    with MemoryFile() as memory:
        with memory.open(
            driver="GTiff",
            width=width,
            height=height,
            count=1,
            dtype=dtype,
            crs="EPSG:4326",
            nodata=np.nan,
            transform=from_origin(found.west, found.north, found.x_resolution, found.y_resolution),
        ) as sink:
            sink.write(found.values.astype(dtype, copy=False), 1)
        with memory.open() as dataset:
            yield dataset
