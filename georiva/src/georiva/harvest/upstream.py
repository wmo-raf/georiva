"""
The Upstream catalog client: the one seam through which a Harvest sees an Upstream.

Everything a harvest learns from outside our network comes through a client:
which collections the Upstream has, which items with which assets fall in a
window, and what address an asset host resolves to. All remoteness lives behind
it, so it is the only thing faked in tests (ADR 0042 §13), and the harvest itself
never opens a socket.

`StacApiClient` is the real one: an anonymous STAC API (ADR 0042 §2), or a
catalog of plain files whose collections are Upstream stores (ADR 0044 §1).
"""

from __future__ import annotations

import logging
import re
import socket
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from functools import partial
from itertools import chain
from pathlib import Path
from typing import Protocol
from urllib.parse import quote, unquote, urljoin, urlsplit

import urllib3
from rasterio.errors import CRSError

from georiva.core.selection import Selection, field_key, index_of
from georiva.core.time_statistic import Declared, from_store_array
from georiva.core.values.longitudes import why_raster_misplaced
from georiva.core.values.store import (
    StoreUnreadable,
    one_per_file,
    refused_place,
    repository_storage,
    store_coordinate,
    unpacked,
    why_array_misplaced,
)
from georiva.geoprocessing.placement import geometry_within_poles, is_lon_lat, within_poles

logger = logging.getLogger(__name__)

#: A window: `(start, end)`, both inclusive, either `None` for unbounded.
Window = tuple[datetime | None, datetime | None]


class UpstreamUnreachable(Exception):
    """The Upstream could not be read: down, refusing us, or answering nonsense.

    A `source` failure (ADR 0031): the harvest that meets it stops and retries.
    `details` are its technical facts for whoever supports the operator — the
    address, what the library said, what was under way — by key (#825)."""

    def __init__(self, *args, details: Mapping[str, str] | None = None):
        super().__init__(*args)
        self.details = dict(details or {})


class UpstreamTimedOut(UpstreamUnreachable):
    """The Upstream did not answer in the time it was given. Unlike a refusal,
    the same read often succeeds a moment later: it is worth trying again."""


class UpstreamNotFound(UpstreamUnreachable):
    """The Upstream answered that there is nothing at the address."""


class UpstreamForbidden(UpstreamUnreachable):
    """The Upstream answered that the address may not be read. S3 answers so for a file that is
    not there, to a reader who may not list the bucket."""


@dataclass(frozen=True)
class CubeDimension:
    """One dimension of a collection's cube, as the collection describes it."""

    name: str
    #: The datacube extension's `type`: "temporal", "spatial", or whatever else the publisher wrote.
    kind: str = ""
    #: "x" or "y" for a horizontal dimension; empty for any other.
    axis: str = ""
    #: How many steps it has; `None` when the collection does not say.
    size: int | None = None
    #: The grid a horizontal dimension is measured on, as the collection spells it; empty when it does not say.
    reference_system: str = ""
    #: For an extra axis — neither time nor the grid — every value it has, in
    #: order, where the collection lists them or spells them out by an extent
    #: and an even, whole step; `None` when they cannot be listed (#830).
    values: tuple[str | int | float, ...] | None = None
    #: What its values are measured in, as the collection spells it; empty when it does not say.
    unit: str = ""


@dataclass(frozen=True)
class CubeArray:
    """One array of a collection's cube, by its path in the store."""

    path: str
    dimensions: tuple[str, ...] = ()
    #: How many steps of each dimension one chunk spans; `None` when the collection does not say.
    chunks: tuple[int, ...] | None = None
    #: Why its maps could not be placed, or places on them would be missed, as the store's own
    #: latitudes and longitudes show; empty when neither is so, or none was read.
    why_misplaced: str = ""
    #: The dimensions only one of the store and the collection gives it. A harvest takes them
    #: from the collection, so an array with any could never be read (#1077).
    disputed: tuple[str, ...] = ()
    #: The store does not name the array's dimensions: a harvest places its maps by those names (#1077).
    unnamed: bool = False
    #: How many steps of each dimension one file of a sharded array spans, as the
    #: store itself says: a collection has no word for it. Empty for any other.
    shards: tuple[int, ...] = ()
    title: str = ""
    unit: str = ""
    #: What the publisher says of it beyond its name; empty when it says nothing.
    description: str = ""


@dataclass(frozen=True)
class UpstreamCube:
    """A collection's own description of the cube its store holds (`cube:dimensions`, `cube:variables`)."""

    dimensions: dict[str, CubeDimension] = field(default_factory=dict)
    arrays: dict[str, CubeArray] = field(default_factory=dict)


@dataclass(frozen=True)
class UpstreamProvider:
    """One organisation a collection names as having a hand in it, and in what roles."""

    name: str
    roles: tuple[str, ...] = ()


@dataclass(frozen=True)
class UpstreamCollection:
    id: str
    title: str = ""
    description: str = ""
    bbox: list[float] | None = None
    #: Its first temporal interval, as `(start, end)`; either is `None` where open or not given.
    interval: tuple[datetime | None, datetime | None] | None = None
    license: str = ""
    providers: tuple[UpstreamProvider, ...] = ()
    keywords: tuple[str, ...] = ()
    #: Its `summaries` that are one sentence each, by key in the publisher's
    #: order: a fact the publisher states in words ("0.25 degrees (~20km)").
    #: Summaries of ranges or of several values are not kept.
    stated: dict[str, str] = field(default_factory=dict)
    #: Assets the collection itself carries, beside its items': a whole-collection store, typically.
    assets: dict[str, UpstreamAsset] = field(default_factory=dict)
    #: The cube an Upstream store's collection describes; `None` when it describes none.
    cube: UpstreamCube | None = None
    #: Other ids a feed may hold it by: in a catalog of plain files, the id it
    #: has now depends on which others are linked beside it (#1077).
    known_as: frozenset[str] = frozenset()


@dataclass(frozen=True)
class UpstreamRoot:
    """What an Upstream's root address says of it."""

    #: Whether it can be asked for a collection's items by time; a catalog of plain files cannot.
    is_api: bool
    #: The collections its root links to, by id (and title, where the link gives one).
    children: list[UpstreamCollection] = field(default_factory=list)
    #: Where each of those is described, by id.
    child_hrefs: dict[str, str] = field(default_factory=dict)
    #: The collection the address itself is, when it is one's own document and not a catalog's root.
    own: UpstreamCollection | None = None


@dataclass(frozen=True)
class AssetProbe:
    """What opening one asset's file showed. Nothing here is stored: a probe
    informs the Upstream survey and no one else."""

    readable: bool
    #: Why it could not be read; empty when it could.
    problem: str = ""
    #: Internally tiled, and with overviews: together, what makes range reads cheap.
    tiled: bool = False
    overviews: bool = False
    crs: str = ""
    #: The range most of its values lie in (`RANGE_PERCENTILES` of its coarsest
    #: overview), when one was asked for and could be read cheaply.
    value_min: float | None = None
    value_max: float | None = None
    #: Why places on its map would be missed, for an operator; empty when none would (#1077).
    why_misplaced: str = ""


class StoreFormat(StrEnum):
    """What kind of store an Upstream store is (ADR 0052). Only an Icechunk
    repository's data is read; a plain Zarr store is judged and refused."""

    ICECHUNK = "icechunk"
    ZARR = "zarr"


@dataclass(frozen=True)
class StoreChunking:
    """How one array of an Upstream store is divided up, as the store itself
    says (ADR 0052 §1): what the Store shape is read from."""

    #: The array's dimensions by name, in its own order; empty when the store names none.
    dimensions: tuple[str, ...] = ()
    #: How many steps it has along each dimension.
    shape: tuple[int, ...] = ()
    #: How many steps of each dimension one piece read spans: within a shard, its inner piece.
    chunks: tuple[int, ...] = ()
    #: How many steps of each dimension one of its files (a shard) spans; empty where it is not sharded.
    shards: tuple[int, ...] = ()


@dataclass(frozen=True)
class StoreArrayMetadata:
    """What an Upstream store's own metadata says of one array. No data is read."""

    #: The codecs it names, in the order it names them.
    codecs: tuple[str, ...] = ()
    #: How it is divided up; `None` when its metadata does not say in a form we read.
    chunking: StoreChunking | None = None
    #: Why its maps could not be placed, or places on them would be missed, for an operator;
    #: empty when neither is so, or its latitudes and longitudes could not be read (#1077).
    why_misplaced: str = ""


@dataclass(frozen=True)
class StoreProbe:
    """What opening an Upstream store showed of its arrays. Only their metadata
    is read, and the latitudes and longitudes they are on: none of their data, and
    so nothing of where a virtual store's chunks live."""

    readable: bool
    #: Why it could not be opened; empty when it could.
    problem: str = ""
    #: The codecs each array names, by the array's path in the store, in the order it names them.
    codecs: dict[str, tuple[str, ...]] = field(default_factory=dict)
    #: How each array is divided up, by its path, where its metadata says.
    chunking: dict[str, StoreChunking] = field(default_factory=dict)
    #: Why an array's maps could not be placed, or places on them would be missed, by its path, where that is so.
    why_misplaced: dict[str, str] = field(default_factory=dict)
    store_format: StoreFormat = StoreFormat.ICECHUNK
    #: What its library said, word for word, where it did not open: for the
    #: verdict's technical details, never its headline.
    detail: str = ""
    #: Whether it was given up on for not answering in time: worth asking again, not a refusal.
    timed_out: bool = False


@dataclass(frozen=True)
class StoreField:
    """One array of an Upstream store to read a sample of, and which of its axes is which."""

    path: str
    #: Each axis's part, in the array's own order: "run" and "step" for a
    #: forecast, "time" for an analysis, then "y" and "x", and each extra axis by its own name.
    axes: tuple[str, ...]
    #: The value of each extra axis it is read at (#830); empty for an array with none.
    selection: Selection = ()
    #: The dimension each of `axes` is, by name, where they are in the order a collection lists them
    #: rather than the array's own; empty where they are in the array's.
    dimensions: tuple[str, ...] = ()

    @property
    def key(self) -> str:
        """What it is known by in what is read of it: its path, with its Selection after it."""
        return field_key(self.path, self.selection)


#: How much of an array's comment is kept for a person to read.
COMMENT_LENGTH = 500


@dataclass(frozen=True)
class FieldSample:
    """What reading one field of an Upstream store showed. Nothing here is
    stored: a sample informs the Harvest Feed Wizard and no one else."""

    readable: bool
    #: Why it could not be read, in words an operator may be shown; empty when it could.
    problem: str = ""
    #: The address of the data this field needed and the reader was not allowed
    #: to follow, as the store spells it; empty when that is not what stopped it.
    elsewhere: str = ""
    #: The range most of the field's values lie in (`RANGE_PERCENTILES`).
    value_min: float | None = None
    value_max: float | None = None
    #: For a forecast: the steps, by index along its lead times, that its run
    #: read whole holds. One holding its first step alone is time-invariant —
    #: orography, a land–sea mask — and evidence of a Fixed field (#782).
    #: Empty for an analysis store, or where nothing was read.
    held_steps: tuple[int, ...] = ()
    #: What the field declares of its time statistic, where it declares one (ADR 0051).
    declared: Declared | None = None
    #: What its array's `comment` says of it, for a person to read; empty where it says nothing.
    comment: str = ""
    #: The CF standard name its array declares; empty where it declares none (ADR 0066 §19).
    standard_name: str = ""


@dataclass(frozen=True)
class HeldStep:
    """One step an Upstream store holds data for: a valid time, of a run where
    the store has runs, and the arrays held there. A store allocates its
    coordinates ahead of its data, so a step can be listed and not yet held;
    such a step is not one of these (ADR 0044 §6)."""

    #: The step's valid time: for a forecast, its run's time plus its lead time.
    time: datetime
    #: The run it is a step of; `None` for an analysis store, which has no runs.
    reference_time: datetime | None = None
    #: The arrays that hold data at this step, by their full path in the store.
    arrays: frozenset[str] = frozenset()
    #: How many steps the store expects of its run: the lead times of every array
    #: asked about, taken together, those past the store's own expected forecast
    #: length for it left out where it publishes one. `None` for an analysis
    #: store, which has no runs.
    run_steps: int | None = None
    #: The furthest of those lead times; `None` where there are none.
    run_reach: timedelta | None = None
    #: The lead times of its run each of `arrays` is published at: its own, for a
    #: group of the store may have lead times of its own (#1077). Which of them a Variable mapped from it is expected
    #: at is the Variable's to say — a statistic has no lead-0 step (ADR 0051).
    #: The steps themselves, not how many, so a step held past the expected
    #: length cannot stand in for a missing one (ADR 0044 §6). Empty for an
    #: analysis store.
    array_steps: Mapping[str, frozenset[timedelta]] = field(default_factory=dict)
    #: What each of `arrays` declares of its time statistic, where it declares
    #: one: its `step_type` (ADR 0051). Compared with its Variable's, never taken.
    declared: Mapping[str, Declared] = field(default_factory=dict)


@dataclass(frozen=True)
class UpstreamStatistics:
    """Display statistics an Upstream publishes for an asset's band. Any may be missing."""

    minimum: float | None = None
    maximum: float | None = None
    mean: float | None = None
    stddev: float | None = None


@dataclass(frozen=True)
class UpstreamAsset:
    href: str
    media_type: str = ""
    title: str = ""
    unit: str = ""
    file_size: int | None = None
    checksum: str = ""
    bands: int | None = None
    nodata: float | None = None
    #: From upstream metadata only (ADR 0042 §10); `None` when it publishes none.
    statistics: UpstreamStatistics | None = None
    #: For a virtual Upstream store: the places it declares its chunks live in, as it spells them.
    chunk_locations: tuple[str, ...] = ()
    #: Those of them it says are served at an address of its own, not their provider's public one.
    chunk_endpoints: tuple[str, ...] = ()
    #: For a Store asset: the array's full path in the store its href names.
    array: str = ""
    #: For a Store asset of an array with extra axes: the value of each it is read at (#830).
    selection: Selection = ()


@dataclass(frozen=True)
class UpstreamItem:
    id: str
    #: The item's valid time; `None` when the Upstream gives it none we can use.
    datetime: datetime | None
    bbox: list[float] | None = None
    geometry: dict | None = None
    updated: datetime | None = None
    assets: dict[str, UpstreamAsset] = field(default_factory=dict)
    #: The run it is a step of. Only a forecast store's steps have one.
    reference_time: datetime | None = None
    #: Of its files, as `Item.crs` records one; empty when the Upstream does not say.
    crs: str = ""


def in_window(when: datetime, window: Window) -> bool:
    start, end = window
    return (start is None or when >= start) and (end is None or when <= end)


class UpstreamCatalogClient(Protocol):
    """What a harvest asks of an Upstream. Each method raises `UpstreamUnreachable`
    when the Upstream cannot answer."""

    def list_collections(self) -> Iterable[UpstreamCollection]:
        """Every collection the Upstream has, whether its root is an API or a catalog of plain files."""

    def list_items(self, collection_id: str, window: Window) -> Iterable[UpstreamItem]:
        """The collection's items, with their assets, whose time is in `window`."""

    def list_held_steps(
        self,
        href: str,
        fields: list[StoreField],
        window: Window,
        *,
        skip_runs: frozenset = frozenset(),
        allow_http: bool = False,
        web_places: tuple[str, ...] = (),
    ) -> Iterable[HeldStep]:
        """The steps the Upstream store at `href` holds for any of `fields`,
        each with the fields held there. `window` is on run time for a field
        that has runs — a run inside it gives every step it holds, however far
        ahead — and on valid time for one that has none. The runs in
        `skip_runs` are not asked about: a closed run is not asked again (ADR
        0044 §6). Nothing is decoded and no data is followed anywhere. A plain
        `http` store is opened only where `allow_http` says the feed allows it.
        One file of each of `web_places` a Held step in `window` reads from —
        settled runs too — is asked for by a reader that follows no redirect,
        and a refusal raises `UpstreamUnreachable` naming the place (#828)."""

    def resolve_host(self, host: str) -> list[str]:
        """The IP addresses `host` resolves to; empty when it does not resolve."""

    def fetch_asset(self, href: str, dest: Path, *, addresses: Callable[[str], list[str] | None]) -> int:
        """Copy the file at `href` to `dest`, for a materialization (ADR 0042 §8),
        and say how many bytes it was. `addresses` gives the addresses a URL may
        be reached at — those the Asset host allowlist judged — or `None` when
        it may not be: `href` and every redirect are connected to at one of
        those and nowhere else (#723). Raises `UpstreamUnreachable` when the
        file cannot be had, leaving nothing at `dest`."""

    # What only the Upstream survey asks, before a feed exists.

    def describe_root(self) -> UpstreamRoot:
        """What the Upstream's root address says of it."""

    def describe_collection(self, collection_id: str, store_href: str = "") -> UpstreamCollection | None:
        """The Upstream's own description of one collection; `None` when it says
        it has none. One that did not answer is raised, never `None`: the
        survey judges on this, and a verdict can stop a feed (#1077). For a
        feed, `store_href` is its store: see `collection_named`."""

    def bucket_region(self, bucket: str) -> str | None:
        """The region a public `s3://` bucket lives in; `None` when that cannot be found. Never raises."""

    def probe_asset(self, href: str, *, estimate_range: bool) -> AssetProbe:
        """Open the file at `href` by range and say what it is. Never raises."""

    def describe_store(self, href: str) -> StoreProbe:
        """Open the Upstream store at `href` and say what its own metadata says of
        each array: its codecs and how it is divided up (ADR 0052 §1). Never raises."""

    def sample_store(
        self, href: str, fields: list[StoreField], chunk_locations: dict[str, str]
    ) -> dict[str, FieldSample]:
        """Read one field of the newest closed run of each of `fields` from the
        store at `href`, following its data into `chunk_locations` — each
        confirmed place with its region — and nowhere else (ADR 0044 §11, §12).
        A field kept in a web place is read only once a file of it was asked
        for by a reader that follows no redirect (#828). One sample per field,
        by path. Never raises."""


# ── STAC JSON → what a harvest reads ────────────────────────────────────────


def _parse_time(value) -> datetime | None:
    if not value or not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _number(value) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return float(value) if value == value and abs(value) != float("inf") else None


def stated_bbox(bbox) -> list[float] | None:
    """`[west, south, east, north]` from a STAC bbox, dropping elevation from a 3D one, and cut at the
    poles (#1084). One that is not in degrees places nothing, and counts as none."""
    if not isinstance(bbox, list | tuple) or len(bbox) not in (4, 6):
        return None
    if len(bbox) == 6:
        bbox = [bbox[0], bbox[1], bbox[3], bbox[4]]
    numbers = [_number(v) for v in bbox]
    if None in numbers:
        return None
    try:
        return within_poles(numbers)
    except ValueError:
        return None


def stated_geometry(geometry) -> dict | None:
    """A STAC item's geometry, cut at the poles as its bbox is, or none by the same rule."""
    if not isinstance(geometry, dict):
        return None
    try:
        return geometry_within_poles(geometry)
    except ValueError:
        return None


def parse_collection(payload: dict, *, base_url: str = "") -> UpstreamCollection:
    extent = payload.get("extent") if isinstance(payload.get("extent"), dict) else {}
    bboxes = (extent.get("spatial") or {}).get("bbox") or []
    keywords = payload.get("keywords")
    return UpstreamCollection(
        id=str(payload.get("id", "")),
        title=str(payload.get("title") or ""),
        description=str(payload.get("description") or ""),
        bbox=stated_bbox(bboxes[0]) if bboxes else None,
        interval=_interval(extent.get("temporal")),
        license=str(payload.get("license") or "").strip(),
        providers=_providers(payload.get("providers")),
        keywords=tuple(str(k).strip() for k in keywords if isinstance(k, str) and k.strip())
        if isinstance(keywords, list)
        else (),
        stated=_stated(payload.get("summaries")),
        assets=_parse_assets(payload.get("assets"), base_url=base_url),
        cube=parse_cube(payload),
    )


def _interval(temporal) -> tuple[datetime | None, datetime | None] | None:
    """A collection's first temporal interval; `None` when it gives none."""
    intervals = temporal.get("interval") if isinstance(temporal, dict) else None
    first = intervals[0] if isinstance(intervals, list) and intervals else None
    if not isinstance(first, list) or len(first) != 2:
        return None
    return _instant(first[0]), _instant(first[1])


def _instant(value) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        when = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return when if when.tzinfo else when.replace(tzinfo=UTC)


def _providers(providers) -> tuple[UpstreamProvider, ...]:
    if not isinstance(providers, list):
        return ()
    return tuple(
        UpstreamProvider(
            name=str(provider["name"]).strip(),
            roles=tuple(str(r).lower() for r in provider.get("roles") or [] if isinstance(r, str)),
        )
        for provider in providers
        if isinstance(provider, dict) and isinstance(provider.get("name"), str) and provider["name"].strip()
    )


def _stated(summaries) -> dict[str, str]:
    """The summaries that are one string each: alone, or the only one of a list."""
    if not isinstance(summaries, dict):
        return {}
    stated = {}
    for key, value in summaries.items():
        if isinstance(value, list) and len(value) == 1:
            value = value[0]
        if isinstance(value, str) and value.strip():
            stated[str(key)] = value.strip()
    return stated


def _whole(value) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def parse_cube(payload: dict) -> UpstreamCube | None:
    """The cube a collection describes with the datacube extension; `None` when
    it describes neither dimensions nor variables. What is described badly is
    kept as far as it goes: saying what is missing is the survey's to do."""
    dimensions, variables = payload.get("cube:dimensions"), payload.get("cube:variables")
    if not isinstance(dimensions, dict) and not isinstance(variables, dict):
        return None
    found = {}
    for name, dimension in (dimensions if isinstance(dimensions, dict) else {}).items():
        if not isinstance(dimension, dict):
            continue
        size = _whole(dimension.get("size"))
        values = dimension.get("values")
        if size is None and isinstance(values, list):
            size = len(values)
        kind = str(dimension.get("type") or "").lower()
        axis = str(dimension.get("axis") or "").lower()
        # Neither time nor the grid: a vertical axis is "spatial" too, but along "z" (#830).
        extra = kind != "temporal" and axis not in ("x", "y") and str(name).lower() not in _GRID_NAMES
        found[str(name)] = CubeDimension(
            name=str(name),
            kind=kind,
            axis=axis,
            size=size,
            reference_system=_reference_system(dimension.get("reference_system")),
            values=_axis_values(dimension, size) if extra else None,
            unit=str(dimension.get("unit") or ""),
        )
    arrays = {}
    for path, variable in (variables if isinstance(variables, dict) else {}).items():
        if not isinstance(variable, dict):
            continue
        named, chunks = variable.get("dimensions"), variable.get("chunks")
        whole = [_whole(n) for n in chunks] if isinstance(chunks, list) else [None]
        arrays[str(path)] = CubeArray(
            path=str(path),
            dimensions=tuple(str(n) for n in named) if isinstance(named, list) else (),
            chunks=None if None in whole else tuple(whole),
            title=str(variable.get("long_name") or variable.get("description") or ""),
            unit=str(variable.get("unit") or ""),
            description=str(variable.get("comment") or ""),
        )
    return UpstreamCube(dimensions=found, arrays=arrays)


#: Names a horizontal dimension goes by where the collection gives it no axis.
_GRID_NAMES = frozenset({"x", "y", "lat", "lon", "latitude", "longitude"})

#: The most values an extra axis is listed with: more is not an axis an operator picks one value of.
MAX_AXIS_VALUES = 1000


def _axis_values(dimension: dict, size: int | None) -> tuple[str | int | float, ...] | None:
    """Every value of an extra axis, where the collection lists them (`values`)
    or spells them out — an extent of whole numbers and a step, given or even
    over its `size`; `None` when it does neither (#830)."""
    listed = dimension.get("values")
    if isinstance(listed, list):
        plain = all(isinstance(v, str | int | float) and not isinstance(v, bool) for v in listed)
        return tuple(listed) if plain and 0 < len(listed) <= MAX_AXIS_VALUES else None
    extent = dimension.get("extent")
    if not isinstance(extent, list) or len(extent) != 2:
        return None
    low, high = (_whole(end) for end in extent)
    if low is None or high is None or high < low:
        return None
    step = _whole(dimension.get("step"))
    if step is None and size:
        step = (high - low) // (size - 1) if size > 1 and (high - low) % (size - 1) == 0 else None
        if size == 1 and low == high:
            return (low,)
    if not step or (high - low) % step or (high - low) // step >= MAX_AXIS_VALUES:
        return None
    return tuple(range(low, high + 1, step))


def _reference_system(value) -> str:
    """A dimension's reference system as one short string: an EPSG code or a
    name as given. A whole definition (PROJJSON, WKT) is not kept: that it is
    there at all says the grid is not plain latitude and longitude. The text of one is kept only where it is, since
    one of a rotated pole names WGS84 too, as what it is turned from (#1080)."""
    if isinstance(value, bool) or value is None:
        return ""
    if isinstance(value, int):
        return f"EPSG:{value}"
    if not isinstance(value, str):
        return "defined"
    if any(mark in value for mark in "[{+"):
        try:
            if not is_lon_lat(value.strip()):
                return "defined"
        except CRSError:
            pass
    return value.strip()[:100]


def collection_named(
    collections: Iterable[UpstreamCollection], collection_id: str, store_href: str = ""
) -> UpstreamCollection | None:
    """The one of `collections` a feed holds as `collection_id`; `None` when there is none.

    Folders of one name in a catalog of plain files share the id a feed may have
    been given when only one of them was offered. The one meant is then the one
    whose store is the feed's, `store_href`. Where none is, `UpstreamUnreachable`
    is raised: the first would be a guess, and perhaps another model's data (#1077).
    """
    found = []
    for collection in collections:
        if collection.id == collection_id and not collection.known_as:
            return collection
        if collection_id == collection.id or collection_id in collection.known_as:
            found.append(collection)
    if len(found) < 2:
        return found[0] if found else None
    for collection in found:
        if store_href and any(_is_kept_at(asset.href, store_href) for asset in collection.assets.values()):
            return collection
    ids = ", ".join(sorted(collection.id for collection in found))
    raise UpstreamUnreachable(
        f"upstream catalog has several collections called {collection_id!r} ({ids}), "
        "and which of them this feed harvests could not be told"
    )


def _is_kept_at(href: str, store_href: str) -> bool:
    """Whether `href` is the store at `store_href`, the `https` address a feed
    keeps: an `s3://` href is, when that address is its bucket's own."""
    from .asset_hosts import PinnedBuckets, s3_bucket_of

    bucket = s3_bucket_of(href)
    if bucket is None:
        return href == store_href
    host = urlsplit(store_href).hostname or ""
    return host.startswith(f"{bucket.lower()}.s3.") and PinnedBuckets({bucket: host}).locate(href) == store_href


def _parse_assets(assets, *, base_url: str = "") -> dict[str, UpstreamAsset]:
    if not isinstance(assets, dict):
        return {}
    return {str(key): parse_asset(asset, base_url=base_url) for key, asset in assets.items() if isinstance(asset, dict)}


def _joined(base_url: str, href: str) -> str:
    """The address `href` names on the page at `base_url`; empty where that is no address at all,
    so one bad href is refused by itself and what it stands beside is still read (#1077)."""
    try:
        joined = urljoin(base_url, href)
        urlsplit(joined)
    except ValueError:
        return ""
    return joined


def parse_root(payload: dict, *, base_url: str = "") -> UpstreamRoot:
    """A catalog's landing page. One that declares what it conforms to, or links
    to its collections or its search, can be asked for items by time; a catalog
    of plain files only links to more files."""
    links = [link for link in payload.get("links") or [] if isinstance(link, dict) and link.get("href")]
    is_api = bool(payload.get("conformsTo")) or any(link.get("rel") in ("data", "search") for link in links)
    titles, short_ids = {}, {}
    for link in links:
        if link.get("rel") != "child":
            continue
        href = _joined(base_url, str(link["href"]))
        child_id = _child_id(urlsplit(href).path, is_api=is_api)
        # An API's own id names one collection, however often it is linked.
        if child_id and href not in titles and not (is_api and child_id in short_ids.values()):
            titles[href] = str(link.get("title") or "")
            short_ids[href] = child_id
    names = {} if is_api else _names_told_apart(short_ids, base_url)
    children, child_hrefs = [], {}
    for href, title in titles.items():
        child_id, known_as = names.get(href, (short_ids[href], frozenset()))
        children.append(UpstreamCollection(id=child_id, title=title, known_as=known_as))
        child_hrefs[child_id] = href
    return UpstreamRoot(
        is_api=is_api,
        children=children,
        child_hrefs=child_hrefs,
        own=parse_collection(payload, base_url=base_url) if payload.get("type") == "Collection" else None,
    )


def _names_told_apart(short_ids: dict[str, str], base_url: str) -> dict[str, tuple[str, frozenset[str]]]:
    """The id of each collection a catalog of plain files links to, by href, and
    the other ids it may be held by. `short_ids` are their folders' names, and
    one no other shares is the id. Those that share one are told apart by their
    folder's path from the catalog, then their file's, then the whole address:
    by what each is, never by the order they are linked in (#1077)."""
    root = urlsplit(base_url).path.rpartition("/")[0] + "/"
    forms = {}
    for href, short in short_ids.items():
        path = urlsplit(href).path
        file = unquote(path.removeprefix(root))
        folder, _, last = file.rstrip("/").rpartition("/")
        if last.lower() not in ("collection.json", "catalog.json"):
            folder = file.rstrip("/").removesuffix(".json")
        forms[href] = [form for form in (short, folder, file, href) if form]
    shared = Counter(short_ids.values())
    held = Counter(form for listed in forms.values() for form in set(listed))
    ids = {
        href: listed[0] if shared[listed[0]] == 1 else next((form for form in listed if held[form] == 1), href)
        for href, listed in forms.items()
    }
    taken = set(ids.values())
    return {href: (ids[href], frozenset(set(listed) - taken)) for href, listed in forms.items()}


def _child_id(path: str, *, is_api: bool) -> str | None:
    """The id of the collection a root's child link leads to, read from its
    address. An API keeps its collections under `/collections/`, and any other
    child there is a sub-catalog; a catalog of plain files names a collection
    by its folder (`…/chirps/collection.json`) or its file (`…/chirps.json`)."""
    parent, _, last = path.rstrip("/").rpartition("/")
    if parent.endswith("/collections"):
        return unquote(last) or None
    if is_api:
        return None
    if last.lower() in ("collection.json", "catalog.json"):
        last = parent.rpartition("/")[2]
    return unquote(last.removesuffix(".json")) or None


def parse_asset(payload: dict, *, base_url: str = "") -> UpstreamAsset:
    """One STAC asset. Band metadata is read from `raster:bands` (the raster
    extension) or `bands` (STAC 1.1's common metadata, its equivalent); the
    first band speaks for the asset, as one COG carries one Variable."""
    bands = payload.get("raster:bands") or payload.get("bands") or []
    band = bands[0] if bands and isinstance(bands[0], dict) else {}
    stats = band.get("statistics")
    size = payload.get("file:size")
    href = str(payload.get("href") or "")
    containers = payload.get("icechunk:virtual_chunk_containers")
    declared = [
        container
        for container in (containers if isinstance(containers, list) else [])
        if isinstance(container, dict) and container.get("url_prefix")
    ]
    return UpstreamAsset(
        # An asset with no href stays without one: joined to the page it would name the page.
        href=_joined(base_url, href) if href else "",
        media_type=str(payload.get("type") or ""),
        title=str(payload.get("title") or ""),
        unit=str(band.get("unit") or ""),
        file_size=size if isinstance(size, int) and not isinstance(size, bool) else None,
        checksum=str(payload.get("file:checksum") or ""),
        bands=len(bands) or None,
        nodata=_number(band.get("nodata")),
        statistics=(
            UpstreamStatistics(
                minimum=_number(stats.get("minimum")),
                maximum=_number(stats.get("maximum")),
                mean=_number(stats.get("mean")),
                stddev=_number(stats.get("stddev")),
            )
            if isinstance(stats, dict)
            else None
        ),
        chunk_locations=tuple(str(container["url_prefix"]) for container in declared),
        chunk_endpoints=tuple(str(container["url_prefix"]) for container in declared if _names_endpoint(container)),
    )


def _names_endpoint(declared) -> bool:
    """Whether a declared chunk container says where it is served, at any depth:
    its provider's public endpoint is the only one a reader here will use."""
    if isinstance(declared, dict):
        return any(
            (str(key).lower() in ("endpoint", "endpoint_url") and bool(value)) or _names_endpoint(value)
            for key, value in declared.items()
        )
    return isinstance(declared, list) and any(_names_endpoint(value) for value in declared)


def parse_item(payload: dict, *, base_url: str = "") -> UpstreamItem:
    """One STAC item. Its time is `datetime`, or `start_datetime` for an item
    that covers a period and so carries a null `datetime`."""
    properties = payload.get("properties") or {}
    assets = payload.get("assets") or {}
    return UpstreamItem(
        id=str(payload.get("id", "")),
        datetime=_parse_time(properties.get("datetime")) or _parse_time(properties.get("start_datetime")),
        bbox=stated_bbox(payload.get("bbox")),
        geometry=stated_geometry(payload.get("geometry")),
        updated=_parse_time(properties.get("updated")),
        assets=_parse_assets(assets, base_url=base_url),
        crs=_stated_crs(properties) or _agreed_crs(assets),
    )


def _agreed_crs(assets) -> str:
    """The one CRS an item's assets state, where the item leaves it to them; none when they differ."""
    if not isinstance(assets, dict):
        return ""
    stated = {_stated_crs(asset) for asset in assets.values() if isinstance(asset, dict)}
    stated.discard("")
    return stated.pop() if len(stated) == 1 else ""


def _stated_crs(fields: dict) -> str:
    """The CRS the projection extension states in ``fields``: `proj:code`, `proj:epsg` before its version 2,
    or the definition of one without a code. Empty when there is none, or none that can be read."""
    from rasterio.errors import CRSError

    from georiva.geoprocessing.placement import crs_name

    code, number, wkt = fields.get("proj:code"), fields.get("proj:epsg"), fields.get("proj:wkt2")
    if code is None and isinstance(number, int) and not isinstance(number, bool):
        code = f"EPSG:{number}"
    # Only a code or a definition: GDAL would take other text for the name of a file or an address to open.
    for said, form in ((code, r"[A-Za-z]+:\w+"), (wkt, r"\s*[A-Za-z_]+\s*\[.*")):
        if isinstance(said, str) and re.fullmatch(form, said, re.DOTALL):
            try:
                return crs_name(said)
            except CRSError:
                continue
    return ""


# ── Opening one file ────────────────────────────────────────────────────────

#: Seconds one request of a probe may take. A probe runs inside a web request.
PROBE_TIMEOUT = 10

#: The most pixels a probe reads to estimate a value range.
PROBE_MAX_POINTS = 1_000_000

#: The share of a file's values an estimated range spans: its 2nd to its 98th percentile.
RANGE_PERCENTILES = (2, 98)


def display_range(values) -> tuple[float | None, float | None]:
    """The range most of `values` lie in, or `(None, None)` when none of them is a number.

    A display range, not the extremes: one storm's maximum would wash out every map."""
    import numpy as np

    values = np.ma.masked_invalid(values).compressed()
    if not values.size:
        return None, None
    low, high = (float(v) for v in np.percentile(values, RANGE_PERCENTILES))
    if low == high:
        low, high = float(values.min()), float(values.max())
    return low, high


def probe_raster(path: str, *, estimate_range: bool, timeout: float = PROBE_TIMEOUT) -> AssetProbe:
    """Open the raster at `path` — a URL, read by range — and say what it is.

    Opening reads the file's header and nothing else. A value range is read
    only when asked for, from the coarsest overview, and only when that is
    small enough to be cheap: a file with no overviews is not read whole to
    learn its range. Whatever goes wrong is the probe's answer, not an error.
    """
    import rasterio
    from rasterio.errors import RasterioError

    options = {
        "GDAL_HTTP_TIMEOUT": timeout,
        "GDAL_HTTP_CONNECTTIMEOUT": min(timeout, 5),
        "GDAL_HTTP_MAX_RETRY": 0,
        "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR",
    }
    try:
        with rasterio.Env(**options), rasterio.open(path) as src:
            factors = src.overviews(1) if src.count else []
            low = high = None
            if estimate_range and src.count:
                factor = max(factors, default=1)
                shape = (max(1, src.height // factor), max(1, src.width // factor))
                if shape[0] * shape[1] <= PROBE_MAX_POINTS:
                    stored = src.read(1, out_shape=shape, masked=True)
                    # What the cells stand for, as every value read answers: without
                    # those holding nothing, by the band's scale and offset (#1077).
                    low, high = display_range(stored.astype("float64") * src.scales[0] + src.offsets[0])
            return AssetProbe(
                readable=True,
                tiled=bool(src.profile.get("tiled")),
                overviews=bool(factors),
                crs=src.crs.to_string() if src.crs else "",
                value_min=low,
                value_max=high,
                why_misplaced=why_raster_misplaced(src),
            )
    except (RasterioError, OSError, ValueError) as exc:
        return AssetProbe(readable=False, problem=str(exc)[:300] or type(exc).__name__)


# ── Opening one store ───────────────────────────────────────────────────────

#: Seconds opening a store and reading its arrays' metadata may take in all. A
#: cold open was measured at several seconds, and one probe in three lost its connection.
#: Most of it is the first read of its table of contents, the snapshot: GEFS
#: 16-day's is 24 MB, and arrived in 17 s once and 153 s another time, from
#: the same developer machine (#825). Within the wizard's own wait for a survey
#: (`background_survey.GIVE_UP_SECONDS`).
STORE_TIMEOUT = 170

#: How much of what a store's library said is kept for the verdict's technical details.
DETAIL_CHARACTERS = 2000

#: Seconds one request to a store may take: a large store's listing is one request.
STORE_REQUEST_TIMEOUT = 60

#: The most arrays of a store that are asked about at once.
STORE_CONCURRENCY = 32


def codec_names(codecs) -> tuple[str, ...]:
    """Every codec an array's metadata names, in order and once each, those a
    codec wraps included: a sharded array's inner codecs decode its data too."""
    names: list[str] = []

    def walk(listed):
        for codec in listed if isinstance(listed, list) else []:
            if isinstance(codec, str):
                codec = {"name": codec}
            if not isinstance(codec, dict):
                continue
            name = str(codec.get("name") or "")
            if name and name not in names:
                names.append(name)
            configuration = codec.get("configuration")
            if isinstance(configuration, dict):
                walk(configuration.get("codecs"))
                walk(configuration.get("index_codecs"))

    walk(codecs)
    return tuple(names)


def can_decode(codec: str) -> bool:
    """Whether a codec of that name is registered here. Nothing about any one
    publisher: a codec nobody installed is refused by name, without new code."""
    from zarr.registry import get_codec_class

    try:
        get_codec_class(codec)
    except Exception:  # zarr raises KeyError today and names its own error for it elsewhere
        return False
    return True


def _chunking(node: dict) -> StoreChunking | None:
    """How a Zarr array is divided up, from its own metadata document; `None`
    when it does not say in a form we read. A sharded array is read a piece of
    its shard at a time, so its inner piece is the one that counts for its
    shape; its shard is said beside it, since a step is looked for by its file."""
    grid = node.get("chunk_grid")
    configuration = grid.get("configuration") if isinstance(grid, dict) else None
    chunks = configuration.get("chunk_shape") if isinstance(configuration, dict) else None
    shards = None
    for codec in node.get("codecs") or []:
        if isinstance(codec, dict) and codec.get("name") == "sharding_indexed":
            inner = (codec.get("configuration") or {}).get("chunk_shape")
            if isinstance(inner, list):
                chunks, shards = inner, chunks
    shape, named = node.get("shape"), node.get("dimension_names")
    if not isinstance(chunks, list) or not isinstance(shape, list) or len(chunks) != len(shape):
        return None
    if not all(_whole(n) is not None for n in (*chunks, *shape)):
        return None
    if shards is not None and (len(shards) != len(shape) or not all(_whole(n) is not None for n in shards)):
        return None
    names = tuple(str(n) for n in named) if isinstance(named, list) and None not in named else ()
    return StoreChunking(
        names if len(names) == len(shape) else (), tuple(shape), tuple(chunks), tuple(shards) if shards else ()
    )


def _array_said(node: dict) -> StoreArrayMetadata:
    """What one array's version 3 metadata document says of it."""
    return StoreArrayMetadata(codec_names(node.get("codecs")), _chunking(node))


async def _array_metadata(store) -> dict[str, StoreArrayMetadata]:
    """What every array under a store's root says of itself, by path.

    Read from each node's own metadata document, never by opening the array:
    opening one whose codec is not installed raises, and what it names is the
    thing to be learnt. Groups are walked by listing; no chunk is touched.
    """
    import asyncio
    import json

    from zarr.core.buffer import default_buffer_prototype

    prototype = default_buffer_prototype()
    gate = asyncio.Semaphore(STORE_CONCURRENCY)
    found: dict[str, StoreArrayMetadata] = {}

    async def visit(path: str):
        async with gate:
            document = await store.get(f"{path}/zarr.json" if path else "zarr.json", prototype)
            if document is None:
                return
            node = json.loads(document.to_bytes())
            if not isinstance(node, dict):
                return
            if node.get("node_type") == "array":
                found[path] = _array_said(node)
                return
            children = [name async for name in store.list_dir(f"{path}/" if path else "")]
        await asyncio.gather(
            *(visit(f"{path}/{name}" if path else name) for name in children if name and name != "zarr.json")
        )

    await visit("")
    return found


def read_store_arrays(
    storage, *, branch: str = "main", opened: Callable[[], None] = lambda: None
) -> dict[str, StoreArrayMetadata]:
    """Open the repository in `storage` read-only and say what each array's
    own metadata says of it — its codecs and how it is divided up — and whether
    the latitudes and longitudes it is on can be read whole. `opened` is
    told once the repository is open, before its table of contents — the
    snapshot, tens of megabytes for a large store — is read.

    No virtual chunk access is authorised: metadata needs none, and where a
    store's chunks may be read from is an operator's to confirm (ADR 0044 §11).
    """
    import asyncio

    import icechunk

    repository = icechunk.Repository.open(storage)
    opened()
    store = repository.readonly_session(branch).store
    arrays, known = asyncio.run(_array_metadata(store)), {}
    return {
        path: replace(
            array,
            why_misplaced=why_array_misplaced(store, path, array.chunking.dimensions if array.chunking else (), known),
        )
        for path, array in arrays.items()
    }


def read_plain_zarr(href: str, *, address: str, timeout: float) -> dict[str, StoreArrayMetadata] | None:
    """What each array of the plain Zarr store at `href` says of itself, read
    from `address` alone — one the caller judged — from its consolidated
    metadata: a version 3 store's `zarr.json`, else a version 2 store's
    `.zmetadata`. `None` when there is neither: a store that does not
    consolidate its metadata cannot be listed over the web. No data is read,
    and no redirect is followed. Never raises."""
    base = href.rstrip("/")
    root = _json_at(f"{base}/zarr.json", address, timeout)
    consolidated = root.get("consolidated_metadata") if isinstance(root, dict) else None
    nodes = consolidated.get("metadata") if isinstance(consolidated, dict) else None
    if isinstance(nodes, dict):
        return {
            str(path): _array_said(node)
            for path, node in nodes.items()
            if isinstance(node, dict) and node.get("node_type") == "array"
        }
    listed = _json_at(f"{base}/.zmetadata", address, timeout)
    documents = listed.get("metadata") if isinstance(listed, dict) else None
    if not isinstance(documents, dict):
        return None
    found = {}
    for key, node in documents.items():
        if not key.endswith(".zarray") or not isinstance(node, dict):
            continue
        path = key.removesuffix(".zarray").rstrip("/")
        attributes = documents.get(f"{path}/.zattrs" if path else ".zattrs")
        named = attributes.get("_ARRAY_DIMENSIONS") if isinstance(attributes, dict) else None
        codecs = [node.get("compressor"), *(node.get("filters") or [])]
        found[path] = StoreArrayMetadata(
            tuple(str(codec["id"]) for codec in codecs if isinstance(codec, dict) and codec.get("id")),
            # Said as version 3 says it, so one reading serves both.
            _chunking(
                {
                    "shape": node.get("shape"),
                    "chunk_grid": {"configuration": {"chunk_shape": node.get("chunks")}},
                    "dimension_names": named,
                }
            ),
        )
    return found


#: The most a plain Zarr store's consolidated metadata may weigh: ERA5's 277 arrays take under 1 MB.
PLAIN_ZARR_METADATA_BYTES = 32 * 1024 * 1024


def _json_at(url: str, address: str, timeout: float):
    """The JSON document at `url`, fetched from `address` alone, or `None` for
    anything else: an answer other than 200, a redirect, a body that is not
    JSON or is too large, or no answer at all."""
    import json

    try:
        response = pinned_open(url, address, timeout=timeout)
        try:
            if response.status != 200:
                return None
            body = response.read(PLAIN_ZARR_METADATA_BYTES + 1)
        finally:
            response.release_conn()
        if len(body) > PLAIN_ZARR_METADATA_BYTES:
            return None
        # Some publishers' documents open with a byte-order mark.
        return json.loads(body.decode("utf-8-sig"))
    except (urllib3.exceptions.HTTPError, OSError, ValueError):
        return None


def _public_addresses(host: str) -> list[str]:
    """The addresses `host` resolves to, if every one is public; else none:
    a host that resolves anywhere private is not connected to at all (ADR 0042 §9)."""
    from .asset_hosts import is_public_address

    try:
        found = sorted({info[4][0] for info in socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)})
    except OSError:
        return []
    return found if found and all(is_public_address(address) for address in found) else []


def _plain_zarr_at(href: str, *, timeout: float) -> dict[str, StoreArrayMetadata] | None:
    """`read_plain_zarr` for an `https` store, from the first of its host's
    public addresses that answers; `None` for any other address."""
    parts = urlsplit(href)
    if parts.scheme != "https" or not parts.hostname:
        return None
    for address in _public_addresses(parts.hostname):
        if (found := read_plain_zarr(href, address=address, timeout=timeout)) is not None:
            return found
    return None


def probe_store(href: str, *, timeout: float = STORE_TIMEOUT) -> StoreProbe:
    """Open the store at `href` over `https` and say what its own metadata
    says of each array: the codecs it names and how it is divided up (ADR 0052
    §1). An Icechunk repository is tried first; failing that, a plain Zarr
    store's consolidated metadata, which says how its arrays are divided up though we read none of
    its data. Whatever goes wrong is the probe's answer, not an error, and it
    is said in words an operator may be shown; the library's own are logged."""
    from concurrent.futures import ThreadPoolExecutor
    from concurrent.futures import TimeoutError as TimedOut

    #: What the probe is waiting on, for a timeout to say.
    doing = ["being opened"]

    def read():
        each = max(1, int(min(timeout, STORE_REQUEST_TIMEOUT)))
        # Refused before anything is opened, as a plain `http` address is: no other reader may try it either.
        storage = repository_storage(href, timeout=f"{each}s")
        try:
            return StoreFormat.ICECHUNK, read_store_arrays(
                storage, opened=lambda: doing.__setitem__(0, "sending its table of contents")
            )
        except Exception as exc:
            plain = _plain_zarr_at(href, timeout=each)
            if plain is None:
                raise
            logger.info("Upstream store at %s is no Icechunk repository (%s); read as plain Zarr", href, exc)
            return StoreFormat.ZARR, plain

    # Its own thread, so a store that stops answering costs the wait and no more.
    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="store-probe")
    try:
        kind, arrays = pool.submit(read).result(timeout=timeout)
        return StoreProbe(
            readable=True,
            codecs={path: array.codecs for path, array in arrays.items()},
            chunking={path: array.chunking for path, array in arrays.items() if array.chunking is not None},
            why_misplaced={path: array.why_misplaced for path, array in arrays.items() if array.why_misplaced},
            store_format=kind,
        )
    except TimedOut:
        problem = f"it was still {doing[0]} after {int(timeout)} seconds"
        if doing[0] != "being opened":
            problem += ". A large store's table of contents can take minutes to arrive over a slow connection"
        detail = f"Gave up after {int(timeout)} s at {href}, while it was {doing[0]}."
        return StoreProbe(readable=False, problem=problem, timed_out=True, detail=detail)
    except Exception as exc:  # whatever the store or its library raises is an answer, never a crash
        logger.warning("Upstream store at %s did not open: %s", href, exc)
        said = f"{type(exc).__name__}: {exc}"[:DETAIL_CHARACTERS]
        return StoreProbe(readable=False, problem="it did not open for a reader with no account", detail=said)
    finally:
        pool.shutdown(wait=False, cancel_futures=True)


# ── Reading one field of a store ────────────────────────────────────────────

#: Seconds reading a sample of every chosen field may take in all. Opening was
#: measured at up to ~17 s cold, and one field at 0.4–3.4 s.
SAMPLE_TIMEOUT = 60

#: How many of a store's newest runs are asked whether they are closed.
RUNS_IN_REACH = 8

#: How many of an analysis store's newest time steps are asked whether they hold data.
TIMES_IN_REACH = 64

#: An address in what the store's library says of a read it would not make.


def open_repository(storage, chunk_locations: Mapping[str, str]):
    """Open the repository in `storage` to read its data, following it only
    into `chunk_locations`: each confirmed place, as the store declares it,
    with its region (ADR 0044 §11).

    The container configuration inside the repository is discarded and one is
    built from those places alone — anonymous, the provider's public endpoint
    or the web host itself, those prefixes only — so a chunk pointing anywhere
    else fails to read, whatever the repository says of where its chunks live.
    Everything else the repository says of itself is kept: it names no
    address, and a large store's own caching is what makes it quick to open
    (GFS's first array took 24 s with it and 112 s without).
    """
    import icechunk

    # As it stands first, with nowhere authorised: that reads its settings and none of its data.
    return follow_into(icechunk.Repository.open(storage), chunk_locations)


def follow_into(repository, chunk_locations: Mapping[str, str]):
    """`repository`, already open, reopened to follow its data into
    `chunk_locations` and nowhere else: `open_repository`'s rule, for a caller
    that reads one repository with more than one set of places."""
    import icechunk

    from georiva.core.values.store import CONNECT_TIMEOUT, READ_TIMEOUT

    from .asset_hosts import WEB, chunk_place

    config = repository.config
    config.clear_virtual_chunk_containers()
    credentials = {}
    for prefix, region in chunk_locations.items():
        place = chunk_place(prefix)
        if place is None:
            continue
        if place.kind == "s3":
            reader = icechunk.s3_store(region=region or None, anonymous=True)
            credentials[prefix] = icechunk.s3_anonymous_credentials()
        elif place.kind == WEB:
            # Every request bounded, as the store's own address is; plain http is never allowed here.
            reader = icechunk.http_store(opts={"timeout": READ_TIMEOUT, "connect_timeout": CONNECT_TIMEOUT})
            credentials[prefix] = icechunk.credentials.HttpAccess
        else:
            reader = icechunk.gcs_store()
            credentials[prefix] = icechunk.gcs_credentials(anonymous=True)
        config.set_virtual_chunk_container(icechunk.VirtualChunkContainer(prefix, reader))
    return repository.reopen(
        config=config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(credentials) if credentials else None,
    )


def open_store(storage, chunk_locations: Mapping[str, str], *, branch: str = "main"):
    """The store of `open_repository`'s repository, read-only, at the tip of `branch`."""
    return open_repository(storage, chunk_locations).readonly_session(branch).store


#: How many chunk keys a store is asked about at once.
HELD_BATCH = 1024


def _held(store, array, path: str, cells: list[tuple[int, ...]]) -> list[bool]:
    """Whether the store holds data for each of `cells` of `array`: asked of
    the store by key, with nothing decoded and nowhere followed."""
    import asyncio

    async def ask():
        keys = [f"{path}/{array.metadata.encode_chunk_key(cell)}" for cell in cells]
        held = []
        # A window of a forecast is thousands of keys: asked a batch at a time.
        for start in range(0, len(keys), HELD_BATCH):
            held += await asyncio.gather(*(store.exists(key) for key in keys[start : start + HELD_BATCH]))
        return held

    return list(asyncio.run(ask()))


def _newest_whole(
    store, array, field: StoreField, chosen: dict[str, int]
) -> tuple[dict[str, int] | None, str, tuple[int, ...]]:
    """Where the field to sample is — `{"run": …, "step": …}` or `{"time": …}`
    — or why there is none, and for a forecast the steps its run holds. A forecast's is the middle step of its newest
    closed run. Coordinates are allocated ahead of data, so the newest run is
    rarely it.

    A run is closed for this array when it holds every step expected of it,
    and what is expected is asked of the store, not assumed: the steps that
    some run in reach holds. A field the model writes no first step for (an
    average over the hours before) is then whole without one, and a run still
    arriving is not whole beside an older one that has all its steps.
    """
    sizes = dict(zip(field.axes, array.shape, strict=True))
    if not all(one_per_file(array, at) for at, part in enumerate(field.axes) if part in _TIME_PARTS):
        return None, "it keeps several time steps in one file, which GeoRiva cannot read yet", ()

    def cell(**at):
        return tuple({**chosen, **at}.get(part, 0) for part in field.axes)

    if "time" in sizes:
        newest = range(sizes["time"] - 1, max(-1, sizes["time"] - 1 - TIMES_IN_REACH), -1)
        held = _held(store, array, field.path, [cell(time=time) for time in newest])
        for time, there in zip(newest, held, strict=True):
            if there:
                return {"time": time}, "", ()
        return None, "none of its newest time steps holds any data yet", ()

    runs = range(sizes["run"] - 1, max(-1, sizes["run"] - 1 - RUNS_IN_REACH), -1)
    steps = range(sizes["step"])
    # One question for every run in reach: asked together, they cost little more than one run's.
    held = iter(_held(store, array, field.path, [cell(run=run, step=step) for run in runs for step in steps]))
    holds = {run: {step for step in steps if next(held)} for run in runs}
    expected = set().union(*holds.values())
    if not expected:
        return None, f"none of its newest {RUNS_IN_REACH} forecasts holds any data yet", ()
    for run in runs:
        if holds[run] == expected:
            return {"run": run, "step": sorted(expected)[len(expected) // 2]}, "", tuple(sorted(expected))
    return None, f"none of its newest {RUNS_IN_REACH} forecasts has arrived in full yet", ()


def _sample(store, field: StoreField, ask: Callable[[str, tuple], str | None] | None = None) -> FieldSample:
    """A sample of `field` from `store`. `ask` says why the field at a cell
    may not be read, before it is."""
    import numpy as np
    import zarr

    array = zarr.open_array(store, path=field.path, mode="r")
    if len(field.axes) != array.ndim:
        return FieldSample(readable=False, problem="it is not laid out as its collection says")
    try:
        chosen = _selected(store, field, array, {})
    except _StoreMisdescribed as misdescribed:
        return FieldSample(readable=False, problem=str(misdescribed))
    at, missing, held_steps = _newest_whole(store, array, field, chosen)
    if at is None:
        return FieldSample(readable=False, problem=missing)
    where = tuple({**chosen, **at}.get(part, slice(None)) for part in field.axes)
    if ask is not None and (refused := ask(field.path, where)):
        return FieldSample(readable=False, problem=refused)
    if refused := why_array_misplaced(store, field.path, array.metadata.dimension_names or (), {}):
        return FieldSample(readable=False, problem=refused)
    raw = np.asarray(array[where])
    try:
        # Decoded as a map or a point of it will be (#1077).
        values = unpacked(raw, array.attrs)
    except StoreUnreadable:
        return FieldSample(readable=False, problem="it does not say in numbers how its values are packed")
    low, high = display_range(values)
    if low is None:
        return FieldSample(readable=False, problem="the map that was read holds no values")
    return FieldSample(
        readable=True,
        value_min=low,
        value_max=high,
        held_steps=held_steps,
        declared=from_store_array(field.path, array.attrs),
        comment=str(array.attrs.get("comment") or "")[:COMMENT_LENGTH],
        standard_name=str(array.attrs.get("standard_name") or ""),
    )


#: Says why the file at an address in a web place may not be read, or `None` when it may (#828).
ChunkCheck = Callable[[str], str | None]

#: Seconds each address of a web place's host has to answer for one file of it.
CHUNK_TIMEOUT = 10

#: How much of where a host sends its reader is repeated to an operator.
LOCATION_CHARACTERS = 200


def chunk_refusal(
    url: str, *, resolve: Callable[[str], list[str]], fetch=None, timeout: float = CHUNK_TIMEOUT
) -> str | None:
    """Why the file at `url`, in a web place a store's data is kept at, may not
    be read; `None` when it may (#828).

    The host is judged as a COG's file host is (ADR 0042 §9) — `https`, a
    public address — and one byte of the file is asked for at the addresses that
    judgement saw, IPv4 first, by a reader that follows no redirect: the next
    is tried only when one cannot be connected to. The store's own reader
    would follow one to any host, so a host that answers with one is refused,
    as is one that does not have the file."""
    from .asset_hosts import AssetHostAllowlist

    allowlist = AssetHostAllowlist([urlsplit(url).hostname or ""], allow_http=False, resolve=resolve)
    addresses = allowlist.addresses(url)
    if addresses is None:
        return allowlist.refusal(url)
    try:
        answer = _open_at_any(
            partial(fetch or pinned_open, url, timeout=timeout, headers={"Range": "bytes=0-0"}), addresses
        )
    except Exception as exc:  # whatever the connection raises is an answer
        logger.warning("Web place file %s did not answer: %s", url, exc)
        return "it did not answer"
    try:
        if answer.status in _REDIRECTS:
            location = (answer.headers.get("Location") or "an address it did not name")[:LOCATION_CHARACTERS]
            return f"it sends readers on to another address ({location})"
        if answer.status not in (200, 206):
            return f"it answered {answer.status}"
        return None
    finally:
        answer.release_conn()


def _unchecked(_url: str) -> str:
    return "it could not be checked"


def _file_of(unfollowed, path: str, where: tuple) -> str | None:
    """The file the field at `path`, at the cell `where`, is read from; `None`
    when it is no file elsewhere (the store's own data, or nothing). It is read
    from `unfollowed`, a store that follows its data nowhere, whose refusal
    names the file it would have read: nothing is fetched from there."""
    import zarr

    try:
        zarr.open_array(unfollowed, path=path, mode="r")[where]
    except Exception as exc:  # whatever else stops the read, the read itself will say
        return refused_place(str(exc)) or None
    return None


def _web_place_of(address: str | None, web: tuple[str, ...]) -> str | None:
    """Which of the web places `web` the file at `address` is kept in, if any."""
    return next((place for place in web if address and address.startswith(place)), None)


def _web_refusal(unfollowed, web: tuple[str, ...], check: ChunkCheck, path: str, where: tuple):
    """Why the field at `path`, at the cell `where`, may not be read from a web
    place, or `None`: the file it is read from is asked about first (#828)."""
    address = _file_of(unfollowed, path, where)
    if _web_place_of(address, web) and (why := check(address)):
        return f"the web address its data is kept at was refused: {why}"
    return None


def read_field_samples(
    storage,
    fields: list[StoreField],
    chunk_locations: Mapping[str, str],
    *,
    into: dict | None = None,
    check_chunk: ChunkCheck = _unchecked,
) -> dict[str, FieldSample]:
    """A sample of each of `fields` from the repository in `storage`, by its key.

    A field whose data is in a web place is read only once `check_chunk` has
    said nothing against the file it is read from (#828).

    Raises when the repository itself does not open; what goes wrong with one
    field is that field's answer. `into` is filled as each field is read, so a
    caller that stops waiting keeps what was read by then.
    """
    import icechunk

    from .asset_hosts import web_places

    found = {} if into is None else into
    repository = icechunk.Repository.open(storage)
    store = follow_into(repository, chunk_locations).readonly_session("main").store
    web = web_places(chunk_locations)
    ask = None
    if web:
        # Following its data nowhere, it names a field's file and fetches nothing.
        unfollowed = follow_into(repository, {}).readonly_session("main").store
        ask = partial(_web_refusal, unfollowed, web, check_chunk)
    for field_ in fields:
        try:
            found[field_.key] = _sample(store, field_, ask)
        except Exception as exc:  # whatever the store or its library raises is an answer
            logger.warning("Upstream store field %s could not be read: %s", field_.key, exc)
            # Only a read the store's reader refused to follow names where it would have gone.
            found[field_.key] = FieldSample(
                readable=False,
                problem="it could not be read by a reader with no account",
                elsewhere=refused_place(str(exc)) or "",
            )
    return found


def sample_store(
    href: str,
    fields: list[StoreField],
    chunk_locations: Mapping[str, str],
    *,
    timeout: float = SAMPLE_TIMEOUT,
    check_chunk: ChunkCheck = _unchecked,
) -> dict[str, FieldSample]:
    """Read a sample of each of `fields` from the store at `href`, following
    its data into `chunk_locations` only. Whatever goes wrong is an answer, in
    words an operator may be shown; the library's own are logged."""
    from concurrent.futures import ThreadPoolExecutor
    from concurrent.futures import TimeoutError as TimedOut

    found: dict[str, FieldSample] = {}

    def read():
        each = f"{max(1, int(min(timeout, 20)))}s"
        storage = repository_storage(href, timeout=each)
        read_field_samples(storage, fields, chunk_locations, into=found, check_chunk=check_chunk)

    problem = f"it did not answer within {int(timeout)} seconds"
    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="store-sample")
    try:
        pool.submit(read).result(timeout=timeout)
    except TimedOut:
        pass
    except Exception as exc:  # the store did not open at all
        logger.warning("Upstream store at %s did not open: %s", href, exc)
        problem = "the data store did not open for a reader with no account"
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
    read_by_now = dict(found)
    return {
        field_.key: read_by_now.get(field_.key) or FieldSample(readable=False, problem=problem) for field_ in fields
    }


# ── Which steps a store holds ───────────────────────────────────────────────

#: Seconds listing a window's Held steps may take in all. It runs in a task,
#: not a request: opening was measured at up to ~17 s cold and an array's first
#: open at up to ~24 s, and a feed may map several.
STEPS_TIMEOUT = 300


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


#: Where a store says how far ahead it expects each run to reach (dynamical.org's name for it).
EXPECTED_FORECAST_LENGTH = "expected_forecast_length"


class _StoreMisdescribed(Exception):
    """The store is not laid out as the harvest was told. Its message is for the run."""


def _coordinate(store, path: str, name: str, known: dict):
    """The times a dimension of the array at `path` is measured on, decoded by
    core's store decoder, as numpy dates or lengths of time."""
    values = store_coordinate(store, path, name, known)
    if values is None:
        raise _StoreMisdescribed(f"it has no “{name}” to say when its steps are")
    if values.dtype.kind not in "Mm" or values.ndim != 1:
        raise _StoreMisdescribed(f"its “{name}” is not a list of times")
    return values


def _moment(value) -> datetime | None:
    """A numpy date as an aware `datetime`; `None` for one that is no date."""
    import numpy as np

    if np.isnat(value):
        return None
    # Whole microseconds added to the epoch: a float of seconds would round them.
    return _EPOCH + timedelta(microseconds=int(value.astype("datetime64[us]").astype("int64")))


def _run_lengths(store, path: str, runs, known: dict):
    """How far ahead the store expects each run to reach, by run index, where it
    publishes that (`expected_forecast_length`); `None` where it does not."""
    try:
        lengths = _coordinate(store, path, EXPECTED_FORECAST_LENGTH, known)
    except _StoreMisdescribed:
        return None
    if lengths.dtype.kind != "m" or len(lengths) != len(runs):
        return None
    return lengths


def _expected_leads(leads, length) -> frozenset[timedelta]:
    """The lead times of `leads` a run reaching `length` ahead is expected to
    have; every one when `length` is unknown."""
    import numpy as np

    known = [lead for lead in leads if not np.isnat(lead)]
    if length is not None and not np.isnat(length):
        known = [lead for lead in known if lead <= length]
    return frozenset(_duration(lead) for lead in known)


def _duration(value) -> timedelta:
    """A numpy lead time as a `timedelta`, to the whole microsecond."""
    return timedelta(microseconds=int(value.astype("timedelta64[us]").astype("int64")))


def _field_steps(
    store,
    field: StoreField,
    window: Window,
    known: dict,
    skip_runs: frozenset = frozenset(),
    declared=None,
    files=None,
    expected=None,
) -> list[tuple[datetime | None, datetime]]:
    """`(run, valid time)` of every step in `window` that the store holds for
    one field, of no run in `skip_runs`. What the field declares of its time
    statistic, where it does, goes into `declared`, by its path. Given
    `expected`, the lead times each of those runs expects of the field go into
    it, by run and then by its path, a run it holds no step of too.

    Given `files`, the cells a file of the field may be looked for in go into
    it, by its path, newest first: a Held step of each run in `window`, the
    runs in `skip_runs` too — or the newest Held times of a store without runs."""
    import numpy as np
    import zarr

    array = zarr.open_array(store, path=field.path, mode="r")
    if declared is not None:
        said = from_store_array(field.path, array.attrs)
        if said is not None:
            declared[field.key] = said
    names = getattr(array.metadata, "dimension_names", None)
    if len(field.axes) != array.ndim or not names or len(names) != array.ndim:
        raise _StoreMisdescribed(f"“{field.path}” is not laid out as its collection says")
    names = [str(name) for name in names]
    if sorted(field.dimensions) == sorted(names):
        # The store's own order is the one it is read in (ADR 0052, #1077).
        part_of = dict(zip(field.dimensions, field.axes, strict=True))
        field = replace(field, axes=tuple(part_of[name] for name in names))
    measured = {
        part: _coordinate(store, field.path, name, known)
        for part, name in zip(field.axes, names, strict=True)
        if part in _TIME_PARTS
    }
    for part, values in measured.items():
        if len(values) != array.shape[field.axes.index(part)]:
            raise _StoreMisdescribed(f"“{field.path}” is not laid out as its collection says")
        # A step is asked about by the file it is kept in, which is its own only while a
        # file is one step: a store laid out otherwise would list the wrong steps (#1077).
        if not one_per_file(array, field.axes.index(part)):
            raise _StoreMisdescribed(f"“{field.path}” no longer keeps one map per time step")

    chosen = _selected(store, field, array, known)

    def cell(**at):
        return tuple({**chosen, **at}.get(part, 0) for part in field.axes)

    if "time" in measured:
        if measured["time"].dtype.kind != "M":
            raise _StoreMisdescribed(f"“{field.path}” has time steps that are not dates")
        times = [(index, _moment(value)) for index, value in enumerate(measured["time"])]
        asked = [(index, None, when) for index, when in times if when is not None and in_window(when, window)]
        cells = [cell(time=index) for index, *_rest in asked]
        settled = []
    else:
        runs, leads = measured.get("run"), measured.get("step")
        if runs is None or leads is None or runs.dtype.kind != "M" or leads.dtype.kind != "m":
            raise _StoreMisdescribed(f"“{field.path}” is not a forecast of runs and steps ahead")
        lengths = _run_lengths(store, field.path, runs, known)
        asked, cells, settled = [], [], []
        for run_index, run_value in enumerate(runs):
            run = _moment(run_value)
            if run is None or not in_window(run, window) or (run in skip_runs and files is None):
                continue
            if expected is not None and run not in skip_runs:
                length = None if lengths is None else lengths[run_index]
                expected.setdefault(run, {})[field.key] = _expected_leads(leads, length)
            for step_index, lead in enumerate(leads):
                when = None if np.isnat(lead) else _moment(run_value + lead)
                if when is None:
                    continue
                if run in skip_runs:
                    # Not listed again; asked about only to find a file in it.
                    settled.append(cell(run=run_index, step=step_index))
                else:
                    asked.append((step_index, run, when))
                    cells.append(cell(run=run_index, step=step_index))
    held = _held(store, array, field.path, cells) if cells else []
    if files is not None:
        found = [there for there, is_held in zip(cells, held, strict=True) if is_held]
        if settled:
            settled_held = _held(store, array, field.path, settled)
            found += [there for there, is_held in zip(settled, settled_held, strict=True) if is_held]
        files[field.key] = (field.path, _newest_first(found, field.axes))
    return [step for (_index, *step), there in zip(asked, held, strict=True) if there]


#: The parts of an array's axes that say when a field is of.
_TIME_PARTS = frozenset({"run", "step", "time"})
#: The parts of an array's axes that are not extra axes.
_PLAIN_PARTS = _TIME_PARTS | {"y", "x"}


def _selected(store, field: StoreField, array, known: dict) -> dict[str, int]:
    """Where `field`'s Selection is along each extra axis: its value found among
    the store's own coordinate (#830). A value that is gone, an extra axis the
    field selects nothing of, or one the store keeps more than one value of in
    a file, is a store not laid out as the harvest was told."""
    selected = dict(field.selection)
    chosen = {}
    for position, part in enumerate(field.axes):
        if part in _PLAIN_PARTS:
            continue
        if part not in selected:
            raise _StoreMisdescribed(f"“{field.path}” has a “{part}” and no value of it was chosen")
        value = selected.pop(part)
        coordinate = store_coordinate(store, field.path, part, known)
        if coordinate is None:
            raise _StoreMisdescribed(f"it has no “{part}” to say what “{field.path}” is divided up by")
        index = index_of(coordinate, value)
        if index is None:
            raise _StoreMisdescribed(f"“{field.path}” no longer has “{value}” among its “{part}”")
        if not one_per_file(array, position):
            raise _StoreMisdescribed(f"“{field.path}” no longer keeps one map per “{part}”")
        chosen[part] = index
    if selected:
        raise _StoreMisdescribed(f"“{field.path}” has no “{next(iter(selected))}”")
    return chosen


#: How many cells of one field are looked into for a file of each web place, at most.
FILES_IN_REACH = 64


def _newest_first(cells: list[tuple[int, ...]], axes: tuple[str, ...]) -> list[tuple[int, ...]]:
    """`cells`, newest first: one of each run — its newest step — or, for a
    store without runs, each time. At most `FILES_IN_REACH` of them."""
    if "run" not in axes:
        return sorted(cells, reverse=True)[:FILES_IN_REACH]
    run = axes.index("run")
    newest: dict[int, tuple[int, ...]] = {}
    for there in cells:
        newest[there[run]] = max(newest.get(there[run], there), there)
    return [newest[index] for index in sorted(newest, reverse=True)][:FILES_IN_REACH]


def _ask_about_web_places(unfollowed, web: tuple[str, ...], check: ChunkCheck, files: dict) -> None:
    """Ask `check` about one file of each web place in `web` that a Held step
    reads from, found among the cells in `files`, newest first; raise
    `UpstreamUnreachable` naming the place it refuses (#828). A web place no
    Held step reads from has no file to ask about, and nothing to serve."""
    unasked = set(web)
    for path, cells in files.values():
        for where in cells:
            if not unasked:
                return
            address = _file_of(unfollowed, path, where)
            place = _web_place_of(address, tuple(unasked))
            if place is None:
                continue
            unasked.discard(place)
            if why := check(address):
                raise UpstreamUnreachable(f"upstream data at {place} was refused: {why}")


def read_held_steps(
    storage,
    fields: list[StoreField],
    window: Window,
    *,
    skip_runs: frozenset = frozenset(),
    branch: str = "main",
    web: tuple[str, ...] = (),
    check_chunk: ChunkCheck = _unchecked,
) -> list[HeldStep]:
    """The Held steps of `fields` in `window`, of no run in `skip_runs`, from
    the repository in `storage`.

    The repository is opened as it stands, with nowhere authorised: whether a
    step is held is asked of the store by key, and a key is not data. One file
    of each of the web places `web` that a Held step in `window` reads from —
    of any run there, settled ones too — is asked about by `check_chunk`, and
    a refusal raises `UpstreamUnreachable` naming the place (#828).
    """
    import icechunk

    repository = icechunk.Repository.open(storage)
    store = repository.readonly_session(branch).store
    found: dict[tuple[datetime | None, datetime], set[str]] = {}
    # Each array's own: arrays of two groups of a store may differ in their lead times (#1077).
    expected: dict[datetime, dict[str, frozenset[timedelta]]] = {}
    declared: dict[str, Declared] = {}
    known: dict = {}
    files: dict[str, tuple[str, list[tuple]]] | None = {} if web else None
    for field_ in fields:
        steps = _field_steps(store, field_, window, known, frozenset(skip_runs), declared, files, expected)
        for run, when in steps:
            found.setdefault((run, when), set()).add(field_.key)
    if files:
        _ask_about_web_places(follow_into(repository, {}).readonly_session(branch).store, web, check_chunk, files)
    return [
        HeldStep(
            time=when,
            reference_time=run,
            arrays=frozenset(paths),
            run_steps=len(frozenset().union(*expected[run].values())) if run is not None else None,
            run_reach=max(frozenset().union(*expected[run].values()), default=None) if run is not None else None,
            array_steps={path: expected[run][path] for path in paths} if run is not None else {},
            declared={path: declared[path] for path in paths if path in declared},
        )
        for (run, when), paths in sorted(found.items(), key=lambda step: (step[0][0] or step[0][1], step[0][1]))
    ]


def list_held_steps(
    href: str,
    fields: list[StoreField],
    window: Window,
    *,
    skip_runs: frozenset = frozenset(),
    allow_http: bool = False,
    timeout: float = STEPS_TIMEOUT,
    web_places: tuple[str, ...] = (),
    resolve: Callable[[str], list[str]] | None = None,
) -> list[HeldStep]:
    """The Held steps of `fields` in `window`, from the store at `href` — over
    plain `http` only where `allow_http`, the feed's word (ADR 0042 §9).

    Unlike a probe, this is a harvest's question, and a store that cannot
    answer it whole has not answered: whatever goes wrong raises
    `UpstreamUnreachable`, in words a run may show; the library's own are logged.

    A file of each of `web_places` the newest steps are kept in is asked for
    first, at an address of its host `resolve` gives, by a reader that follows
    no redirect (#828).
    """
    from concurrent.futures import ThreadPoolExecutor
    from concurrent.futures import TimeoutError as TimedOut

    if web_places and resolve is None:
        raise ValueError("a web place's file is asked for at an address its host resolves to: give `resolve`")

    def read():
        storage = repository_storage(href, allow_http=allow_http)

        def check(url: str) -> str | None:
            return chunk_refusal(url, resolve=resolve)

        return read_held_steps(storage, fields, window, skip_runs=skip_runs, web=tuple(web_places), check_chunk=check)

    # Its own thread, so a store that stops answering costs the wait and no more.
    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="store-steps")
    try:
        return pool.submit(read).result(timeout=timeout)
    except TimedOut as late:
        raise UpstreamUnreachable(f"upstream store did not answer within {int(timeout)} seconds") from late
    except _StoreMisdescribed as misdescribed:
        raise UpstreamUnreachable(f"upstream store could not be listed: {misdescribed}") from misdescribed
    except UpstreamUnreachable:
        raise
    except Exception as exc:  # whatever the store or its library raises, the window was not listed
        logger.warning("Upstream store at %s could not be listed: %s", href, exc)
        raise UpstreamUnreachable("upstream store could not be opened and listed") from exc
    finally:
        pool.shutdown(wait=False, cancel_futures=True)


# ── The real client ─────────────────────────────────────────────────────────


def _rfc3339(when: datetime) -> str:
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _listing(page: dict, key: str, url: str) -> list:
    """What `page` lists under `key`. A page with no such list is no page of a
    listing, whatever its status said: some gateways answer an error as a
    success, and taken for an empty listing it reads as "everything is gone" (#1077)."""
    listed = page.get(key)
    if not isinstance(listed, list):
        raise UpstreamUnreachable(f"upstream catalog answered with no list of {key} for {url}")
    return listed


def _scheme_host_port(url: str) -> tuple[str, str | None, int | None]:
    """Where `url` is, a port left out being the scheme's own: spelled out or not, it is one place."""
    parts = urlsplit(url)
    port = parts.port if parts.port is not None else {"https": 443, "http": 80}.get(parts.scheme)
    return (parts.scheme, parts.hostname, port)


#: The answers that send a GET elsewhere.
_REDIRECTS = frozenset({301, 302, 303, 307, 308})


def pinned_open(url: str, address: str, *, timeout: float, headers: Mapping[str, str] | None = None):
    """GET `url` from `address` and from nowhere else (#723).

    The host is not looked up here: the connection goes to `address`, which
    the caller judged, while TLS verifies the certificate against the href's
    own host and the request names that host — the server sees an ordinary
    request for `url`. Redirects are not followed and nothing is retried;
    the answer's body is left to be streamed. No proxy is used: a proxy would
    connect wherever the host resolves for it."""
    parts = urlsplit(url)
    host = parts.hostname or ""
    secure = parts.scheme == "https"
    port = parts.port or (443 if secure else 80)
    target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    common = {"timeout": urllib3.Timeout(connect=timeout, read=timeout), "retries": False, "maxsize": 1}
    if secure:
        import certifi

        pool = urllib3.HTTPSConnectionPool(
            address,
            port,
            server_hostname=host,
            assert_hostname=host,
            cert_reqs="CERT_REQUIRED",
            ca_certs=certifi.where(),
            **common,
        )
    else:
        pool = urllib3.HTTPConnectionPool(address, port, **common)
    return pool.urlopen(
        "GET",
        target,
        headers={**(headers or {}), "Host": parts.netloc, "User-Agent": "GeoRiva/1.0"},
        redirect=False,
        retries=False,
        preload_content=False,
    )


def _open_at_any(open_at: Callable, judged: list[str]):
    """What `open_at` answers at the first of the `judged` addresses that can be
    connected to, IPv4 first: a deployment without IPv6 must still reach a
    dual-stack host, as a client that looks the host up itself would. Only a
    failure to connect moves on to the next address; any other is the answer."""
    last = None
    for address in sorted(judged, key=lambda found: ":" in found):
        try:
            return open_at(address)
        except (urllib3.exceptions.NewConnectionError, urllib3.exceptions.ConnectTimeoutError) as failed:
            last = failed
    raise UpstreamUnreachable(f"upstream file unreachable at any of its addresses: {last}") from last


class StacApiClient:
    """An anonymous STAC API, or a catalog of plain files, read over HTTP.

    The operator chose the catalog's host, and that is the only host this
    client talks to: a redirect or a `next` link to any other scheme, host or
    port is refused, so the Upstream's content never decides where our servers
    connect (ADR 0042 §9). A redirect that stays there is followed, a few hops
    at most: catalogs answer a listing with one to their own search.
    """

    #: How many redirects one request may take before the Upstream is going nowhere.
    MAX_REDIRECTS = 5

    #: How long copying one file for a materialization may take in all, however it trickles in.
    ASSET_FETCH_SECONDS = 900

    #: How many of a catalog of plain files' collection documents are read at once.
    LISTING_CONCURRENCY = 8

    def __init__(
        self,
        url: str,
        *,
        session=None,
        timeout: float = 30,
        page_size: int = 200,
        listing_timeout: float = 15,
        opener: Callable | None = None,
    ):
        self.url = url.rstrip("/")
        #: How a materialization connects to a file: `pinned_open`, unless a test says otherwise.
        self._open = opener or pinned_open
        self.timeout = timeout
        self.page_size = page_size
        #: Seconds reading a catalog of plain files' collection documents may take in all.
        self.listing_timeout = listing_timeout
        self._session = session
        #: The root, once read: one client asks for it once.
        self._root: UpstreamRoot | None = None

    @property
    def session(self):
        if self._session is None:
            import requests

            self._session = requests.Session()
        return self._session

    def list_collections(self) -> Iterator[UpstreamCollection]:
        if self._is_plain_files():
            yield from self._linked_collections(self.describe_root())
            return
        pages = self._pages(f"{self.url}/collections")
        try:
            first = next(pages)
        except (UpstreamNotFound, UpstreamForbidden) as answered:
            # Nothing is there to ask: the address may be a catalog of plain files
            # that does not name one. Only its root can say (#1077).
            try:
                root = self.describe_root()
            except UpstreamUnreachable:
                if isinstance(answered, UpstreamForbidden):
                    raise answered from None
                raise
            if root.is_api:
                raise
            yield from self._linked_collections(root)
            return
        for page, page_url in chain([first], pages):
            for payload in _listing(page, "collections", page_url):
                if isinstance(payload, dict):
                    yield parse_collection(payload, base_url=page_url)

    def _is_plain_files(self) -> bool:
        """Whether the Upstream is a catalog of plain files, with no listing to
        ask. Known once its root has been read; before that, only an address
        that names a file is worth reading the root for — an API is asked for
        its collections directly, with no request it was not sent before, and the
        root is read only if it has no such listing."""
        if self._root is None and urlsplit(self.url).path.lower().endswith(".json"):
            self.describe_root()
        return self._root is not None and not self._root.is_api

    def _linked_collections(self, root: UpstreamRoot) -> list[UpstreamCollection]:
        """A catalog of plain files has no listing: its collections are what
        its root links to, each described by its own document. One that will
        not describe itself is still offered, by the id and title of its link.

        The documents are read `LISTING_CONCURRENCY` at a time, and for no
        longer than `listing_timeout` in all: one that has not answered by then
        is offered by its link, as one that will not answer at all is.
        """
        from concurrent.futures import ThreadPoolExecutor, wait

        if root.own is not None:
            return [root.own]
        if not root.children:
            return []
        pool = ThreadPoolExecutor(max_workers=self.LISTING_CONCURRENCY, thread_name_prefix="upstream-listing")
        try:
            asked = [pool.submit(self._follow, root.child_hrefs.get(child.id), child) for child in root.children]
            done, _late = wait(asked, timeout=self.listing_timeout)
        finally:
            # Those still waiting are not waited for: their threads end with their own requests' timeouts.
            pool.shutdown(wait=False, cancel_futures=True)
        return [
            (answer.result() if answer in done and answer.exception() is None else None) or child
            for child, answer in zip(root.children, asked, strict=True)
        ]

    def _follow(self, href: str | None, offered: UpstreamCollection) -> UpstreamCollection | None:
        """The collection document at `href`, `offered` by its link, when it is on the operator's own
        host: a child link is the Upstream's content. `None` when the Upstream says
        there is none, or that it is another catalog. Raises `UpstreamUnreachable`
        when it does not answer, or answers with anything else (#1077)."""
        if href is None or not self._is_ours(href):
            return None
        try:
            page, url = self._get(href, None)
        except UpstreamNotFound:
            return None
        kind = page.get("type")
        if kind == "Catalog":
            return None
        if kind != "Collection" and (kind is not None or not page.get("id")):
            raise UpstreamUnreachable(f"upstream catalog answered with no collection for {url}")
        described = parse_collection(page, base_url=url)
        # The id the root's link gave is the one the operator was offered and picks by.
        return replace(described, id=offered.id, known_as=offered.known_as)

    def list_items(self, collection_id: str, window: Window) -> Iterator[UpstreamItem]:
        params = {"limit": self.page_size}
        start, end = window
        if start or end:
            params["datetime"] = f"{_rfc3339(start) if start else '..'}/{_rfc3339(end) if end else '..'}"
        for page, page_url in self._pages(f"{self.url}/collections/{collection_id}/items", params):
            for payload in _listing(page, "features", page_url):
                if isinstance(payload, dict):
                    yield parse_item(payload, base_url=page_url)

    def list_held_steps(
        self,
        href: str,
        fields: list[StoreField],
        window: Window,
        *,
        skip_runs: frozenset = frozenset(),
        allow_http: bool = False,
        web_places: tuple[str, ...] = (),
    ) -> list[HeldStep]:
        return list_held_steps(
            href,
            fields,
            window,
            skip_runs=skip_runs,
            allow_http=allow_http,
            web_places=web_places,
            resolve=self.resolve_host,
        )

    def resolve_host(self, host: str) -> list[str]:
        try:
            found = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
        except OSError:
            return []
        return sorted({info[4][0] for info in found})

    def fetch_asset(self, href: str, dest: Path, *, addresses: Callable[[str], list[str] | None]) -> int:
        """Streamed to `dest` from an address `addresses` judged, for `href`
        and for each redirect before it is followed: the host is never looked
        up again, so neither the Upstream's answer nor its DNS decides where our
        servers connect (ADR 0042 §9, #723). Bounded by `ASSET_FETCH_SECONDS` in all."""
        import time

        deadline = time.monotonic() + self.ASSET_FETCH_SECONDS
        url = href
        try:
            for _hop in range(self.MAX_REDIRECTS + 1):
                judged = addresses(url)
                if not judged:
                    raise UpstreamUnreachable(f"upstream file is at an address not allowed: {url}")
                response = _open_at_any(partial(self._open, url, timeout=self.timeout), judged)
                location = response.headers.get("Location") if response.status in _REDIRECTS else None
                if not location:
                    break
                # Closed, not returned to a pool: each hop's pool is its own, and is dropped.
                response.close()
                url = _joined(url, str(location))
            else:
                raise UpstreamUnreachable(f"upstream file keeps redirecting, last to {url}")
            try:
                if response.status != 200:
                    raise UpstreamUnreachable(f"upstream answered {response.status} for {url}")
                written = 0
                with open(dest, "wb") as out:
                    for chunk in response.stream(1 << 16):
                        if time.monotonic() > deadline:
                            raise UpstreamTimedOut(
                                f"upstream file took longer than {self.ASSET_FETCH_SECONDS} seconds: {url}"
                            )
                        out.write(chunk)
                        written += len(chunk)
            finally:
                response.close()
            return written
        except urllib3.exceptions.TimeoutError as exc:
            Path(dest).unlink(missing_ok=True)
            raise UpstreamTimedOut(f"upstream file did not answer within {self.timeout:g} seconds: {url}") from exc
        except urllib3.exceptions.HTTPError as exc:
            Path(dest).unlink(missing_ok=True)
            raise UpstreamUnreachable(f"upstream file unreachable: {exc}") from exc
        except UpstreamUnreachable:
            Path(dest).unlink(missing_ok=True)
            raise

    def describe_root(self) -> UpstreamRoot:
        if self._root is None:
            page, url = self._get(self.url, None)
            says_what_it_is = page.get("type") in ("Catalog", "Collection") or page.get("conformsTo")
            if not says_what_it_is and not isinstance(page.get("links"), list):
                # Taken for a catalog, an error answered as a success would be one with nothing in it (#1077).
                raise UpstreamUnreachable(f"upstream catalog answered with no catalog for {url}")
            self._root = parse_root(page, base_url=url)
        return self._root

    def describe_collection(self, collection_id: str, store_href: str = "") -> UpstreamCollection | None:
        root = self.describe_root()
        if root.own is not None and root.own.id == collection_id:
            return root.own
        if root.is_api:
            href = root.child_hrefs.get(collection_id) or f"{self.url}/collections/{quote(collection_id, safe='')}"
            return self._follow(href, UpstreamCollection(id=collection_id))
        named = [child for child in root.children if collection_id == child.id or collection_id in child.known_as]
        # One that is gone still counts among those sharing an id: another is not taken for it.
        described = [self._follow(root.child_hrefs[child.id], child) for child in named]
        if len(named) < 2:
            return described[0] if described else None
        return collection_named(
            [found or child for found, child in zip(described, named, strict=True)], collection_id, store_href
        )

    def bucket_region(self, bucket: str) -> str | None:
        """Asked of S3 itself, which names a bucket's region on any answer. This
        is the one address here that is not the operator's: it is S3's, and
        only a bucket's bare name is ever put into it."""
        import requests

        from .asset_hosts import is_bucket_name

        if not is_bucket_name(bucket):
            return None
        try:
            response = self.session.get(
                f"https://{bucket}.s3.amazonaws.com/", timeout=self.timeout, allow_redirects=False
            )
        except requests.RequestException:
            return None
        return response.headers.get("x-amz-bucket-region") or None

    def probe_asset(self, href: str, *, estimate_range: bool) -> AssetProbe:
        return probe_raster(href, estimate_range=estimate_range)

    def describe_store(self, href: str) -> StoreProbe:
        return probe_store(href)

    def sample_store(
        self, href: str, fields: list[StoreField], chunk_locations: dict[str, str]
    ) -> dict[str, FieldSample]:
        # A web place's file is asked about first, at an address judged here (#828).
        return sample_store(href, fields, chunk_locations, check_chunk=self._chunk_refusal)

    def _chunk_refusal(self, url: str) -> str | None:
        return chunk_refusal(url, resolve=self.resolve_host)

    def _pages(self, url: str, params: dict | None = None) -> Iterator[tuple[dict, str]]:
        """Each page of a paged listing with the URL it came from, following `next` links."""
        seen = set()
        while url:
            if url in seen:
                raise UpstreamUnreachable(f"upstream catalog pages in a loop at {url}")
            seen.add(url)
            # Where the page was found, which a redirect makes another place than
            # where it was asked for: its links and hrefs are relative to that.
            page, url = self._get(url, params)
            seen.add(url)
            yield page, url
            url, params = self._next(page, url), None

    def _next(self, page: dict, current: str) -> str | None:
        for link in page.get("links") or []:
            if isinstance(link, dict) and link.get("rel") == "next" and link.get("href"):
                target = _joined(current, str(link["href"]))
                if not self._is_ours(target):
                    raise UpstreamUnreachable(f"upstream catalog's next page is on another host: {target}")
                return target
        return None

    def _is_ours(self, url: str) -> bool:
        """Whether `url` is on the scheme, host and port the operator pointed this client at."""
        try:
            return _scheme_host_port(url) == _scheme_host_port(self.url)
        except ValueError:  # a port that is none
            return False

    def _get(self, url: str, params: dict | None) -> tuple[dict, str]:
        """The JSON object at `url`, and the URL it was found at once any redirects were followed."""
        import requests

        for _hop in range(self.MAX_REDIRECTS + 1):
            try:
                # Never the session's own redirect handling: each hop is ours to judge.
                response = self.session.get(
                    url,
                    params=params,
                    timeout=self.timeout,
                    allow_redirects=False,
                    headers={"Accept": "application/geo+json, application/json"},
                )
            except requests.Timeout as exc:
                raise UpstreamTimedOut(f"upstream catalog did not answer within {self.timeout:g} seconds") from exc
            except requests.RequestException as exc:
                raise UpstreamUnreachable(f"upstream catalog unreachable: {exc}") from exc
            location = response.headers.get("Location") if response.status_code in _REDIRECTS else None
            if not location:
                break
            target = _joined(url, str(location))
            if not self._is_ours(target):
                raise UpstreamUnreachable(f"upstream catalog redirects to another host: {target}")
            # A redirect's address is whole: it carries whatever of our query the Upstream kept.
            url, params = target, None
        else:
            raise UpstreamUnreachable(f"upstream catalog keeps redirecting, last to {url}")
        if response.status_code in (404, 410):
            raise UpstreamNotFound(f"upstream catalog answered {response.status_code} for {url}")
        if response.status_code == 403:
            raise UpstreamForbidden(f"upstream catalog answered 403 for {url}")
        if response.status_code != 200:
            raise UpstreamUnreachable(f"upstream catalog answered {response.status_code} for {url}")
        try:
            page = response.json()
        except ValueError as exc:
            raise UpstreamUnreachable(f"upstream catalog did not answer JSON for {url}") from exc
        if not isinstance(page, dict):
            raise UpstreamUnreachable(f"upstream catalog did not answer a JSON object for {url}")
        return page, url
