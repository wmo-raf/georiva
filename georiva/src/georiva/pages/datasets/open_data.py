"""How a visitor opens a Store asset themselves: the "Open the data" section of an item page.

A Store asset is not a file. It is one slice of an array in an Upstream store,
and the slice is its item's run and valid time (ADR 0044 §3). The section names
the store once, the slice as values, each array with its Selection (#830), and
gives a Python snippet that opens the same field GeoRiva reads.

The snippet follows what the value reader does (``core/values/store.py``):
the store opened over HTTP as addressed, the feed's Pinned locations authorized
anonymously (ADR 0044 §11), the tip of ``main``. The store's axis names are
stored nowhere, so the snippet finds the run and lead axes by type, as the
reader does: datetimes are the run (or the time), timedeltas the lead.
"""

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import urlparse

from georiva.core.machine_plane.remote_assets import NO_FEED, feed_store_access

DIRECTION = "vector_direction"
MAGNITUDE = "vector_magnitude"


@dataclass(frozen=True)
class StoreRow:
    """One array of the store this item is a slice of."""

    slug: str
    name: str
    units: str
    array: str
    #: A vector's two arrays, by path; None for an array of its own.
    vector: tuple[str, str] | None
    selection: tuple
    on_map: bool
    #: Whether the map can draw it: a row it can is offered "Show on map".
    drawable: bool
    #: Python that opens this row's field.
    snippet: str


@dataclass(frozen=True)
class StoreCard:
    """One store, the item's slice of it, its arrays and how to open them."""

    href: str
    host: str
    valid: str
    run: str
    lead: str
    rows: list[StoreRow]

    @property
    def shown(self) -> StoreRow:
        """The row whose snippet shows first: the field on the map, or the first."""
        return next((row for row in self.rows if row.on_map), self.rows[0])


@dataclass(frozen=True)
class SliceValues:
    """An item's times as copyable values: ISO 8601 UTC, and its lead."""

    valid: str
    run: str
    lead: str


def slice_values(item) -> SliceValues:
    """The item's valid time, and its run and lead where it belongs to a run."""
    if item.reference_time is None:
        return SliceValues(valid=_iso(item.time), run="", lead="")
    return SliceValues(
        valid=_iso(item.time),
        run=_iso(item.reference_time),
        lead=_lead_label(item.time - item.reference_time),
    )


def iso_utc(moment: datetime) -> str:
    """A moment as ISO 8601 UTC, ``2026-11-30T12:00:00Z``."""
    return _iso(moment)


def store_cards(item, assets, on_map_slug: str, map_slugs=frozenset()) -> list[StoreCard]:
    """The item's Store assets as one card per store, in the order given.

    ``map_slugs`` are the Variables the map can draw, each of which a row can
    switch the map to.
    """
    assets = list(assets)
    if not assets:
        return []
    access = feed_store_access(asset.harvested_by_id for asset in assets)

    by_store: dict[str, list] = {}
    for asset in assets:
        by_store.setdefault(asset.href, []).append(asset)

    times = slice_values(item)
    cards = []
    for href, held in by_store.items():
        rows = [_row(item, asset, access.get(asset.harvested_by_id, NO_FEED), on_map_slug, map_slugs) for asset in held]
        cards.append(
            StoreCard(
                href=href,
                host=urlparse(href).netloc,
                valid=times.valid,
                run=times.run,
                lead=times.lead,
                rows=rows,
            )
        )
    return cards


def _row(item, asset, store, on_map_slug, map_slugs) -> StoreRow:
    variable = asset.variable
    vector = asset.store_vector
    return StoreRow(
        slug=variable.slug,
        name=variable.name,
        units=variable.shown_unit if variable.unit_id else "",
        array=asset.store_array,
        vector=vector.paths if vector else None,
        selection=_selection(asset),
        on_map=variable.slug == on_map_slug,
        drawable=variable.slug in map_slugs,
        snippet=python_snippet(
            href=asset.href,
            pins=store.chunk_locations,
            allow_http=store.allow_http,
            paths=vector.paths if vector else (asset.store_array,),
            selection=_selection(asset),
            transform=str(vector.transform) if vector else "",
            valid=item.time,
            run=item.reference_time,
        ),
    )


def _selection(asset) -> tuple:
    """The values its array is read at, by axis name; a vector's from its u (#830)."""
    vector = asset.store_vector
    if vector is not None:
        return tuple(vector.selection)
    return tuple((asset.store_selection or {}).items())


def python_snippet(*, href, pins, allow_http, paths, selection, transform, valid, run) -> str:
    """Python that opens the field: the store, its places, the array(s), the slice."""
    lines = ["import icechunk", "import numpy as np", "import xarray as xr", ""]

    # Opened as the reader opens it: without a trailing slash.
    href = href.rstrip("/")
    opts = ', opts={"allow_http": "true"}' if allow_http and href.startswith("http://") else ""
    lines.append(f"storage = icechunk.http_storage({_q(href)}{opts})")
    if pins:
        lines += [
            "",
            "# The store's data lives in these places, read anonymously.",
            "config = icechunk.RepositoryConfig.default()",
        ]
        credentials = []
        for prefix, region in sorted(pins.items()):
            store, credential = _place(prefix, region)
            lines.append(f"config.set_virtual_chunk_container(icechunk.VirtualChunkContainer({_q(prefix)}, {store}))")
            credentials.append(f"    {_q(prefix)}: {credential},")
        lines += [
            "credentials = icechunk.containers_credentials({",
            *credentials,
            "})",
            "repo = icechunk.Repository.open(storage, config=config, authorize_virtual_chunk_access=credentials)",
        ]
    else:
        lines.append("repo = icechunk.Repository.open(storage)")

    group, _ = _split(paths[0])
    group_arg = f", group={_q(group)}" if group else ""
    lines.append(f'ds = xr.open_zarr(repo.readonly_session("main").store{group_arg}, consolidated=False)')
    lines.append("")

    sel = _sel_call(selection)
    if len(paths) == 2:
        u, v = (_split(path)[1] for path in paths)
        lines += [f"u = ds[{_q(u)}]{sel}", f"v = ds[{_q(v)}]{sel}", "field = u"]
    else:
        lines.append(f"field = ds[{_q(_split(paths[0])[1])}]{sel}")

    if run is not None:
        lines += [
            "# The run axis holds datetimes, the lead axis timedeltas.",
            'run = next(d for d in field.dims if field[d].dtype.kind == "M")',
            'lead = next(d for d in field.dims if field[d].dtype.kind == "m")',
        ]
        where = f"{{run: {_datetime64(run)}, lead: {_timedelta64(valid - run)}}}"
    else:
        lines += [
            "# The time axis holds datetimes.",
            'time = next(d for d in field.dims if field[d].dtype.kind == "M")',
        ]
        where = f"{{time: {_datetime64(valid)}}}"

    lines.append(f"where = {where}")
    if len(paths) == 2:
        lines += ["u, v = u.sel(where), v.sel(where)"]
        if transform == DIRECTION:
            lines += [
                "# Where the wind comes from, in degrees clockwise from north.",
                "field = np.mod(np.degrees(np.arctan2(u, v)) + 180, 360)",
            ]
        else:
            lines.append("field = np.hypot(u, v)")
    else:
        lines.append("field = field.sel(where)")
    return "\n".join(lines) + "\n"


def _place(prefix: str, region: str) -> tuple[str, str]:
    """The icechunk store and anonymous credential of one Pinned location."""
    if prefix.startswith("s3://"):
        region_arg = f"region={_q(region)}, " if region else ""
        return f"icechunk.s3_store({region_arg}anonymous=True)", "icechunk.s3_anonymous_credentials()"
    if prefix.startswith("gs://"):
        return "icechunk.gcs_store()", "icechunk.gcs_credentials(anonymous=True)"
    return "icechunk.http_store()", "icechunk.credentials.HttpAccess"


def _split(path: str) -> tuple[str, str]:
    """An array path as its group and its name in it."""
    group, _, name = path.rpartition("/")
    return group, name


def _sel_call(selection) -> str:
    if not selection:
        return ""
    return ".sel(" + ", ".join(f"{axis}={_literal(value)}" for axis, value in selection) + ")"


def _literal(value) -> str:
    """A Selection value as Python: text quoted, a number as it is."""
    if isinstance(value, str):
        return _q(value)
    return repr(value)


def _q(text: str) -> str:
    return json.dumps(text)


def _utc(moment: datetime) -> datetime:
    return moment.astimezone(UTC) if moment.tzinfo else moment


def _iso(moment: datetime) -> str:
    return _utc(moment).strftime("%Y-%m-%dT%H:%M:%SZ")


def _datetime64(moment: datetime) -> str:
    # The store's times decode naive, in UTC.
    return f'np.datetime64("{_utc(moment).strftime("%Y-%m-%dT%H:%M:%S")}")'


def _timedelta64(lead) -> str:
    seconds = int(lead.total_seconds())
    if seconds % 3600 == 0:
        return f'np.timedelta64({seconds // 3600}, "h")'
    return f'np.timedelta64({seconds}, "s")'


def _lead_label(lead) -> str:
    hours = lead.total_seconds() / 3600
    return f"+{hours:g}h"


# =============================================================================
# Downloads — COG, GeoTIFF and GeoJSON files, read in place or downloaded
# =============================================================================


@dataclass(frozen=True)
class DownloadRow:
    """One downloadable file of the item."""

    slug: str
    name: str
    units: str
    format: str
    #: The upstream's host, for a Remote asset; empty for one of ours.
    remote_host: str
    file_size: int | None
    url: str
    #: Whether the file goes through the Download gate (ADR 0057): the button shows a lock.
    restricted: bool
    on_map: bool
    drawable: bool
    #: Python that reads this file's values, in the unit the page shows.
    snippet: str


#: A format as the badge names it.
_SHORT_FORMATS = {"cog": "COG", "geotiff": "GeoTIFF", "geojson": "GeoJSON"}


def download_rows(assets, on_map_slug: str, map_slugs=frozenset(), request=None) -> list[DownloadRow]:
    """The item's downloadable assets as rows, in the order given.

    A restricted asset's URL is the Download gate's, made absolute on ``request``'s
    host so it can be copied into a script.
    """
    from georiva.core.utils import get_full_url_by_request
    from georiva.downloads.access import is_restricted

    rows = []
    for asset in assets:
        variable = asset.variable
        restricted = is_restricted(asset)
        url = asset.url
        if restricted and request is not None:
            url = get_full_url_by_request(request, url)
        rows.append(
            DownloadRow(
                slug=variable.slug,
                name=variable.name,
                units=variable.shown_unit if variable.unit_id else "",
                format=_SHORT_FORMATS.get(asset.format, asset.get_format_display()),
                remote_host=urlparse(url).netloc if asset.location.is_remote else "",
                file_size=asset.file_size,
                url=url,
                restricted=restricted,
                on_map=variable.slug == on_map_slug,
                drawable=variable.slug in map_slugs,
                snippet=shapes_snippet(url=url, restricted=restricted)
                if asset.format == asset.Format.GEOJSON
                else download_snippet(
                    url=url,
                    scale=variable.scale,
                    offset=variable.offset,
                    source=variable.source_unit.symbol if variable.source_unit_id else "",
                    unit=variable.unit.symbol if variable.unit_id else "",
                    restricted=restricted,
                ),
            )
        )
    return rows


def shapes_snippet(*, url, restricted=False) -> str:
    """Python that reads a GeoJSON file of Shapes (ADR 0067): a product's areas, a feature each.

    A restricted file is fetched through the Download gate with an API key, as a raster is.
    """
    if restricted:
        lines = [
            "import io",
            "",
            "import geopandas as gpd",
            "import requests",
            "",
            f"url = {_q(url)}",
            "# Restricted: send your GeoRiva API key.",
            'response = requests.get(url, headers={"Authorization": "Bearer YOUR_API_KEY"})',
            "response.raise_for_status()",
            "shapes = gpd.read_file(io.BytesIO(response.content))",
        ]
    else:
        lines = [
            "import geopandas as gpd",
            "",
            f"url = {_q(url)}",
            "shapes = gpd.read_file(url)",
        ]
    lines.append("# A product's areas: a feature per level, its properties say which and how much.")
    return "\n".join(lines) + "\n"


def download_snippet(*, url, scale, offset, source, unit, restricted=False) -> str:
    """Python that reads a file over HTTP, nodata masked, in the unit the page shows.

    The file holds the source unit; the page shows it converted by the
    Variable's ``scale`` and ``offset`` (ADR 0046 §18), so the snippet does too.

    A restricted file is fetched once through the Download gate with an API key
    and read from memory: read in place, every range request would pass the gate
    again and each be recorded as a download (ADR 0057).
    """
    if restricted:
        lines = [
            "import rasterio",
            "import requests",
            "",
            f"url = {_q(url)}",
            "# Restricted: send your GeoRiva API key. The file is fetched once, then read.",
            'response = requests.get(url, headers={"Authorization": "Bearer YOUR_API_KEY"})',
            "response.raise_for_status()",
            "with rasterio.MemoryFile(response.content) as memfile, memfile.open() as src:",
            "    field = src.read(1, masked=True)  # nodata masked",
        ]
    else:
        lines = [
            "import rasterio",
            "",
            f"url = {_q(url)}",
            "# Read over HTTP: only the parts needed are fetched.",
            "with rasterio.open(url) as src:",
            "    field = src.read(1, masked=True)  # nodata masked",
        ]
    if (scale, offset) != (1.0, 0.0):
        lines.append(f"field = field * {scale!r} + {offset!r}  # {source} → {unit}, the unit shown here")
    return "\n".join(lines) + "\n"
