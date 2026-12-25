from app.logging_config import configure_logging

configure_logging()

import logging
import math
from contextlib import asynccontextmanager

import numpy as np
from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request, Response
from fastapi.responses import JSONResponse
from rasterio.errors import RasterioIOError
from rasterio.warp import transform
from rio_tiler.constants import WGS84_CRS
from rio_tiler.errors import TileOutsideBounds
from rio_tiler.models import ImageData
from rio_tiler.utils import get_vrt_transform
from starlette.middleware.cors import CORSMiddleware
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from app import curve, warm
from app.boundary import crop
from app.config import TTL_ROOT_PATH
from app.dependencies import (
    SemanticColorMap,
    SemanticPathParams,
    SemanticRescale,
    SemanticTileConfig,
    parse_iso_datetime,
    resolve_source,
    resolve_tile_config,
)
from app.longitudes import is_lon_lat
from app.middleware import PreviewCacheMiddleware, RequestLoggingMiddleware
from app.outside import outside_the_data
from app.reader import ResilientReader, is_not_found
from app.served import ServedTilerFactory, conversion, served
from app.store import StoreError
from app.wmts import rest_router as wmts_rest_router
from app.wmts import router as wmts_router

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# TilerFactory
# ---------------------------------------------------------------------------

#: Every tile route opens with the organisation. This service has no way to work
#: one out — it is dialled through nginx on whatever host the portal runs on and
#: reads storage directly — so Django, which does know, puts it in the path and
#: the segment is carried through to the storage key and the palette cache key
#: unchanged. No tenancy decision is taken here.
TILE_ROUTE_PREFIX = "/{org_slug}/{catalog_slug}/{collection_slug}/{variable_slug}"

cog = ServedTilerFactory(
    reader=ResilientReader,
    path_dependency=SemanticPathParams,
    colormap_dependency=SemanticColorMap,
    process_dependency=SemanticRescale,
    router_prefix=TILE_ROUTE_PREFIX,
)

# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Each worker starts opening its Upstream stores as it comes up, in the
    background, and is ready for every other tile at once (#684). It keeps
    listening for stores published while it runs until it stops (#706)."""
    warm.start()
    yield
    warm.stop()


app = FastAPI(title="GeoRiva Tile Server", root_path=TTL_ROOT_PATH, lifespan=lifespan)

app.add_middleware(PreviewCacheMiddleware)
app.add_middleware(RequestLoggingMiddleware)
app.add_middleware(ProxyHeadersMiddleware, trusted_hosts="*")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


#: No cache may hold on to a storage failure. GDAL's own copy of one is dropped
#: by the reader before a request ever reaches this handler (#400); this says
#: the same thing to nginx and to the browser, so that a request made a second
#: after the COG lands is answered from storage rather than from a record of
#: the moment before it existed.
_NEVER_CACHED = {"Cache-Control": "no-store"}


@app.get("/healthz", include_in_schema=False)
async def healthz():
    """Answered by a worker, so the container's healthcheck sees a dead or
    hung one (#699). Touches no storage, Redis or Django, and is ``async`` so it
    asks the event loop rather than queueing behind sync tile handlers."""
    return JSONResponse({"status": "ok"}, headers=_NEVER_CACHED)


@app.exception_handler(RasterioIOError)
async def rasterio_io_error_handler(request: Request, exc: RasterioIOError) -> JSONResponse:
    msg = str(exc)
    if is_not_found(exc):
        logger.warning("COG not found: %s", request.url)
        return JSONResponse(
            status_code=404,
            # A step with no row is resolved to our storage whatever the collection is read
            # from, so the words name the time asked for, never a file (#685).
            content={
                "detail": "No data for this time — check that time (and reftime, for a run) name one the "
                "collection has."
            },
            headers=_NEVER_CACHED,
        )
    logger.error("RasterioIOError: %s | path: %s", msg, request.url)
    return JSONResponse(
        status_code=502,
        content={"detail": f"Storage read error: {msg}"},
        headers=_NEVER_CACHED,
    )


@app.exception_handler(StoreError)
async def store_error_handler(request: Request, exc: StoreError) -> JSONResponse:
    """A read from an Upstream store that failed (ADR 0044 §9): its own status
    and words, never a blank tile, and like a storage failure never cached."""
    logger.warning("Store read failed (%d): %s | path: %s", exc.status_code, exc.detail, request.url)
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail}, headers=_NEVER_CACHED)


app.add_exception_handler(TileOutsideBounds, outside_the_data)

app.include_router(
    cog.router,
    prefix=TILE_ROUTE_PREFIX,
)

#: The KVP WMTS endpoint, `/{org}/wmts` — two segments, so it can never be
#: read as the four-segment tile grammar above. Like every other route here
#: the org is carried, never resolved (ADR 0013).
app.include_router(wmts_router)

#: RESTful GetFeatureInfo (#379), on the same prefix the tiles are on: the
#: identify address is the tile address with the clicked pixel appended, which
#: is why it mounts here rather than under the KVP endpoint. Two segments
#: deeper than the deepest route the factory registers, so it shadows none of
#: them, and the auth gate scopes it by the four segments it already reads.
app.include_router(wmts_rest_router, prefix=TILE_ROUTE_PREFIX)


# ---------------------------------------------------------------------------
# Encoded texture (ADR 0021)
# ---------------------------------------------------------------------------


#: The longest side of a texture where none is asked for, and the longest one that is made larger than its raster.
TEXTURE_CAP = 4096


def _whole_extent(src: ResilientReader, max_size: int) -> ImageData:
    """The raster's whole extent as a picture its reader lays over longitude and latitude.

    A raster in any other coordinates (``is_lon_lat``) is drawn on a grid of longitude and latitude
    over the extent its Item records (#1074): its own rows and columns follow
    neither, so a map placing them by that extent would misplace them.
    """
    if is_lon_lat(src.crs):
        return src.preview(max_size=max_size)
    west, south, east, north = src.get_geographic_bounds(WGS84_CRS)
    if west >= east:  # on both sides of the antimeridian
        west, east = -180.0, 180.0
    size = {"max_size": max_size}
    if east - west >= 360 - 1e-6:
        size = _size_round_the_globe(src, (west, south, east, north), max_size)
    return src.part((west, south, east, north), bounds_crs=WGS84_CRS, dst_crs=WGS84_CRS, **size)


def _size_round_the_globe(src: ResilientReader, bounds, max_size: int) -> dict:
    """The size of a texture of every longitude whose pixels are no larger than the raster's cells (#1080).

    GDAL sizes a warp by the raster's own rows and columns, and a regional one across the antimeridian, or
    over a pole, has too few of them to go round the globe. The cell measured is the one at its middle.
    """
    _, width, height = get_vrt_transform(src.dataset, bounds, dst_crs=WGS84_CRS)
    column, row, grid = src.width / 2, src.height / 2, src.dataset.transform
    corners = grid @ (column, row), grid @ (column + 1, row), grid @ (column, row + 1)
    lons, lats = transform(src.crs, WGS84_CRS, *zip(*corners, strict=True))
    if all(map(math.isfinite, (*lons, *lats))):
        cell = min(_arc(lons[0], lats[0], lons[n], lats[n]) for n in (1, 2))
        width = max(width, math.ceil((bounds[2] - bounds[0]) / cell))
        height = max(height, math.ceil((bounds[3] - bounds[1]) / cell))
    # Nothing else bounds it: other sizes are held to the raster's own rows and columns, whatever is asked for.
    fits = min(1.0, min(max_size, TEXTURE_CAP) / max(width, height))
    return {"width": max(1, round(width * fits)), "height": max(1, round(height * fits))}


def _arc(lon: float, lat: float, other_lon: float, other_lat: float) -> float:
    """How far apart two places are, in degrees along the ground."""
    lat, other_lat, turn = map(math.radians, (lat, other_lat, other_lon - lon))
    half = math.sin((other_lat - lat) / 2) ** 2 + math.cos(lat) * math.cos(other_lat) * math.sin(turn / 2) ** 2
    return math.degrees(2 * math.asin(math.sqrt(half)))


@app.get(TILE_ROUTE_PREFIX + "/encoded-preview.png")
def encoded_preview(
    src_path=Depends(SemanticPathParams),
    tile_config: dict = Depends(SemanticTileConfig),
    max_size: int = Query(TEXTURE_CAP, ge=1, description="Cap on the longest image side (native grid if smaller)"),
    v: str | None = Query(
        None,
        description=("Render-config and data version token; the answer is cacheable only when it names what was drawn"),
    ),
) -> Response:
    """The whole extent as one value-encoded texture: pixel = encode(value), vmin→vmax onto 0→255.

    Never colormapped — this is the machine texture the browser colours code by
    code from the same colour table this service colours tiles with, and
    decodes over ``X-Image-Unscale`` through the curve ``X-Image-Curve`` names
    (``linear``, ``sqrt`` or ``log``, #787) for a readout. The range comes from the
    same always-current tile config the tile routes resolve per request, so
    there is no encode-time state to go stale (ADR 0021). ``v`` names that config
    and the data drawn, and ``PreviewCacheMiddleware`` lets the answer be kept only
    where both are what was drawn.
    """
    with ResilientReader(src_path) as src:
        img = _whole_extent(src, max_size)

    # A catalog that crops its maps to a boundary (ADR 0038) crops the texture
    # the same way: masked pixels render with alpha 0, which is how a layer
    # already says "no data here" and what keeps hover readouts blank outside it.
    crop(img, tile_config.get("boundary"))
    # Encoded over the raw range (ADR 0046 §14): the pixels are the same whatever
    # unit the variable is served in. The header names the served range, which
    # unscales them straight into served values (§15).
    curve.encode(img, tile_config)
    unscale = f"{served(tile_config['vmin'], tile_config)},{served(tile_config['vmax'], tile_config)}"

    return Response(
        img.render(img_format="PNG"),
        media_type="image/png",
        headers={
            "X-Image-Unscale": unscale,
            "X-Image-Curve": curve.curve_of(tile_config),
            "X-Image-Bounds": ",".join(str(b) for b in img.bounds) if img.bounds else "",
        },
    )


# ---------------------------------------------------------------------------
# Two-band vector texture (#593)
# ---------------------------------------------------------------------------


@app.get("/{org_slug}/{catalog_slug}/{collection_slug}/vector-preview.png")
def vector_preview(
    org_slug: str = Path(...),
    catalog_slug: str = Path(...),
    collection_slug: str = Path(...),
    u_variable: str = Query(..., description="Slug of the eastward (u) component"),
    v_variable: str = Query(..., description="Slug of the northward (v) component"),
    time: str = Query(..., description="Valid time in ISO 8601 UTC (e.g. 2026-03-23T12:00:00Z)"),
    reftime: str | None = Query(None, description="Forecast reference time in ISO 8601 UTC"),
    max_size: int = Query(TEXTURE_CAP, ge=1, description="Cap on the longest image side (native grid if smaller)"),
    v: str | None = Query(None, description="Render-config and data version tokens of u, a dot, those of v"),
) -> Response:
    """A u/v pair as one texture: R = u, G = v, B = 0, alpha = both components valid.

    Both bands are rescaled over one range, the union of the two variables'
    current ranges, so ``atan2(v, u)`` of the decoded pixel is the direction
    in the source data; per-band ranges would bend every angle off the axes.
    Like ``encoded-preview.png`` this is derived per request and never stored
    (ADR 0021), and kept under its ``v`` by the same rule; the
    collection-scoped address is gated by nginx like every other tile route.
    """
    time_dt = parse_iso_datetime(time, "time")
    reftime_dt = parse_iso_datetime(reftime, "reftime") if reftime else None

    if u_variable == v_variable:
        raise HTTPException(status_code=422, detail="u_variable and v_variable must name two different variables.")

    configs, images = [], []
    for variable in (u_variable, v_variable):
        configs.append(resolve_tile_config(org_slug, catalog_slug, collection_slug, variable))
        src_path = resolve_source(org_slug, catalog_slug, collection_slug, variable, time_dt, reftime_dt)
        with ResilientReader(src_path) as src:
            images.append(_whole_extent(src, max_size))
    u_img, v_img = images

    if u_img.array.shape != v_img.array.shape or tuple(u_img.bounds) != tuple(v_img.bounds) or u_img.crs != v_img.crs:
        raise HTTPException(
            status_code=422,
            detail="The u and v components are on different grids — a vector texture needs one shared grid.",
        )

    ends = [(c.get("vmin"), c.get("vmax")) for c in configs]
    if any(a is None or b is None for a, b in ends):
        raise HTTPException(status_code=422, detail="Both components need a configured value range.")
    lo = min(a for a, _ in ends)
    hi = max(b for _, b in ends)
    if not lo < hi:
        raise HTTPException(status_code=422, detail="The shared value range is empty.")

    bands = []
    for img in (u_img, v_img):
        img.rescale(in_range=((lo, hi),))
        bands.append(img.array[0])
    zero = np.ma.masked_array(np.zeros_like(bands[0].data), mask=False)
    mask = np.ma.getmaskarray(bands[0]) | np.ma.getmaskarray(bands[1])
    array = np.ma.masked_array(
        np.ma.stack([bands[0], bands[1], zero]).data,
        mask=np.broadcast_to(mask, (3, *mask.shape)),
    )
    out = ImageData(array, assets=u_img.assets, crs=u_img.crs, bounds=u_img.bounds)
    # Same crop as every other output (ADR 0038); the catalog is one, so u's config speaks for both.
    crop(out, configs[0].get("boundary"))

    # The shared range is raw; it is named served only when both components
    # are served by one conversion, as a vector's two components always are.
    if conversion(configs[0]) == conversion(configs[1]):
        unscale = f"{served(lo, configs[0])},{served(hi, configs[0])}"
    else:
        unscale = f"{lo},{hi}"
    return Response(
        out.render(img_format="PNG"),
        media_type="image/png",
        headers={
            "X-Image-Unscale": unscale,
            "X-Image-Bounds": ",".join(str(b) for b in out.bounds) if out.bounds else "",
        },
    )
