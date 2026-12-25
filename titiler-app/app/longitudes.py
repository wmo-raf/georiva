"""A map kept on longitudes 0..360, read as one from 180 west (#1077).

Every address a client asks for — a tile, a point, an area — is in -180..180, so on a grid from 0
to 360 everything west of Greenwich would be off its edge. Such a raster is handed to the reader
as a view of itself with its columns in order from 180 west: a GDAL VRT, which copies nothing and
still reads a remote file by range and from its overviews.

Django lays the same grids out by the same rule (``georiva.formats.grid.recentred``, through
``core/values/longitudes.py``), and the two must answer the same place alike. A grid the rule
cannot lay out — a regional one across the 180 line — is read as it is stored, on both sides.
"""

import contextlib
import uuid
from collections.abc import Iterator
from functools import lru_cache
from xml.etree import ElementTree

import numpy as np
import rasterio
from rasterio._err import CPLE_BaseError
from rasterio.crs import CRS
from rasterio.shutil import copy, delete
from rasterio.warp import transform

#: How far, in cells, a column may sit from an even spacing. Django's ``SPACING_TOLERANCE_CELLS``.
SPACING_TOLERANCE_CELLS = 0.1

#: Places all over the globe, and how far, in degrees, a CRS may put them from where WGS84 does and still be the same
#: longitudes and latitudes: another datum moves them some hundred metres, a weather model's sphere up to 0.2 degrees.
_ANYWHERE_LONS, _ANYWHERE_LATS = (0.0, 120.0, -120.0, 20.0), (0.0, 50.0, -50.0, 60.0)
_SAME_PLACE = 0.5


def is_lon_lat(crs: CRS) -> bool:
    """Whether coordinates in ``crs`` are longitudes from Greenwich and latitudes, in degrees (#1080).

    "Geographic" says less: longitudes counted from Paris, in grads, and those of a rotated pole are geographic
    too, and lie elsewhere. Django decides by the same rule (``georiva.geoprocessing.placement.is_lon_lat``).
    """
    return _is_lon_lat(crs.to_wkt())


@lru_cache(maxsize=256)
def _is_lon_lat(wkt: str) -> bool:
    crs = CRS.from_wkt(wkt)
    if not crs.is_geographic:
        return False
    try:
        placed = transform(crs, CRS.from_epsg(4326), _ANYWHERE_LONS, _ANYWHERE_LATS)
    except CPLE_BaseError:  # no way from one to the other is known: nothing says they differ
        return True
    moved = (*zip(placed[0], _ANYWHERE_LONS, strict=True), *zip(placed[1], _ANYWHERE_LATS, strict=True))
    return all(min(abs(a - b), 360 - abs(a - b)) < _SAME_PLACE for a, b in moved)


def recentred(longitudes: np.ndarray) -> tuple[np.ndarray, float] | None:
    """How cells centred on ``longitudes``, west to east, are laid out from 180 west: the stored
    column in each place, and the longitude the first is centred on. None where they stay as they are."""
    cell = (longitudes[-1] - longitudes[0]) / (len(longitudes) - 1) if len(longitudes) > 1 else 0.0
    rounding = cell * 1e-3
    past = min(cell, 1.0)
    if longitudes[-1] <= 180 + rounding or longitudes[0] < -180 - past or longitudes[-1] > 360 + past:
        return None
    # A global grid that repeats its first column loses the repeat.
    columns = np.flatnonzero(~np.isclose(longitudes, longitudes[0] + 360, rtol=0, atol=max(rounding, 1e-9)))
    kept = longitudes[columns]
    western = kept >= 180 - rounding
    if not western.all() and kept[-1] - kept[0] < 360 - 1.5 * cell:
        # Regional, on both sides of 180: its own 180 column could go to either.
        western = kept > 180 + rounding
    placed = np.where(western, kept - 360, kept)
    order = np.argsort(placed, kind="stable")
    placed = placed[order]
    if len(placed) > 2:
        even = np.linspace(placed[0], placed[-1], len(placed))
        if np.abs(placed - even).max() > SPACING_TOLERANCE_CELLS * (placed[-1] - placed[0]) / (len(placed) - 1):
            return None
    return columns[order], float(placed[0])


@contextlib.contextmanager
def from_180_west(dataset) -> Iterator:
    """``(view, moved)``: ``dataset`` as it is to be read, or None where that is as it is, and whether its
    columns are laid out from 180 west there. One that does not say its CRS is in latitudes and longitudes,
    as Django takes it to be."""
    grid = dataset.transform
    unsaid = dataset.crs is None
    if (not unsaid and not is_lon_lat(dataset.crs)) or grid.a <= 0 or grid.b or grid.d:
        yield None, False
        return
    layout = recentred(grid.c + (np.arange(dataset.width) + 0.5) * grid.a)
    if layout is None and not unsaid:
        yield None, False
        return
    columns, first = layout or (np.arange(dataset.width), grid.c + grid.a / 2)
    with rasterio.open(_view(dataset, columns, first - grid.a / 2)) as view:
        yield view, layout is not None


def _view(dataset, columns: np.ndarray, west: float) -> str:
    """The VRT of ``dataset``'s ``columns``, from ``west``: everything else it says of itself — its
    gaps, scale, offset and mask — is as GDAL describes it."""
    described = f"/vsimem/{uuid.uuid4().hex}.vrt"
    copy(dataset, described, driver="VRT")
    try:
        with rasterio.open(described) as whole:
            document = ElementTree.fromstring(whole.tags(ns="xml:VRT")["xml:VRT"])
    finally:
        delete(described, driver="VRT")

    grid = dataset.transform
    document.set("rasterXSize", str(len(columns)))
    if dataset.crs is None:
        ElementTree.SubElement(document, "SRS", dataAxisToSRSAxisMapping="2,1").text = "EPSG:4326"
    document.find("GeoTransform").text = ", ".join(repr(float(n)) for n in (west, grid.a, 0, grid.f, 0, grid.e))
    for name in document.iter("SourceFilename"):
        name.set("shared", "0")  # no other request's view of the same file is read through
        # A raster itself held in memory is named from beside the VRT, which had a place there and now has none.
        if name.get("relativeToVRT") == "1":
            name.set("relativeToVRT", "0")
            name.text = f"/vsimem/{name.text}"
    # Neighbouring columns are read together: two pieces, where the grid goes round the globe.
    pieces = np.split(np.arange(len(columns)), np.flatnonzero(np.diff(columns) != 1) + 1)
    # The bands, and the mask they may share.
    for band in document.iter("VRTRasterBand"):
        for source in [child for child in band if child.find("SrcRect") is not None]:
            place = list(band).index(source)
            band.remove(source)
            for piece in reversed(pieces):
                part = ElementTree.fromstring(ElementTree.tostring(source))
                part.find("SrcRect").set("xOff", str(columns[piece[0]]))
                part.find("DstRect").set("xOff", str(piece[0]))
                for rect in ("SrcRect", "DstRect"):
                    part.find(rect).set("xSize", str(len(piece)))
                band.insert(place, part)
    if factors := dataset.overviews(1):
        # Said to have them, the view is read from the file's own for a small picture.
        ElementTree.SubElement(document, "OverviewList", resampling="nearest").text = " ".join(map(str, factors))
    return ElementTree.tostring(document, encoding="unicode")
