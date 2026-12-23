"""Where a raster is on Earth, from the bounds and CRS of its own grid (#1074).

A raster is stored in its own CRS with its own cell edges, whatever they are: a
global grid whose centres sit on the poles reaches half a cell past them, and a
projected one is in metres. What the catalog records of it is an *extent*, in
longitude and latitude, and only that is wrapped and cut to -180..180 and
-90..90: moving the edges of the raster itself would move its cells.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from functools import lru_cache

from rasterio.crs import CRS
from rasterio.errors import CRSError
from rasterio.warp import transform_bounds

WGS84 = "EPSG:4326"

#: How far past 180, in degrees, a grid's edge is the outer half of its last cell (that of a 10° grid) and
#: is cut off the extent. One reaching farther holds places on both sides of the antimeridian.
_OUTER_HALF_CELL = 5.0


@lru_cache(maxsize=256)
def _parsed(crs: str) -> CRS:
    try:
        return CRS.from_user_input(crs)
    except CRSError:
        raise
    except (ValueError, OverflowError) as exc:
        # rasterio reads the digits of an EPSG code itself, and lets int() complain of `EPSG:4326abc`.
        raise CRSError(f"{crs!r} names no CRS: {exc}") from exc


def is_wgs84(crs) -> bool:
    """Whether coordinates in ``crs`` are longitude and latitude on WGS84. A raster declaring no CRS is taken to be."""
    if not crs:
        return True
    crs = _parsed(str(crs))
    return crs.to_epsg() == 4326 or crs == _parsed("OGC:CRS84")


def is_geographic(crs) -> bool:
    """Whether coordinates in ``crs`` are longitude and latitude, on whatever datum."""
    return not crs or _parsed(str(crs)).is_geographic


def crs_name(crs) -> str:
    """``crs`` as it is recorded: its code where it has one, else its WKT. Raises ``CRSError`` when it is none."""
    return WGS84 if is_wgs84(crs) else _parsed(str(crs)).to_string()


def turned(bounds: Sequence[float], crs=WGS84) -> tuple[float, float, float, float]:
    """``bounds`` of a grid in degrees lying wholly in another turn of the globe (190..200) moved to -180..180,
    both edges alike. Any other grid's are returned as they are."""
    west, south, east, north = map(float, bounds)
    if is_geographic(crs) and east - west < 360 - 1e-6:
        turn = -360 if west + east > 360 else 360 if west + east < -360 else 0
        west, east = west + turn, east + turn
    return west, south, east, north


def wgs84_extent(bounds: Sequence[float], crs=WGS84) -> list[float]:
    """The ``[west, south, east, north]`` in longitude and latitude that a grid with ``bounds`` in ``crs`` covers.

    Within -180..180 and -90..90, west before east. One that crosses the
    antimeridian is on both sides of it, so its extent is every longitude.
    Raises ``ValueError`` when the grid has no place on Earth in ``crs``.
    """
    extent = turned(bounds, crs)
    if is_geographic(crs):
        extent = _within(extent)
    if not is_wgs84(crs):
        west, south, east, north = transform_bounds(_parsed(str(crs)), _parsed(WGS84), *extent)
        if west >= east:
            west, east = -180.0, 180.0
        extent = _within((west, south, east, north))
    return list(extent)


def _within(bounds) -> tuple[float, float, float, float]:
    """``bounds`` in degrees, cut to the globe."""
    west, south, east, north = bounds
    if (
        not all(map(math.isfinite, bounds))
        or max(abs(south), abs(north)) > 90 + _OUTER_HALF_CELL
        or max(abs(west), abs(east)) > 360 + _OUTER_HALF_CELL
    ):
        raise ValueError(f"The raster's bounds {tuple(bounds)} are no longitudes and latitudes, so it cannot be placed")
    if west < -180 - _OUTER_HALF_CELL or east > 180 + _OUTER_HALF_CELL:
        west, east = -180.0, 180.0
    return max(west, -180.0), max(south, -90.0), min(east, 180.0), min(north, 90.0)


def box_in(bbox: Sequence[float], crs) -> tuple[float, float, float, float]:
    """A box in longitude and latitude, as the box around it in ``crs``."""
    if is_wgs84(crs):
        return tuple(bbox)
    box = transform_bounds(_parsed(WGS84), _parsed(str(crs)), *bbox)
    if not all(map(math.isfinite, box)):
        raise ValueError(f"The box {tuple(bbox)} has no place in {crs_name(crs)}")
    return box
