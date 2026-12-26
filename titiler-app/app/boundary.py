"""Cropping a map to a boundary, at the moment it is drawn (ADR 0038).

A catalog in ``display`` clip mode stores its data uncropped, so every consumer
but the map gets complete values, and hands this service the outline to crop the
map to. The outline arrives in the tile config as GeoJSON in EPSG:4326, already
simplified; nothing here measures with it.

One question is asked here: which pixels of a picture are inside. A pixel the
outline only crosses is. A click is answered from the mask its tile is drawn
with (:func:`inside_mask`) and never by where its longitude and latitude fall,
or the pixels along the outline would be drawn and yet say "no data" (#1080).
"""

import json
from functools import lru_cache

import numpy as np
from rasterio.features import geometry_mask
from rasterio.transform import from_bounds
from rasterio.warp import transform_geom


@lru_cache(maxsize=64)
def _in_crs(geometry_json: str, crs: str) -> dict:
    """The boundary in the tile's CRS, memoised: a map is hundreds of tiles of one outline."""
    geometry = json.loads(geometry_json)
    if crs == "EPSG:4326":
        return geometry
    return transform_geom("EPSG:4326", crs, geometry)


def _key(geometry: dict) -> str:
    return json.dumps(geometry, sort_keys=True, separators=(",", ":"))


def inside_mask(geometry: dict, bounds, crs, shape: tuple[int, int]) -> np.ndarray:
    """``(height, width)`` booleans, True where a pixel of this tile lies inside the boundary.

    ``bounds`` and ``crs`` are the tile's own, as rio-tiler reports them, so a
    tile in Web Mercator is cropped by the outline projected into it rather than
    by the outline read as if it were already there.
    """
    height, width = shape
    crs_text = crs.to_string() if hasattr(crs, "to_string") else str(crs)
    projected = _in_crs(_key(geometry), crs_text)
    transform = from_bounds(*bounds, width, height)
    # ``geometry_mask`` marks what is *outside* with True unless inverted.
    return geometry_mask([projected], out_shape=shape, transform=transform, invert=True, all_touched=True)


def crop(img, geometry: dict | None):
    """Mask an ``ImageData`` to the boundary, in place, and return it.

    The one place a drawn or encoded image is cropped, so a tile, a preview and an
    encoded texture cannot disagree about where the outline is. With no boundary
    the image is returned untouched.
    """
    if not geometry:
        return img
    inside = inside_mask(geometry, img.bounds, img.crs, (img.height, img.width))
    img.array = np.ma.masked_array(img.array.data, mask=np.ma.getmaskarray(img.array) | ~inside)
    return img
