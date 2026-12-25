"""A tile the data does not reach (#1080).

A map of a regional layer is panned past it all the time, so such a tile is
answered with an empty picture and not an error: Leaflet, MapLibre and
OpenLayers draw it as they draw any other, where a 404 is logged by the browser
for every tile and a 204 is an image some of them cannot read.
"""

from functools import lru_cache

import morecantile
import numpy as np
from fastapi import Request, Response
from rio_tiler.errors import TileOutsideBounds
from rio_tiler.models import ImageData
from titiler.core.resources.enums import ImageType


@lru_cache(maxsize=32)
def _empty_picture(size: int, image_type: ImageType) -> bytes:
    nothing = np.ma.masked_all((3, size, size), dtype="uint8")
    nothing.data[:] = 0
    return ImageData(nothing).render(img_format=image_type.driver, **image_type.profile)


async def outside_the_data(request: Request, exc: TileOutsideBounds) -> Response:
    """An empty tile of the size and format asked for.

    Only the tile routes raise this, and only for a tile their grid has:
    ``served.tile_on_the_grid`` refused any other. ``no-cache``, because
    corrected data may cover the place.
    """
    matrix = morecantile.tms.get(request.path_params["tileMatrixSetId"]).matrix(int(request.path_params["z"]))
    query = request.query_params
    size = int(query.get("tilesize") or matrix.tileWidth) + int(2 * float(query.get("buffer") or 0))
    image_type = ImageType(request.path_params.get("format") or "png")
    return Response(
        _empty_picture(size, image_type),
        media_type=image_type.mediatype,
        headers={"Cache-Control": "no-cache"},
    )
