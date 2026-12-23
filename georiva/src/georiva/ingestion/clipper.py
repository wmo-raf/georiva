import logging

import numpy as np
import shapely
from adminboundarymanager.models import AdminBoundary
from rasterio.features import geometry_mask
from rasterio.transform import from_bounds
from shapely.geometry import mapping

from georiva.geoprocessing.placement import box_in, is_wgs84
from georiva.geoprocessing.window import cells_under
from georiva.geoprocessing.zonal import reproject_geometry

logger = logging.getLogger(__name__)


class BoundaryClipper:
    """
    Handles spatial clipping using AdminBoundary geometry.

    Uses bbox for efficient windowed extraction,
    optionally applies precise geometry mask.
    """

    def __init__(self, boundary: "AdminBoundary" = None, apply_mask: bool = True):
        """
        Args:
            boundary: AdminBoundary instance with PostGIS geometry
            apply_mask: Whether to apply precise geometry mask (vs bbox only)
        """
        self.boundary = boundary
        self.apply_mask = apply_mask
        self._shapely_geom = None
        self._mask_cache: dict = {}
        self._logger = logging.getLogger("georiva.ingestion.clipper")

    @property
    def is_active(self) -> bool:
        return self.boundary is not None

    @property
    def bbox(self) -> tuple[float, float, float, float] | None:
        """Get bounding box [west, south, east, north]."""
        if not self.boundary:
            return None
        return tuple(self.boundary.bbox)

    @property
    def shapely_geom(self):
        """Convert PostGIS geometry to Shapely for masking."""
        if self._shapely_geom is None and self.boundary:
            from shapely import wkt

            self._shapely_geom = wkt.loads(self.boundary.geom.wkt)
        return self._shapely_geom

    def compute_window(
        self,
        src_bounds: tuple[float, float, float, float],
        src_width: int,
        src_height: int,
        crs: str = "EPSG:4326",
    ) -> dict | None:
        """
        Compute pixel window for clipped extraction.

        Args:
            src_bounds: Source data bounds [west, south, east, north], in ``crs``
            src_width: Source raster width in pixels
            src_height: Source raster height in pixels
            crs: The source's CRS; the boundary, in longitude and latitude, is
                taken into it

        Returns:
            dict with x_off, y_off, width, height, bounds
            or None if no clipping needed
        """
        if not self.bbox:
            return None

        src_west, src_south, src_east, src_north = src_bounds

        # The cells the bbox covers, by the rule every read of an area uses
        # (geoprocessing.window): a crop that keeps fewer cells than a read
        # inside it expects moves that read's point list.
        transform = from_bounds(*src_bounds, src_width, src_height)
        x_off, y_off, win_width, win_height = cells_under(transform, src_width, src_height, box_in(self.bbox, crs))
        if win_width == 0 or win_height == 0:
            raise ValueError(f"Boundary bbox {self.bbox} does not intersect source bounds {src_bounds}")

        # The window's bounds on the source's own grid, cell edges counted from
        # the source's origin with the source's cell size, so the stored COG's
        # cell centres are the source's.
        res_x = (src_east - src_west) / src_width
        res_y = (src_north - src_south) / src_height
        exact_west = src_west + x_off * res_x
        exact_north = src_north - y_off * res_y
        exact_east = src_west + (x_off + win_width) * res_x
        exact_south = src_north - (y_off + win_height) * res_y

        self._logger.debug(f"Clip window: ({x_off}, {y_off}) {win_width}x{win_height} from {src_width}x{src_height}")

        return {
            "x_off": x_off,
            "y_off": y_off,
            "width": win_width,
            "height": win_height,
            "bounds": (exact_west, exact_south, exact_east, exact_north),
            "resolution": (res_x, res_y),
        }

    def create_mask(
        self,
        bounds: tuple[float, float, float, float],
        width: int,
        height: int,
        crs: str = "EPSG:4326",
    ) -> np.ndarray:
        """
        Create a boolean mask from the boundary geometry.

        Args:
            bounds: Data bounds [west, south, east, north], in ``crs``
            width: Raster width
            height: Raster height
            crs: The raster's CRS

        Returns:
            Boolean array where True = inside boundary
        """
        if not self.shapely_geom:
            return np.ones((height, width), dtype=bool)

        cache_key = (tuple(bounds), width, height, crs)

        if cache_key not in self._mask_cache:
            transform = from_bounds(*bounds, width, height)

            # geometry_mask returns True where geometry is NOT
            # So we invert to get True where geometry IS
            self._mask_cache[cache_key] = ~geometry_mask(
                [self._geometry_in(crs)], out_shape=(height, width), transform=transform, invert=False
            )

            self._logger.debug("Mask computed and cached for bounds=%s size=%dx%d", bounds, width, height)

        return self._mask_cache[cache_key]

    def _geometry_in(self, crs: str):
        """The boundary in ``crs``, its long edges bent as the projection bends them."""
        if is_wgs84(crs):
            return self.shapely_geom
        return reproject_geometry(mapping(shapely.segmentize(self.shapely_geom, 0.1)), crs)

    def apply_geometry_mask(
        self,
        data: np.ndarray,
        bounds: tuple[float, float, float, float],
        nodata: float = np.nan,
        crs: str = "EPSG:4326",
    ) -> np.ndarray:
        """
        Mask data to boundary geometry.

        Args:
            data: 2D array to mask, or a 3D one (bands first), masked band by band
            bounds: Data bounds, in ``crs``
            nodata: Value to use outside geometry
            crs: The data's CRS

        Returns:
            Masked array (copy)
        """
        if not self.apply_mask or not self.shapely_geom:
            return data

        height, width = data.shape[-2:]
        mask = self.create_mask(bounds, width, height, crs)

        result = data.copy()
        result[..., ~mask] = nodata

        return result
