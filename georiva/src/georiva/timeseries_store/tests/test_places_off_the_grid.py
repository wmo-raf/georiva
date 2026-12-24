"""A Timeseries store copied from a projected or a 0..360 grid answers a place as a direct read does (#1077)."""

import os

import rasterio
from django.test import TestCase
from rasterio.transform import from_bounds

from georiva.analysis.timeseries.tests import SIZE, at, grid

from .support import FullZarrCollectionMixin

RUN = at(1, 0)
FAR_SIDE = {"type": "Polygon", "coordinates": [[[-160, -5], [-150, -5], [-150, 5], [-160, 5], [-160, -5]]]}


class PlacesOffTheGridTests(FullZarrCollectionMixin, TestCase):
    def store_over(self, bounds, crs):
        """The store of one closed run whose COGs lie over ``bounds`` of ``crs``."""
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0})
        for asset, base in zip(self.variable.assets.order_by("item__time"), (10.0, 20.0), strict=True):
            place = {"crs": crs, "transform": from_bounds(*bounds, SIZE, SIZE)}
            path = os.path.join(self.tmp, asset.href)
            size = {"width": SIZE, "height": SIZE, "count": 1, "dtype": "float32"}
            with rasterio.open(path, "w", driver="GTiff", **size, **place) as dst:
                dst.write(grid(base), 1)
        self.close_run(RUN)
        self.opened.clear()

    def test_a_place_a_projection_does_not_reach_has_no_value(self):
        self.store_over((-5e6, -5e6, 5e6, 5e6), "+proj=geos +h=35785831 +lon_0=0 +sweep=y +ellps=WGS84")

        self.assertEqual(self.values(self.point(lat=0.5, lon=1)), [("2026-03-01T00", 15.0), ("2026-03-01T06", 25.0)])
        self.assertEqual(self.values(self.point(lat=0.5, lon=-150)), [])
        self.assertEqual(self.values(self.area(geometry=FAR_SIDE)), [])
        self.assertEqual(self.opened, [])

    def test_a_place_west_of_greenwich_is_read(self):
        self.store_over((0, -90, 360, 90), "EPSG:4326")

        # Column 9 holds 324..360: 36 west to Greenwich.
        self.assertEqual(self.values(self.point(lat=0.5, lon=-17)), [("2026-03-01T00", 19.0), ("2026-03-01T06", 29.0)])
        self.assertEqual(self.opened, [])
