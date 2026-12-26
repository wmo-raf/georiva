"""Which CRSs hold longitudes and latitudes as they are, and where a grid in any other is (#1080)."""

import unittest

from rasterio.warp import transform_bounds

from georiva.geoprocessing.placement import geometry_within_poles, is_lon_lat, wgs84_extent

ROTATED = "+proj=ob_tran +o_proj=longlat +o_lon_p=0 +o_lat_p={} +lon_0={} +to_meter=0.0174532925199433"

#: The tile server decides by its own copy: the same list is in ``titiler-app/tests/test_projected_rasters.py``.
KINDS = {
    "EPSG:4326": True,
    "OGC:CRS84": True,
    "EPSG:4210": True,  # Arc 1960: another datum, some 300 m off
    "+proj=longlat +R=6371229 +no_defs": True,  # a weather model's sphere
    "+proj=longlat +a=6371229 +b=6371229 +towgs84=0,0,0 +no_defs": True,
    "EPSG:4811": False,  # Voirol 1875 (Paris), in grads
    "EPSG:4813": False,  # Batavia (Jakarta)
    ROTATED.format(40, 20): False,
    ROTATED.format(90, 0): True,  # not turned after all, as CORDEX Africa writes its grid
    "EPSG:3857": False,
}


class LonLatTests(unittest.TestCase):
    def test_what_counts_as_longitude_and_latitude(self):
        for crs, plain in KINDS.items():
            with self.subTest(crs):
                self.assertIs(is_lon_lat(crs), plain)

    def test_a_grid_that_declares_nothing_is_in_them(self):
        self.assertTrue(is_lon_lat(""))
        self.assertTrue(is_lon_lat(None))

    def test_the_extent_of_a_grid_measured_from_paris(self):
        # Past 200 grads, a half turn: cut as if they were degrees, it would lose its east.
        bounds = (180.0, 20.0, 195.0, 42.0)

        extent = wgs84_extent(bounds, "EPSG:4811")

        for said, true in zip(extent, transform_bounds("EPSG:4811", "EPSG:4326", *bounds), strict=True):
            self.assertAlmostEqual(said, true, places=6)


class GeometryWithinPolesTests(unittest.TestCase):
    """A geometry somebody else states, cut at the poles as their extent is (#1084)."""

    def test_every_position_of_any_geometry_is_cut_and_nothing_else_changes(self):
        for stated, cut in (
            ([[[0, -90.125], [360, 90.125], [0, -90.125]]], [[[0, -90.0], [360, 90.0], [0, -90.0]]]),
            ([[[[0, 1], [2, 91, 500], [0, 1]]]], [[[[0, 1], [2, 90.0, 500], [0, 1]]]]),
            ([12, 90.5], [12, 90.0]),
            ([], []),
        ):
            with self.subTest(stated):
                part = {"type": "Any", "coordinates": stated}
                self.assertEqual(geometry_within_poles(part), {"type": "Any", "coordinates": cut})
                several = {"type": "GeometryCollection", "geometries": [part]}
                self.assertEqual(geometry_within_poles(several)["geometries"][0]["coordinates"], cut)

    def test_one_that_cannot_be_read_or_is_in_no_degrees_is_refused(self):
        for geometry in (
            {},
            {"type": "Point", "coordinates": None},
            {"type": "Point", "coordinates": [1]},
            {"type": "Point", "coordinates": ["1", "2"]},
            {"type": "LineString", "coordinates": [[1, 2], 3]},
            {"type": "Point", "coordinates": [500000.0, 9000000.0]},
            {"type": "GeometryCollection", "geometries": [None]},
        ):
            with self.subTest(geometry), self.assertRaises(ValueError):
                geometry_within_poles(geometry)
