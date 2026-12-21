import unittest
from unittest import mock

import numpy as np
import rasterio.mask
from affine import Affine
from rasterio.io import MemoryFile
from rasterio.transform import from_bounds
from rasterio.warp import transform_bounds
from shapely.geometry import shape

from georiva.geoprocessing import zonal
from georiva.geoprocessing.zonal import reproject_geometry, zonal_stats_from_array


def _square(x0, y0, x1, y1):
    return {
        "type": "Polygon",
        "coordinates": [[[x0, y0], [x1, y0], [x1, y1], [x0, y1], [x0, y0]]],
    }


class ZonalStatsFromArrayTests(unittest.TestCase):
    def setUp(self):
        # 4x4 grid over bbox (0,0,4,4), pixel size 1, values 0..15.
        self.data = np.arange(16, dtype="float32").reshape(4, 4)
        self.transform = from_bounds(0, 0, 4, 4, 4, 4)
        self.crs = "EPSG:4326"

    def test_full_extent_aggregates_all_pixels(self):
        rows = zonal_stats_from_array(self.data, self.transform, self.crs, [("all", _square(0, 0, 4, 4))])
        self.assertEqual(len(rows), 1)
        r = rows[0]
        self.assertEqual(r["key"], "all")
        self.assertEqual(r["count"], 16)
        self.assertAlmostEqual(r["min"], 0.0)
        self.assertAlmostEqual(r["max"], 15.0)
        self.assertAlmostEqual(r["sum"], 120.0)

    def test_partial_geometry_counts_fewer_pixels(self):
        # Bottom-left quadrant only.
        rows = zonal_stats_from_array(self.data, self.transform, self.crs, [("q", _square(0, 0, 2, 2))])
        self.assertLess(rows[0]["count"], 16)
        self.assertGreater(rows[0]["count"], 0)

    def test_none_geometry_returns_empty_stats(self):
        rows = zonal_stats_from_array(self.data, self.transform, self.crs, [("none", None)])
        self.assertIsNone(rows[0]["mean"])
        self.assertIsNone(rows[0]["count"])
        self.assertEqual(rows[0]["key"], "none")

    def test_non_intersecting_geometry_returns_empty_stats(self):
        rows = zonal_stats_from_array(self.data, self.transform, self.crs, [("far", _square(100, 100, 101, 101))])
        self.assertIsNone(rows[0]["mean"])

    def test_empty_geometries_returns_empty_list(self):
        self.assertEqual(zonal_stats_from_array(self.data, self.transform, self.crs, []), [])

    def test_nan_pixels_excluded(self):
        data = self.data.copy()
        data[0, 0] = np.nan
        rows = zonal_stats_from_array(data, self.transform, self.crs, [("all", _square(0, 0, 4, 4))])
        self.assertEqual(rows[0]["count"], 15)

    def test_a_shapely_geometry_gives_what_its_geojson_does(self):
        geom = _square(0, 0, 3, 2)
        as_json, as_shapely = zonal_stats_from_array(
            self.data, self.transform, self.crs, [("g", geom), ("g", shape(geom))]
        )
        self.assertEqual(as_json, as_shapely)


class SmallerThanACellTests(unittest.TestCase):
    """A geometry holding no cell's centre has the value of the one cell it lies in, and a count of 0 (#985)."""

    def setUp(self):
        # Cell size 1 over (0,0,4,4), values 0..15 from the top left; centres at .5.
        self.data = np.arange(16, dtype="float32").reshape(4, 4)

    def stats(self, geom, *, transform=None, crs="EPSG:4326"):
        (row,) = zonal_stats_from_array(self.data, transform or from_bounds(0, 0, 4, 4, 4, 4), crs, [("g", geom)])
        row.pop("key")
        return row

    def assert_value_of_one_cell(self, row, value):
        self.assertEqual(row, {"mean": value, "min": value, "max": value, "sum": None, "std": None, "count": 0})

    def test_it_has_the_value_of_the_cell_it_lies_in(self):
        self.assert_value_of_one_cell(self.stats(_square(2.1, 2.1, 2.3, 2.3)), 6.0)

    def test_the_cell_is_that_of_a_point_inside_it(self):
        # A "C" whose centroid is in the cell to its right.
        c_shape = [[0.9, 1.1], [1.9, 1.1], [1.9, 1.2], [0.95, 1.2], [0.95, 1.8], [1.9, 1.8], [1.9, 1.9], [0.9, 1.9]]
        self.assert_value_of_one_cell(self.stats({"type": "Polygon", "coordinates": [[*c_shape, c_shape[0]]]}), 8.0)

    def test_on_a_projected_grid(self):
        to_metres = from_bounds(*transform_bounds("EPSG:4326", "EPSG:3857", 0, 0, 4, 4), 4, 4)
        row = self.stats(_square(2.1, 2.1, 2.3, 2.3), transform=to_metres, crs="EPSG:3857")
        self.assert_value_of_one_cell(row, 6.0)

    def test_it_has_no_value_where_its_cell_has_none(self):
        self.data[1, 2] = np.nan
        self.assertEqual(self.stats(_square(2.1, 2.1, 2.3, 2.3)), dict(zonal.EMPTY_STATS))

    def test_it_has_no_value_just_off_the_grid(self):
        self.assertEqual(self.stats(_square(4.1, 2.1, 4.3, 2.3)), dict(zonal.EMPTY_STATS))
        self.assertEqual(self.stats(_square(-0.3, 2.1, -0.1, 2.3)), dict(zonal.EMPTY_STATS))

    def test_one_holding_only_empty_cells_borrows_from_no_other(self):
        self.data[1, 1:3] = np.nan
        self.assertEqual(self.stats(_square(1.1, 2.1, 2.9, 2.9)), dict(zonal.EMPTY_STATS))


def _whole_grid_stats(data, transform, crs, geom):
    """The statistics as they were computed before #981: the whole grid masked by each geometry."""
    height, width = data.shape
    profile = dict(driver="GTiff", height=height, width=width, count=1, dtype="float32", nodata=np.nan)
    with MemoryFile() as memfile:
        with memfile.open(crs=crs, transform=transform, **profile) as dst:
            dst.write(data, 1)
        with memfile.open() as src:
            masked, _ = rasterio.mask.mask(src, [reproject_geometry(geom, crs)], crop=False, nodata=np.nan)
    valid = masked[0][np.isfinite(masked[0])]
    if not len(valid):
        return dict.fromkeys(("mean", "min", "max", "sum", "std", "count"))
    return {
        "mean": float(valid.mean()),
        "min": float(valid.min()),
        "max": float(valid.max()),
        "sum": float(valid.sum()),
        "std": float(valid.std()),
        "count": len(valid),
    }


class CroppingChangesNoStatisticTests(unittest.TestCase):
    """Masking only the window a geometry covers gives what masking the whole grid gave (#981)."""

    # No slanted edge passes exactly through a cell's centre: such a cell may fall
    # either side by rounding, whichever way it is masked.
    BOUNDS = (30.0, -5.0, 42.0, 5.0)
    GEOMETRIES = {
        "inside": {"type": "Polygon", "coordinates": [[[33.12, -2.23], [37.41, -1.34], [35.27, 3.71], [33.12, -2.23]]]},
        "across a corner": _square(28.0, 3.3, 31.7, 8.0),
        "across the right edge": _square(40.4, -1.2, 50.0, 1.9),
        "wider than the grid": _square(0.0, -40.0, 80.0, 40.0),
        "on cell edges": _square(32.0, -3.0, 34.0, -1.0),
        "with a hole": {
            "type": "Polygon",
            "coordinates": [_square(33, -3, 39, 3)["coordinates"][0], _square(35, -1, 37, 1)["coordinates"][0]],
        },
        "in two parts": {
            "type": "MultiPolygon",
            "coordinates": [_square(30.5, -4.5, 32, -3)["coordinates"], _square(39, 2, 41, 4)["coordinates"]],
        },
        "outside": _square(100, 50, 101, 51),
    }

    def setUp(self):
        self.data = np.random.default_rng(0).normal(280, 15, (100, 120)).astype("float32")
        self.data[20:35, 40:70] = np.nan

    def assert_unchanged(self, transform, crs):
        rows = zonal_stats_from_array(self.data, transform, crs, self.GEOMETRIES.items())
        for row in rows:
            name = row.pop("key")
            expected = _whole_grid_stats(self.data, transform, crs, self.GEOMETRIES[name])
            with self.subTest(name):
                self.assertEqual(row, expected)
        return dict(zip(self.GEOMETRIES, rows, strict=True))

    def test_on_a_geographic_grid(self):
        rows = self.assert_unchanged(from_bounds(*self.BOUNDS, 120, 100), "EPSG:4326")
        self.assertGreater(rows["inside"]["count"], 0)
        self.assertIsNone(rows["outside"]["count"])

    def test_worked_through_in_blocks(self):
        with mock.patch.object(zonal, "_CELLS_PER_BLOCK", 500):
            self.assert_unchanged(from_bounds(*self.BOUNDS, 120, 100), "EPSG:4326")

    def test_on_a_projected_grid(self):
        bounds = transform_bounds("EPSG:4326", "EPSG:3857", *self.BOUNDS)
        rows = self.assert_unchanged(from_bounds(*bounds, 120, 100), "EPSG:3857")
        self.assertGreater(rows["inside"]["count"], 0)

    def test_on_a_south_up_grid(self):
        self.assert_unchanged(Affine(0.1, 0, 30.0, 0, 0.1, -5.0), "EPSG:4326")


if __name__ == "__main__":
    unittest.main()
