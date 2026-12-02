"""A crop keeps every cell its boundary's bbox covers.

The property that matters downstream: crop a raster to a bbox **B**, then read
a bbox **A** inside **B** — the cells read, and their float32 pixel centres,
are exactly the ones reading **A** from the uncropped raster gives. A Forti
publication pins the MD5 of those centres, so a crop that drops an edge cell (or
nudges a centre by one float32 step) refuses every publish after the catalog
starts to clip.
"""

import random
from types import SimpleNamespace

import numpy as np
from django.test import SimpleTestCase
from rasterio.transform import from_bounds

from georiva.geoprocessing.window import cells_under
from georiva.ingestion.clipper import BoundaryClipper


def _clipper(bbox):
    return BoundaryClipper(boundary=SimpleNamespace(bbox=bbox), apply_mask=False)


def _centres(transform, width, height, bbox):
    """The float32 pixel centres a read of ``bbox`` returns, as Forti computes them."""
    col0, row0, cols, rows = cells_under(transform, width, height, bbox)
    origin_x = transform.c + col0 * transform.a
    origin_y = transform.f + row0 * transform.e
    lon = (origin_x + (np.arange(cols) + 0.5) * transform.a).astype("<f4")
    lat = (origin_y + (np.arange(rows) + 0.5) * transform.e).astype("<f4")
    return lon, lat


def _cropped(src_bounds, width, height, bbox):
    """The transform and shape of the stored COG, as ingestion writes it."""
    window = _clipper(bbox).compute_window(src_bounds, width, height)
    return from_bounds(*window["bounds"], window["width"], window["height"]), window["width"], window["height"]


class CropCoversItsBboxTests(SimpleTestCase):
    def test_a_bbox_ending_inside_a_cell_keeps_that_cell(self):
        # 1° cells from 0 to 10. The bbox starts 0.7 into cell 0 and ends 0.5
        # into cell 3: it covers cells 0–3 on both axes.
        window = _clipper((0.7, 0.7, 3.5, 3.5)).compute_window((0.0, 0.0, 10.0, 10.0), 10, 10)

        self.assertEqual((window["x_off"], window["width"]), (0, 4))
        self.assertEqual((window["y_off"], window["height"]), (6, 4))
        self.assertEqual(window["bounds"], (0.0, 0.0, 4.0, 4.0))

    def test_a_bbox_on_cell_edges_keeps_only_the_cells_inside(self):
        window = _clipper((1.0, 1.0, 4.0, 4.0)).compute_window((0.0, 0.0, 10.0, 10.0), 10, 10)

        self.assertEqual((window["x_off"], window["y_off"], window["width"], window["height"]), (1, 6, 3, 3))

    def test_a_bbox_past_the_raster_is_cut_to_it(self):
        window = _clipper((-5.0, -5.0, 3.5, 3.5)).compute_window((0.0, 0.0, 10.0, 10.0), 10, 10)

        self.assertEqual((window["x_off"], window["y_off"], window["width"], window["height"]), (0, 6, 4, 4))

    def test_a_bbox_missing_the_raster_is_refused(self):
        with self.assertRaises(ValueError):
            _clipper((20.0, 20.0, 30.0, 30.0)).compute_window((0.0, 0.0, 10.0, 10.0), 10, 10)

    def test_reading_inside_the_crop_reads_what_the_uncropped_raster_had(self):
        rng = random.Random(20261202)
        for case in range(3000):
            res = rng.choice((0.01, 0.025, 0.03, 0.0625, 0.1, 0.25))
            width, height = rng.randint(200, 900), rng.randint(200, min(900, int(170 / res)))
            west, north = rng.uniform(-30, 40), rng.uniform(-90 + height * res, 90)
            src_bounds = (west, north - height * res, west + width * res, north)
            src = from_bounds(*src_bounds, width, height)

            # B, the boundary's bbox, inside the raster, edges anywhere in a cell.
            b_west = rng.uniform(src_bounds[0], src_bounds[0] + width * res / 2)
            b_east = rng.uniform(b_west + res, src_bounds[2])
            b_south = rng.uniform(src_bounds[1], src_bounds[1] + height * res / 2)
            b_north = rng.uniform(b_south + res, src_bounds[3])
            boundary = (b_west, b_south, b_east, b_north)

            # A, the publication's area: B itself (the incident) or inside it.
            if case % 2:
                area = boundary
            else:
                a_west = rng.uniform(b_west, b_east - res / 2)
                a_south = rng.uniform(b_south, b_north - res / 2)
                area = (a_west, a_south, rng.uniform(a_west, b_east), rng.uniform(a_south, b_north))

            cropped, cropped_width, cropped_height = _cropped(src_bounds, width, height, boundary)
            want_lon, want_lat = _centres(src, width, height, area)
            got_lon, got_lat = _centres(cropped, cropped_width, cropped_height, area)

            with self.subTest(case=case, src_bounds=src_bounds, size=(width, height), boundary=boundary, area=area):
                np.testing.assert_array_equal(got_lon, want_lon)
                np.testing.assert_array_equal(got_lat, want_lat)
