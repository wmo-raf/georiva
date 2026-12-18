"""Areas above or below a level: a field contoured, then the polygons cleaned (ADR 0066 §20)."""

import math
import unittest

import numpy as np
from shapely.geometry import box

from georiva.geoprocessing import areas

#: A 1° grid of 0.05° cells, cell centres from 30.025 to 30.975 east and 0.975 to 0.025 north.
STEP = 0.05
X = 30.0 + STEP * (np.arange(20) + 0.5)
Y = 1.0 - STEP * (np.arange(20) + 0.5)
XX, YY = np.meshgrid(X, Y)


def disc(cx, cy, radius, peak=100.0):
    """A field falling off from ``peak`` at ``(cx, cy)`` to 0 at ``radius`` (degrees) and beyond."""
    distance = np.hypot(XX - cx, YY - cy)
    return np.clip(peak * (1 - distance / radius), 0, None).astype("float32")


class ContourTests(unittest.TestCase):
    def test_a_disc_gives_one_roughly_round_polygon(self):
        field = disc(30.5, 0.5, 0.4)
        shape = areas.contour(field, X, Y, 50.0, "above")
        self.assertEqual(len(shape.geoms), 1)
        polygon = shape.geoms[0]
        # The level is half way down: a circle of radius 0.2°, drawn along the field, not cell by cell.
        self.assertAlmostEqual(polygon.area, math.pi * 0.2**2, delta=0.1 * math.pi * 0.2**2)
        roundness = 4 * math.pi * polygon.area / polygon.length**2
        self.assertGreater(roundness, 0.95)
        self.assertTrue(polygon.is_valid)

    def test_nothing_above_the_level_is_no_polygon(self):
        self.assertTrue(areas.contour(disc(30.5, 0.5, 0.4, peak=20.0), X, Y, 50.0, "above").is_empty)

    def test_missing_values_are_outside(self):
        field = np.full((20, 20), 80.0, dtype="float32")
        field[:, 10:] = np.nan
        shape = areas.contour(field, X, Y, 50.0, "above")
        self.assertLess(shape.bounds[2], 30.55)
        self.assertGreater(shape.area, 0)

    def test_an_area_reaching_the_edge_is_closed_along_it(self):
        field = np.full((20, 20), 80.0, dtype="float32")
        shape = areas.contour(field, X, Y, 50.0, "above")
        self.assertEqual(len(shape.geoms), 1)
        self.assertAlmostEqual(shape.area, 1.0, delta=0.15)

    def test_below_mirrors_above(self):
        bump = disc(30.4, 0.6, 0.3)
        above = areas.contour(bump, X, Y, 40.0, "above")
        below = areas.contour(-bump, X, Y, -40.0, "below")
        self.assertFalse(above.is_empty)
        self.assertAlmostEqual(above.symmetric_difference(below).area, 0.0, places=9)

    def test_a_ring_keeps_its_hole(self):
        distance = np.hypot(XX - 30.5, YY - 0.5)
        ring = np.where((distance > 0.15) & (distance < 0.4), 100.0, 0.0).astype("float32")
        shape = areas.contour(ring, X, Y, 50.0, "above")
        self.assertEqual(len(shape.geoms), 1)
        self.assertEqual(len(shape.geoms[0].interiors), 1)


class CleanTests(unittest.TestCase):
    def test_two_close_blobs_merge(self):
        field = np.maximum(disc(30.33, 0.5, 0.25), disc(30.67, 0.5, 0.25))
        apart = areas.contour(field, X, Y, 50.0, "above")
        self.assertEqual(len(apart.geoms), 2)
        merged = areas.clean(apart, close=0.1)
        self.assertEqual(len(merged.geoms), 1)

    def test_a_speck_disappears(self):
        field = np.maximum(disc(30.3, 0.5, 0.3), disc(30.825, 0.225, 0.06))
        shape = areas.contour(field, X, Y, 50.0, "above")
        self.assertEqual(len(shape.geoms), 2)
        cleaned = areas.clean(shape, min_area_km2=100.0)
        self.assertEqual(len(cleaned.geoms), 1)
        self.assertLess(cleaned.geoms[0].centroid.x, 30.5)

    def test_a_ring_has_no_hole_when_holes_are_off(self):
        distance = np.hypot(XX - 30.5, YY - 0.5)
        ring = np.where((distance > 0.15) & (distance < 0.4), 100.0, 0.0).astype("float32")
        cleaned = areas.clean(areas.contour(ring, X, Y, 50.0, "above"), holes=False)
        self.assertEqual(len(cleaned.geoms), 1)
        self.assertEqual(len(cleaned.geoms[0].interiors), 0)

    def test_simplifying_keeps_fewer_points_and_a_valid_shape(self):
        shape = areas.contour(disc(30.5, 0.5, 0.4), X, Y, 50.0, "above")
        simpler = areas.clean(shape, simplify=0.02)
        self.assertLess(len(simpler.geoms[0].exterior.coords), len(shape.geoms[0].exterior.coords))
        self.assertTrue(simpler.is_valid)

    def test_clipped_to_a_boundary(self):
        shape = areas.contour(disc(30.5, 0.5, 0.4), X, Y, 50.0, "above")
        clipped = areas.clean(shape, clip=box(30.0, 0.0, 30.5, 1.0))
        self.assertLessEqual(clipped.bounds[2], 30.5 + 1e-9)
        self.assertAlmostEqual(clipped.area, shape.area / 2, delta=0.02 * shape.area)

    def test_nothing_left_is_an_empty_multipolygon(self):
        shape = areas.contour(disc(30.5, 0.5, 0.1), X, Y, 50.0, "above")
        self.assertTrue(areas.clean(shape, min_area_km2=10_000.0).is_empty)


class MeasureTests(unittest.TestCase):
    def test_the_area_of_one_degree_at_the_equator(self):
        # 111.32 km a side, a little less north-south on the ellipsoid; on the sphere ~12,364 km².
        self.assertAlmostEqual(areas.area_km2(box(30.0, 0.0, 31.0, 1.0)), 12_364, delta=60)

    def test_a_hole_is_not_area(self):
        outer = box(30.0, 0.0, 31.0, 1.0)
        holed = outer.difference(box(30.25, 0.25, 30.75, 0.75))
        self.assertAlmostEqual(areas.area_km2(holed), areas.area_km2(outer) * 0.75, delta=20)

    def test_the_largest_and_smallest_value_inside(self):
        field = disc(30.5, 0.5, 0.4)
        shape = areas.contour(field, X, Y, 50.0, "above")
        largest, smallest = areas.extremes_inside(field, X, Y, shape)
        self.assertEqual(largest, float(field.max()))
        self.assertGreaterEqual(smallest, 50.0)

    def test_nothing_inside_has_no_extremes(self):
        nothing = areas.contour(np.zeros((20, 20)), X, Y, 1.0, "above")
        self.assertEqual(areas.extremes_inside(disc(30.5, 0.5, 0.4), X, Y, nothing), (None, None))
