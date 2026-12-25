"""Areas above or below a level: a field contoured, then the polygons cleaned (ADR 0066 §20)."""

import math
import unittest

import numpy as np
from shapely.geometry import MultiPolygon, box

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

    def test_cells_equal_to_the_level_are_in_the_area(self):
        """Whole numbers (alert classes) whose highest is the level: an area at class 3, not nothing."""
        classes = np.full((20, 20), 1.0, dtype="float32")
        classes[5:10, 5:10] = 3.0
        shape = areas.contour(classes, X, Y, 3, "above")
        self.assertEqual(len(shape.geoms), 1)
        # Five cells a side, drawn through the centres of the outer ones: four cells a side.
        self.assertAlmostEqual(shape.area, (4 * STEP) ** 2, places=5)
        self.assertEqual(areas.extremes_inside(classes, X, Y, shape), (3.0, 3.0))
        below = areas.contour(-classes, X, Y, -3, "below")
        self.assertAlmostEqual(below.symmetric_difference(shape).area, 0.0, places=9)

    def test_cells_equal_to_the_level_beside_higher_ones_are_in_the_area(self):
        classes = np.full((20, 20), 1.0, dtype="float32")
        classes[5:10, 5:10] = 3.0
        classes[5:10, 10:12] = 4.0
        shape = areas.contour(classes, X, Y, 3, "above")
        self.assertAlmostEqual(shape.bounds[0], X[5], places=5)
        self.assertGreater(shape.bounds[2], X[11])

    def test_a_field_all_at_the_level_is_all_in_the_area(self):
        for value in (3.0, 0.0):
            shape = areas.contour(np.full((20, 20), value, dtype="float32"), X, Y, value, "above")
            self.assertAlmostEqual(shape.area, 1.0, delta=0.15)

    def test_a_level_a_32_bit_value_rounds_below_is_still_reached(self):
        # float32(0.7) is 0.699999988.
        shape = areas.contour(np.full((20, 20), 0.7, dtype="float32"), X, Y, 0.7, "above")
        self.assertAlmostEqual(shape.area, 1.0, delta=0.15)


class WholeCellsTests(unittest.TestCase):
    """Alert classes and counts: the area is the cells themselves, not a line between their centres (#1097)."""

    def classes(self, *blocks, rest=2.0, value=3.0):
        field = np.full((20, 20), rest, dtype="float32")
        for rows, cols in blocks:
            field[rows, cols] = value
        return field

    def assertCells(self, shape, count):
        self.assertAlmostEqual(shape.area / STEP**2, count, places=6)
        self.assertTrue(shape.is_valid)

    def test_cells_at_the_level_have_the_area_of_their_cells_in_both_directions(self):
        for name, block, count in (
            ("a single cell", (7, 7), 1),
            ("a row one cell wide", (7, slice(3, 9)), 6),
            ("a 3 by 3 block", (slice(5, 8), slice(5, 8)), 9),
        ):
            field = self.classes(block)
            with self.subTest(name):
                self.assertCells(areas.whole_cells(field, X, Y, 3, "above"), count)
                self.assertCells(areas.whole_cells(-field, X, Y, -3, "below"), count)

    def test_a_cell_lies_around_its_centre_whichever_way_up_the_grid_is(self):
        field = self.classes((2, 4))
        expected = (X[4] - STEP / 2, Y[2] - STEP / 2, X[4] + STEP / 2, Y[2] + STEP / 2)
        for shape in (areas.whole_cells(field, X, Y, 3), areas.whole_cells(field[::-1], X, Y[::-1], 3)):
            np.testing.assert_allclose(shape.bounds, expected, atol=1e-9)

    def test_missing_cells_are_outside_in_both_directions(self):
        field = self.classes((slice(5, 8), slice(5, 8)))
        field[6, 6] = field[0, 0] = np.nan
        shape = areas.whole_cells(field, X, Y, 3, "above")
        self.assertCells(shape, 8)
        self.assertEqual(len(shape.geoms[0].interiors), 1)
        self.assertCells(areas.whole_cells(field, X, Y, 3, "below"), 398)

    def test_cells_at_the_grids_edge_are_whole(self):
        shape = areas.whole_cells(self.classes((slice(None), slice(None))), X, Y, 3)
        self.assertCells(shape, 400)
        np.testing.assert_allclose(shape.bounds, (30.0, 0.0, 31.0, 1.0), atol=1e-9)
        self.assertCells(areas.whole_cells(self.classes((0, 0), (19, 19)), X, Y, 3), 2)

    def test_cells_touching_only_at_a_corner_are_valid_polygons(self):
        self.assertCells(areas.whole_cells(self.classes((5, 5), (6, 6)), X, Y, 3), 2)
        # A ring whose hole reaches its outside at a corner only.
        ring = self.classes((slice(5, 8), slice(5, 8)))
        ring[6, 6] = ring[5, 5] = 2.0
        self.assertCells(areas.whole_cells(ring, X, Y, 3), 7)

    def test_an_area_inside_the_hole_of_another_is_one_too(self):
        field = self.classes((slice(3, 10), slice(3, 10)))
        field[4:9, 4:9] = 2.0
        field[6, 6] = 3.0
        self.assertCells(areas.whole_cells(field, X, Y, 3), 49 - 25 + 1)

    def test_no_cell_at_the_level_is_no_polygon(self):
        self.assertTrue(areas.whole_cells(self.classes(), X, Y, 3).is_empty)
        self.assertTrue(areas.whole_cells(np.full((20, 20), np.nan), X, Y, 3).is_empty)

    def test_a_count_just_under_the_level_is_outside_however_large_the_others(self):
        field = self.classes((5, 5), rest=0.0, value=2_000_000.0)
        field[10, 10], field[12, 12] = 99.0, 100.0
        self.assertCells(areas.whole_cells(field, X, Y, 100), 2)

    def test_a_level_a_32_bit_value_rounds_below_is_still_reached(self):
        self.assertCells(areas.whole_cells(self.classes((5, 5), rest=0.0, value=0.7), X, Y, 0.7), 1)

    def test_a_direction_is_above_or_below(self):
        with self.assertRaisesRegex(ValueError, "above or below"):
            areas.whole_cells(self.classes(), X, Y, 3, "over")

    def test_a_clean_up_with_every_size_at_0_keeps_exactly_the_cells(self):
        field = self.classes((slice(5, 8), slice(5, 8)), (15, 15))
        field[6, 6] = np.nan
        self.assertCells(areas.clean(areas.whole_cells(field, X, Y, 3)), 9)

    def test_cleaned_single_cells_and_corners_keep_their_area(self):
        """What a product's clean-up does by default: gaps of two cells closed, half a cell simplified."""
        alone = areas.whole_cells(self.classes((5, 5)), X, Y, 3)
        cleaned = areas.clean(alone, close=2 * STEP, simplify=STEP / 2)
        self.assertAlmostEqual(cleaned.area / STEP**2, 1, delta=0.02)
        corner = areas.whole_cells(self.classes((5, 5), (6, 6)), X, Y, 3)
        untouched = areas.clean(corner)
        self.assertCells(untouched, 2)
        joined = areas.clean(corner, close=2 * STEP, simplify=STEP / 2)
        self.assertTrue(joined.is_valid)
        self.assertEqual(len(joined.geoms), 1)
        self.assertGreaterEqual(joined.area / STEP**2, 1.95)


class CleanTests(unittest.TestCase):
    def test_only_gaps_narrower_than_the_width_given_are_closed(self):
        for gap, parts in ((9, 1), (15, 2), (19, 2)):
            apart = MultiPolygon(
                [
                    box(30.0, 0.0, 30.0 + areas.degrees(50), areas.degrees(50)),
                    box(30.0 + areas.degrees(50 + gap), 0.0, 30.0 + areas.degrees(100 + gap), areas.degrees(50)),
                ]
            )
            with self.subTest(gap=gap):
                self.assertEqual(len(areas.clean(apart, close=areas.degrees(10)).geoms), parts)

    def test_two_close_blobs_merge(self):
        field = np.maximum(disc(30.33, 0.5, 0.25), disc(30.67, 0.5, 0.25))
        apart = areas.contour(field, X, Y, 50.0, "above")
        self.assertEqual(len(apart.geoms), 2)
        merged = areas.clean(apart, close=0.2)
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
