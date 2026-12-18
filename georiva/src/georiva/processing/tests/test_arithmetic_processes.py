"""openEO's ``subtract`` and ``divide`` on fields, with the unit each result is in (ADR 0066 §2, ADR 0046 §7)."""

import numpy as np
import xarray as xr
from django.test import SimpleTestCase

from georiva.processing.workflows.standard import divide, subtract


def field(values, units="mm", x=(0.5, 1.5)):
    return xr.DataArray(
        np.asarray(values, dtype="float32").reshape(1, -1),
        dims=("y", "x"),
        coords={"y": [0.5], "x": list(x)},
        attrs={"units": units, "crs": "EPSG:4326"},
    )


class SubtractTests(SimpleTestCase):
    def test_a_difference_of_two_fields_is_in_the_difference_unit(self):
        result = subtract(field([5, 7], "degC"), field([1, 2], "degC"))
        self.assertEqual(result.values.ravel().tolist(), [4.0, 5.0])
        self.assertEqual((result.attrs["units"], result.attrs["crs"]), ("delta_degC", "EPSG:4326"))

    def test_fields_in_different_units_are_refused(self):
        with self.assertRaises(ValueError):
            subtract(field([5, 7], "mm"), field([1, 2], "m"))

    def test_fields_on_different_grids_are_refused(self):
        with self.assertRaises(ValueError):
            subtract(field([5, 7]), field([1, 2], x=(10.5, 11.5)))

    def test_a_number_off_a_field_keeps_its_unit(self):
        self.assertEqual(subtract(field([5, 7]), 1).attrs["units"], "mm")

    def test_two_numbers(self):
        self.assertEqual(subtract(5, 2), 3)


class DivideTests(SimpleTestCase):
    def test_a_ratio_of_fields_in_one_unit_has_none(self):
        result = divide(field([5, 6]), field([2, 3]))
        self.assertEqual(result.values.ravel().tolist(), [2.5, 2.0])
        self.assertEqual(result.attrs["units"], "dimensionless")

    def test_a_division_by_zero_is_no_value(self):
        # A raster holds no infinity: nothing to draw, nothing to average.
        result = divide(field([5, 0]), field([0, 0]))
        self.assertTrue(np.isnan(result.values).all())

    def test_a_field_by_a_number_keeps_its_unit(self):
        self.assertEqual(divide(field([5, 6]), 2).attrs["units"], "mm")

    def test_fields_in_different_units_are_a_unit_per_unit(self):
        self.assertEqual(divide(field([5, 6], "mm"), field([1, 1], "d")).attrs["units"], "mm/d")
