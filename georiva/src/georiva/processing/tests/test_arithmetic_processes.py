"""openEO's ``subtract`` and ``divide`` on fields, with the unit each result is in (ADR 0066 §2, ADR 0046 §7)."""

import numpy as np
import xarray as xr
from django.test import SimpleTestCase

from georiva.core.unit_utils import Conversion, same_unit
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

    def test_fields_whose_coordinates_differ_by_rounding_are_on_one_grid(self):
        # A product's output is read back a hair from where its input was (#1078, bug 20).
        rounded = field([1, 2], x=(0.5 + 1e-15, 1.5 + 1e-15))
        self.assertNotEqual(rounded["x"].values.tolist(), [0.5, 1.5])
        result = subtract(field([5, 7]), rounded)
        self.assertEqual(result.values.ravel().tolist(), [4.0, 5.0])
        self.assertEqual(result["x"].values.tolist(), [0.5, 1.5])
        self.assertEqual(divide(field([4, 6]), rounded).values.ravel().tolist(), [4.0, 3.0])

    def test_fields_half_a_cell_apart_are_refused(self):
        with self.assertRaisesRegex(ValueError, "not on one grid"):
            subtract(field([5, 7]), field([1, 2], x=(1.0, 2.0)))

    def test_fields_over_different_time_steps_are_refused(self):
        def dated(day):
            return field([5, 7]).expand_dims(t=[np.datetime64(day, "ns")])

        with self.assertRaisesRegex(ValueError, "same steps along t"):
            subtract(dated("2026-01-01"), dated("2026-01-02"))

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

    def test_a_divisor_whose_unit_has_a_factor_keeps_it_whole(self):
        result = divide(field([5, 6], "mm"), field([1, 1], "0.1 mm"))
        self.assertEqual(result.attrs["units"], "mm/(0.1 mm)")
        self.assertEqual(Conversion.between(result.attrs["units"], "dimensionless").scale, 10.0)

    def test_fields_in_different_units_are_a_unit_per_unit(self):
        self.assertEqual(divide(field([5, 6], "mm"), field([1, 1], "d")).attrs["units"], "mm/d")

    def test_a_divisor_of_several_terms_divides_whole(self):
        # "K/kg m-2" reads K/kg, times m-2: the metres divided where they should multiply (#1079).
        for divisor, means in (
            ("kg m-2", "K m2 kg-1"),
            ("m s-1", "K s m-1"),
            ("kg*m**-2", "K m2 kg-1"),
            ("W/m2", "K m2 W-1"),
        ):
            with self.subTest(divisor=divisor):
                units = divide(field([5, 6], "K"), field([1, 1], divisor)).attrs["units"]
                self.assertEqual(units, f"K/({divisor})")
                self.assertTrue(same_unit(units, means), units)
                self.assertTrue(same_unit(divide(1, field([1, 1], divisor)).attrs["units"], f"{means} K-1"))

    def test_a_divisor_already_read_whole_keeps_its_label(self):
        # A published product's output Variable is held to the label it was made with.
        for divisor in ("d", "m2", "m-2", "s**-1", "%", "degC", "(0 - 1)", "Degree true"):
            with self.subTest(divisor=divisor):
                self.assertEqual(divide(field([5, 6], "K"), field([1, 1], divisor)).attrs["units"], f"K/{divisor}")

    def test_a_ratio_read_back_from_an_output_labelled_before_is_in_the_same_unit(self):
        # An output Variable made before keeps "K/kg m-2", and the products reading it read in that.
        ratio = divide(field([6, 8], "K"), field([1, 1], "kg m-2"))
        before = field([2, 4], "K/kg m-2")
        self.assertEqual(subtract(ratio, before).values.ravel().tolist(), [4.0, 4.0])
        self.assertEqual(divide(ratio, before).attrs["units"], "dimensionless")
        with self.assertRaises(ValueError):
            subtract(ratio, field([2, 4], "K/kg"))
        # A factor divided in part too, before (#1078).
        depth = divide(field([6, 8], "mm"), field([1, 1], "0.1 mm"))
        self.assertEqual(subtract(depth, field([2, 4], "mm/0.1 mm")).values.ravel().tolist(), [4.0, 4.0])
