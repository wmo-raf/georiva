"""``slot_normal``: the mean of each place over one calendar slot of a baseline (ADR 0066 §17)."""

from pathlib import Path

import dask
import dask.array as da
import numpy as np
import pandas as pd
import xarray as xr
from django.test import SimpleTestCase

from georiva.processing.workflows.climate import slot_normal

REFERENCE = np.load(Path(__file__).parent / "fixtures" / "chirps_reference.npz")
DEKAD_17 = {"resolution": "dekad", "index": 17}


def cube(series, times, units="mm"):
    return xr.DataArray(
        series,
        dims=("t", "y", "x"),
        coords={"t": pd.DatetimeIndex(times), "y": np.arange(series.shape[1]), "x": np.arange(series.shape[2])},
        attrs={"units": units, "time_statistic": "sum"},
    )


def reference_cube():
    """30 years of 11–20 June (dekad 17) and, between them, 1–10 June (dekad 16) at ten times the rain."""
    series = REFERENCE["series"]
    june_1 = [t.replace("-06-11", "-06-01") for t in REFERENCE["series_time"]]
    times = [*REFERENCE["series_time"], *june_1]
    return cube(np.concatenate([series, series * 10]), times).sortby("t")


class SlotNormalTests(SimpleTestCase):
    def test_it_matches_the_old_climatology_recipe(self):
        normal = slot_normal(reference_cube(), DEKAD_17, min_count=1)
        np.testing.assert_allclose(normal.values, REFERENCE["normal"], rtol=1e-6, equal_nan=True)

    def test_a_place_with_fewer_years_than_min_count_has_no_normal(self):
        # Cell (1, 2) is missing one year in four: 22 years of 30.
        normal = slot_normal(reference_cube(), DEKAD_17, min_count=25)
        expected = REFERENCE["normal"].copy()
        expected[1, 2] = np.nan
        np.testing.assert_allclose(normal.values, expected, rtol=1e-6, equal_nan=True)
        self.assertFalse(np.isnan(slot_normal(reference_cube(), DEKAD_17, min_count=22).values[1, 2]))

    def test_a_place_never_observed_has_no_normal_and_one_always_dry_has_zero(self):
        normal = slot_normal(reference_cube(), DEKAD_17, min_count=1)
        self.assertTrue(np.isnan(normal.values[5, 6]))
        self.assertEqual(normal.values[0, 0], 0.0)

    def test_the_result_is_one_field_in_its_inputs_unit(self):
        normal = slot_normal(reference_cube(), DEKAD_17)
        self.assertEqual((normal.dims, normal.attrs["units"]), (("y", "x"), "mm"))

    def test_it_selects_the_slots_time_steps_before_reading_any(self):
        read = []

        def field(i):
            read.append(i)
            return np.full((2, 2), float(i), dtype="float32")

        times = pd.date_range("1991-06-01", periods=9, freq="10D")  # dekads 16 to 24 (and on)
        steps = [da.from_delayed(dask.delayed(field)(i), shape=(2, 2), dtype="float32") for i in range(9)]
        lazy = cube(da.stack(steps), times)

        with dask.config.set(scheduler="synchronous"):
            normal = slot_normal(lazy, {"resolution": "dekad", "index": 17}).compute()

        self.assertEqual(read, [1])
        self.assertEqual(normal.values[0, 0], 1.0)

    def test_a_slot_with_no_time_steps_has_no_normal(self):
        normal = slot_normal(reference_cube(), {"resolution": "month", "index": 1})
        self.assertTrue(np.isnan(normal.values).all())

    def test_a_month_and_a_pentad_are_slots_too(self):
        times = ["2001-02-26", "2001-02-28", "2002-02-27", "2002-03-01"]
        data = cube(np.arange(4, dtype="float32").reshape(4, 1, 1) + 1, times)
        self.assertEqual(slot_normal(data, {"resolution": "pentad", "index": 12}).values[0, 0], 2.0)
        self.assertEqual(slot_normal(data, {"resolution": "month", "index": 3}).values[0, 0], 4.0)

    def test_a_value_that_is_no_slot_is_refused(self):
        with self.assertRaises(ValueError):
            slot_normal(reference_cube(), {"resolution": "week", "index": 3})
