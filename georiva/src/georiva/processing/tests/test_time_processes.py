"""Time and trend processes (ADR 0066 §24): ``filter_season``, ``aggregate_period``, ``rolling_sum`` and
``linear_trend``."""

import dask
import dask.array as da
import numpy as np
import pandas as pd
import xarray as xr
from django.test import SimpleTestCase

from georiva.processing.workflows.climate import linear_trend
from georiva.processing.workflows.time import aggregate_period, filter_season, rolling_sum


def cube(values, times, units="mm"):
    values = np.asarray(values, dtype="float32")
    if values.ndim == 1:
        values = values.reshape(-1, 1, 1)
    return xr.DataArray(
        values,
        dims=("t", "y", "x"),
        coords={"t": pd.DatetimeIndex(times), "y": np.arange(values.shape[1]), "x": np.arange(values.shape[2])},
        attrs={"units": units, "crs": "EPSG:4326"},
    )


def months(start="2001-01-01", count=24):
    return pd.date_range(start, periods=count, freq="MS")


class FilterSeasonTests(SimpleTestCase):
    def test_a_season_keeps_its_three_months_of_every_year(self):
        kept = filter_season(cube(range(24), months()), "DJF")
        self.assertEqual(
            [t.strftime("%Y-%m") for t in kept.indexes["t"]],
            ["2001-01", "2001-02", "2001-12", "2002-01", "2002-02", "2002-12"],
        )

    def test_annual_keeps_every_time_step(self):
        self.assertEqual(filter_season(cube(range(24), months()), "annual").sizes["t"], 24)

    def test_a_list_of_months_is_a_season_too(self):
        kept = filter_season(cube(range(24), months()), [10, 11])
        self.assertEqual(kept.values.ravel().tolist(), [9, 10, 21, 22])

    def test_its_attributes_are_kept(self):
        self.assertEqual(filter_season(cube(range(24), months()), "MAM").attrs["units"], "mm")

    def test_a_season_that_is_none_is_refused(self):
        for season in ("winter", [0], [13], []):
            with self.subTest(season=season), self.assertRaises(ValueError):
                filter_season(cube(range(24), months()), season)

    def test_it_chooses_the_steps_before_reading_any(self):
        read = []

        def field(i):
            read.append(i)
            return np.full((1, 1), float(i), dtype="float32")

        steps = [da.from_delayed(dask.delayed(field)(i), shape=(1, 1), dtype="float32") for i in range(12)]
        lazy = cube(np.zeros((12, 1, 1)), months(count=12)).copy(data=da.stack(steps))
        with dask.config.set(scheduler="synchronous"):
            filter_season(lazy, "JJA").compute()
        self.assertEqual(sorted(read), [5, 6, 7])


class AggregatePeriodTests(SimpleTestCase):
    def test_a_year_is_reduced_to_one_step_at_its_start(self):
        yearly = aggregate_period(cube(range(24), months()), "year", "mean")
        self.assertEqual([t.strftime("%Y-%m-%d") for t in yearly.indexes["t"]], ["2001-01-01", "2002-01-01"])
        self.assertEqual(yearly.values.ravel().tolist(), [5.5, 17.5])

    def test_dekads_and_pentads_are_periods_of_their_month(self):
        days = pd.date_range("2001-06-01", "2001-07-05", freq="D")
        data = cube(np.ones(len(days)), days)
        dekads = aggregate_period(data, "dekad", "sum")
        self.assertEqual(
            [(t.strftime("%m-%d"), v) for t, v in zip(dekads.indexes["t"], dekads.values.ravel(), strict=True)],
            [("06-01", 10.0), ("06-11", 10.0), ("06-21", 10.0), ("07-01", 5.0)],
        )
        pentads = aggregate_period(data, "pentad", "sum")
        self.assertEqual(pentads.sizes["t"], 7)
        self.assertEqual(pentads.values.ravel()[5], 5.0)  # 26–30 June

    def test_a_month_of_days(self):
        days = pd.date_range("2001-01-01", "2001-02-28", freq="D")
        monthly = aggregate_period(cube(np.ones(len(days)), days), "month", "sum")
        self.assertEqual(monthly.values.ravel().tolist(), [31.0, 28.0])

    def test_missing_values_are_left_out_by_the_reducer(self):
        values = np.arange(12, dtype="float32")
        values[3] = np.nan
        yearly = aggregate_period(cube(values, months(count=12)), "year", "mean")
        self.assertAlmostEqual(float(yearly.values.ravel()[0]), (66 - 3) / 11, places=5)

    def test_the_result_keeps_the_dimensions_and_attributes(self):
        yearly = aggregate_period(cube(np.ones((24, 2, 3)), months()), "year", "mean")
        self.assertEqual((yearly.dims, yearly.attrs["units"]), (("t", "y", "x"), "mm"))

    def test_a_period_with_no_value_has_none_whatever_the_reducer(self):
        values = np.ones(24, dtype="float32")
        values[12:] = np.nan
        for reducer in ("mean", "sum", "min", "max"):
            with self.subTest(reducer=reducer):
                yearly = aggregate_period(cube(values, months()), "year", reducer)
                self.assertEqual(float(yearly.values.ravel()[0]), 12.0 if reducer == "sum" else 1.0)
                self.assertTrue(np.isnan(yearly.values.ravel()[1]))

    def test_a_period_or_reducer_it_does_not_know_is_refused(self):
        with self.assertRaises(ValueError):
            aggregate_period(cube(range(24), months()), "fortnight", "mean")
        with self.assertRaises(ValueError):
            aggregate_period(cube(range(24), months()), "year", "median")


class LinearTrendTests(SimpleTestCase):
    def test_the_slope_is_per_year(self):
        years = pd.date_range("2001-01-01", periods=6, freq="YS")
        trend = linear_trend(cube([10, 12, 14, 16, 18, 20], years))
        self.assertAlmostEqual(float(trend.values.ravel()[0]), 2.0, places=4)

    def test_a_monthly_series_is_fitted_against_its_dates(self):
        # One mm more every month is twelve a year.
        trend = linear_trend(cube(np.arange(36), months(count=36)))
        self.assertAlmostEqual(float(trend.values.ravel()[0]), 12.0, delta=0.1)

    def test_a_missing_value_is_left_out_of_the_fit(self):
        years = pd.date_range("2001-01-01", periods=5, freq="YS")
        trend = linear_trend(cube([1, 2, np.nan, 4, 5], years))
        self.assertAlmostEqual(float(trend.values.ravel()[0]), 1.0, places=4)

    def test_a_place_with_fewer_values_than_a_trend_needs_has_none(self):
        years = pd.date_range("2001-01-01", periods=5, freq="YS")
        values = np.full((5, 1, 4), np.nan)
        values[2, 0, 0] = 20.0
        values[:2, 0, 1] = [1, 2]
        values[:3, 0, 2] = [1, 2, 3]
        slopes = linear_trend(cube(values, years)).values[0]
        np.testing.assert_array_equal(np.isnan(slopes), [True, True, False, True])
        self.assertAlmostEqual(float(slopes[2]), 1.0, places=4)
        # Two are enough when asked for, one never is: a point has no slope.
        fewest = linear_trend(cube(values, years), min_count=1).values[0]
        np.testing.assert_array_equal(np.isnan(fewest), [True, False, False, True])

    def test_data_of_too_few_steps_is_refused(self):
        with self.assertRaisesRegex(ValueError, "3 or more .* holds 1"):
            linear_trend(cube([20.0], ["2001-01-01"]))

    def test_the_result_is_one_field_in_a_difference_of_its_inputs_unit(self):
        years = pd.date_range("2001-01-01", periods=3, freq="YS")
        trend = linear_trend(cube(np.ones((3, 2, 2)), years, units="degC"))
        self.assertEqual(
            (trend.dims, trend.attrs["units"], trend.attrs["crs"]), (("y", "x"), "delta_degC", "EPSG:4326")
        )


def dekads(count=5):
    return pd.DatetimeIndex(["2024-05-11", "2024-05-21", "2024-06-01", "2024-06-11", "2024-06-21"][:count])


class RollingSumTests(SimpleTestCase):
    def test_each_step_holds_the_total_of_itself_and_the_steps_before_it(self):
        total = rolling_sum(cube([1, 2, 3, 4, 5], dekads()), 3)
        np.testing.assert_array_equal(total.values.ravel(), [np.nan, np.nan, 6, 9, 12])
        self.assertEqual(list(total.indexes["t"]), list(dekads()))

    def test_a_step_missing_in_a_place_leaves_every_total_it_is_in_missing_there(self):
        values = np.array([[1, 10], [2, 20], [np.nan, 30], [4, 40], [5, 50]], dtype="float32").reshape(5, 1, 2)
        total = rolling_sum(cube(values, dekads()), 2)
        np.testing.assert_array_equal(total.values[:, 0, 0], [np.nan, 3, np.nan, np.nan, 9])
        np.testing.assert_array_equal(total.values[:, 0, 1], [np.nan, 30, 50, 70, 90])

    def test_a_window_reaching_across_a_missing_period_has_no_total(self):
        times = ["2020-01-01", "2020-02-01", "2020-05-01", "2020-06-01", "2020-07-01"]
        monthly = cube([1, 1, 1, 1, 1], times).assign_attrs(time_resolution="monthly")
        np.testing.assert_array_equal(rolling_sum(monthly, 3).values.ravel(), [np.nan, np.nan, np.nan, np.nan, 3])
        np.testing.assert_array_equal(rolling_sum(monthly, 2).values.ravel(), [np.nan, 2, np.nan, 2, 2])

    def test_dekads_follow_one_another_across_a_month_and_a_year(self):
        times = pd.DatetimeIndex(["2023-12-11", "2023-12-21", "2024-01-01", "2024-01-21"])
        total = rolling_sum(cube([1, 2, 3, 4], times).assign_attrs(time_resolution="dekadal"), 2)
        np.testing.assert_array_equal(total.values.ravel(), [np.nan, 3, 5, np.nan])

    def test_periods_aggregated_to_are_the_ones_counted(self):
        days = pd.date_range("2001-01-01", "2001-04-30", freq="D")
        daily = cube(np.ones(len(days)), days).assign_attrs(time_resolution="daily")
        for period, count in (("pentad", 24), ("dekad", 12), ("month", 4), ("year", 1)):
            with self.subTest(period=period):
                total = rolling_sum(aggregate_period(daily, period, "sum"), 2)
                self.assertEqual(int(total.notnull().sum()), count - 1)

    def test_steps_of_no_known_period_are_counted_as_they_come(self):
        total = rolling_sum(cube([1, 1, 1], ["2020-01-01", "2020-02-01", "2020-05-01"]), 2)
        np.testing.assert_array_equal(total.values.ravel(), [np.nan, 2, 2])

    def test_a_dry_spell_totals_exactly_nothing(self):
        total = rolling_sum(cube([0.1, 0.2, 0, 0, 0], dekads()), 3)
        self.assertEqual(total.values.ravel()[-1], 0.0)

    def test_a_window_of_one_step_is_the_data(self):
        np.testing.assert_array_equal(rolling_sum(cube([1, 2, 3], dekads(3)), 1).values.ravel(), [1, 2, 3])

    def test_fewer_steps_than_the_window_total_nothing(self):
        self.assertTrue(np.isnan(rolling_sum(cube([1, 2], dekads(2)), 3).values).all())

    def test_its_attributes_and_dimensions_are_kept(self):
        total = rolling_sum(cube(np.ones((5, 2, 3)), dekads()), 3)
        self.assertEqual((total.dims, total.shape, total.attrs["units"]), (("t", "y", "x"), (5, 2, 3), "mm"))

    def test_a_window_that_is_not_a_count_of_steps_is_refused(self):
        for size in (0, -1, 1.5, True, "3"):
            with self.subTest(size=size), self.assertRaises(ValueError):
                rolling_sum(cube([1, 2, 3], dekads(3)), size)
