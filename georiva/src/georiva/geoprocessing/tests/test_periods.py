"""Periods of a time resolution: the window a lookback reads, and the windows a period is in (ADR 0066 §9)."""

import unittest
from datetime import UTC, datetime, timedelta

from georiva.geoprocessing import periods


def utc(*parts):
    return datetime(*parts, tzinfo=UTC)


class WindowTests(unittest.TestCase):
    def test_three_dekads_end_with_the_one_a_moment_is_in(self):
        self.assertEqual(
            periods.window(utc(2024, 6, 11), 3, "dekadal"),
            [
                (utc(2024, 5, 21), utc(2024, 6, 1)),
                (utc(2024, 6, 1), utc(2024, 6, 11)),
                (utc(2024, 6, 11), utc(2024, 6, 21)),
            ],
        )

    def test_a_window_reaches_back_into_the_year_before(self):
        self.assertEqual(
            [start for start, _ in periods.window(utc(2024, 1, 6), 3, "pentadal")],
            [utc(2023, 12, 26), utc(2024, 1, 1), utc(2024, 1, 6)],
        )
        self.assertEqual(periods.window(utc(2024, 1, 1), 2, "dekadal")[0], (utc(2023, 12, 21), utc(2024, 1, 1)))

    def test_months_and_years(self):
        self.assertEqual(
            periods.window(utc(2024, 3, 1), 2, "monthly"),
            [(utc(2024, 2, 1), utc(2024, 3, 1)), (utc(2024, 3, 1), utc(2024, 4, 1))],
        )
        self.assertEqual(periods.window(utc(2024, 1, 1), 2, "annual")[0], (utc(2023, 1, 1), utc(2024, 1, 1)))

    def test_a_step_of_hours_or_days_counts_back_from_the_moment(self):
        self.assertEqual(
            periods.window(utc(2024, 3, 1, 6), 3, "6hourly"),
            [
                (utc(2024, 2, 29, 18), utc(2024, 3, 1, 0)),
                (utc(2024, 3, 1, 0), utc(2024, 3, 1, 6)),
                (utc(2024, 3, 1, 6), utc(2024, 3, 1, 12)),
            ],
        )
        self.assertEqual(periods.window(utc(2024, 3, 1), 1, "daily"), [(utc(2024, 3, 1), utc(2024, 3, 2))])

    def test_the_windows_a_period_is_in_are_those_of_the_periods_after_it(self):
        self.assertEqual(
            [start for start, _ in periods.following(utc(2024, 12, 21), 3, "dekadal")],
            [utc(2024, 12, 21), utc(2025, 1, 1), utc(2025, 1, 11)],
        )
        self.assertEqual(
            periods.following(utc(2024, 3, 1), 2, "daily"),
            [(utc(2024, 3, 1), utc(2024, 3, 2)), (utc(2024, 3, 2), utc(2024, 3, 3))],
        )

    def test_a_resolution_without_a_fixed_period_has_no_window(self):
        for resolution in ("", "seasonal", "sub_seasonal", "climatology", "sub_hourly"):
            with self.subTest(resolution=resolution):
                self.assertFalse(periods.steppable(resolution))
                with self.assertRaises(ValueError):
                    periods.window(utc(2024, 1, 1), 2, resolution)
        self.assertTrue(periods.steppable("dekadal"))

    def test_a_window_counts_one_period_or_more(self):
        with self.assertRaises(ValueError):
            periods.window(utc(2024, 1, 1), 0, "daily")

    def test_a_naive_moment_is_utc(self):
        self.assertEqual(periods.window(datetime(2024, 6, 15), 1, "dekadal")[0][0], utc(2024, 6, 11))
        self.assertEqual(periods.window(utc(2024, 6, 15), 1, "dekadal")[0][1] - utc(2024, 6, 11), timedelta(days=10))
