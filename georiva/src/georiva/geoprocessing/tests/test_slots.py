"""Calendar slots: a period's place in its year, whatever the year (ADR 0066 §17)."""

import unittest
from datetime import UTC, datetime

import numpy as np
import pandas as pd

from georiva.geoprocessing import slots


class IndexTests(unittest.TestCase):
    def test_a_dekad_is_days_1_to_10_11_to_20_and_21_to_the_end(self):
        days = [datetime(2024, 6, d) for d in (1, 10, 11, 20, 21, 30)]
        self.assertEqual([slots.index(d, "dekad") for d in days], [16, 16, 17, 17, 18, 18])

    def test_the_last_pentad_of_a_month_takes_its_days_26_to_the_end(self):
        days = [datetime(2024, 1, 1), datetime(2024, 1, 6), datetime(2024, 1, 26), datetime(2024, 1, 31)]
        self.assertEqual([slots.index(d, "pentad") for d in days], [1, 2, 6, 6])
        self.assertEqual(slots.index(datetime(2024, 12, 31), "pentad"), 72)

    def test_a_month_is_its_number(self):
        self.assertEqual(slots.index(datetime(2024, 11, 3), "month"), 11)

    def test_a_slot_within_its_month(self):
        self.assertEqual([slots.within_month(datetime(2024, 2, d), "dekad") for d in (1, 11, 29)], [1, 2, 3])
        self.assertEqual([slots.within_month(datetime(2024, 3, d), "pentad") for d in (5, 6, 31)], [1, 2, 6])

    def test_many_times_at_once(self):
        times = pd.DatetimeIndex(["1991-06-11", "1992-06-15", "1992-07-01"])
        np.testing.assert_array_equal(slots.indices(times, "dekad"), [17, 17, 19])

    def test_an_unknown_resolution_is_refused(self):
        with self.assertRaises(ValueError):
            slots.index(datetime(2024, 1, 1), "week")


class StartTests(unittest.TestCase):
    def test_a_slot_starts_on_its_first_day_in_the_year_given(self):
        self.assertEqual(slots.start({"resolution": "dekad", "index": 17}, 1991), datetime(1991, 6, 11, tzinfo=UTC))
        self.assertEqual(slots.start({"resolution": "pentad", "index": 12}, 2000), datetime(2000, 2, 26, tzinfo=UTC))
        self.assertEqual(slots.start({"resolution": "month", "index": 12}, 1981), datetime(1981, 12, 1, tzinfo=UTC))

    def test_every_slot_of_a_year_starts_where_its_index_says(self):
        for resolution, count in slots.COUNTS.items():
            for i in range(1, count + 1):
                slot = {"resolution": resolution, "index": i}
                self.assertEqual(slots.index(slots.start(slot, 1991), resolution), i)

    def test_a_slot_outside_its_year_is_refused(self):
        for slot in ({"resolution": "dekad", "index": 37}, {"resolution": "month", "index": 0}, {"index": 3}, 3):
            with self.assertRaises(ValueError, msg=slot):
                slots.parse(slot)


class OfResolutionTests(unittest.TestCase):
    def test_a_collections_time_resolution_names_its_slot(self):
        self.assertEqual(
            [slots.of_time_resolution(r) for r in ("dekadal", "pentadal", "monthly", "daily")],
            ["dekad", "pentad", "month", None],
        )

    def test_every_slot_of_a_resolution(self):
        every = slots.every("dekad")
        self.assertEqual(len(every), 36)
        self.assertEqual(every[0], {"resolution": "dekad", "index": 1})


class BaselineTests(unittest.TestCase):
    def test_a_baseline_spans_its_first_year_to_the_end_of_its_last(self):
        self.assertEqual(
            slots.baseline_span([1991, 2020]),
            (datetime(1991, 1, 1, tzinfo=UTC), datetime(2020, 12, 31, 23, 59, 59, tzinfo=UTC)),
        )

    def test_a_range_up_to_new_year_is_a_baseline_of_whole_years(self):
        start = datetime(1991, 1, 1, tzinfo=UTC)
        self.assertEqual(slots.baseline_of(start, datetime(2021, 1, 1, tzinfo=UTC)), [1991, 2020])

    def test_a_slot_is_named_with_its_baseline(self):
        label = slots.label({"resolution": "dekad", "index": 17}, [1991, 2020])
        self.assertEqual(label, "Dekad 17 (Jun 11), 1991–2020")
