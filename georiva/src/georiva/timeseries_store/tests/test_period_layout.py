"""How a non-forecast Timeseries store is laid out (#909, ADR 0058): one time chunk
per calendar period, the period chosen from the Collection's cadence so the
chunk lands within 8 MB over a reasonable spatial tile; and when a period has ended."""

from datetime import UTC, datetime, timedelta

from django.test import SimpleTestCase

from georiva.timeseries_store.layout import (
    MAX_CHUNK_BYTES,
    NoPeriod,
    period_end,
    period_has_ended,
    period_layout,
    period_start,
)

LARGE = {"height": 1000, "width": 1000}


def chunk_bytes(chunk) -> int:
    slots, height, width = chunk
    return slots * height * width * 4


class PeriodSelectionTests(SimpleTestCase):
    def test_an_hourly_archive_is_chunked_by_month_over_a_32_square_tile(self):
        # A year of hours (8784) leaves an 8 × 8 tile; a month (744) leaves 32 × 32, about 3 MB.
        layout = period_layout(time_resolution="hourly", **LARGE)

        self.assertEqual((layout.period, layout.slots, layout.chunk), ("month", 744, (744, 32, 32)))

    def test_each_cadence_gets_the_longest_period_with_a_reasonable_tile(self):
        expected = {
            "sub_hourly": ("day", (1440, 32, 32)),
            "hourly": ("month", (744, 32, 32)),
            "3hourly": ("month", (248, 64, 64)),
            "6hourly": ("year", (1464, 32, 32)),
            "12hourly": ("year", (732, 32, 32)),
            "daily": ("year", (366, 64, 64)),
            "pentadal": ("year", (72, 128, 128)),
            "dekadal": ("year", (36, 128, 128)),
            "monthly": ("year", (12, 256, 256)),
            "seasonal": ("year", (12, 256, 256)),
            "sub_seasonal": ("year", (366, 64, 64)),
            "annual": ("year", (1, 1000, 1000)),
            "climatology": ("year", (366, 64, 64)),
        }
        for resolution, (period, chunk) in expected.items():
            with self.subTest(resolution=resolution):
                layout = period_layout(time_resolution=resolution, **LARGE)
                self.assertEqual((layout.period, layout.chunk), (period, chunk))
                self.assertLessEqual(chunk_bytes(layout.chunk), MAX_CHUNK_BYTES)

    def test_a_grid_small_enough_for_a_whole_long_period_gets_it_in_one_tile(self):
        layout = period_layout(time_resolution="hourly", height=10, width=10)

        self.assertEqual((layout.period, layout.chunk), ("year", (8784, 10, 10)))

    def test_a_tile_is_clipped_to_a_narrow_grid(self):
        layout = period_layout(time_resolution="daily", height=20, width=5000)

        self.assertEqual((layout.period, layout.chunk), ("year", (366, 20, 64)))

    def test_a_collection_without_a_time_resolution_has_no_period(self):
        for resolution in ("", None, "fortnightly"):
            with self.subTest(resolution=resolution), self.assertRaises(NoPeriod):
                period_layout(time_resolution=resolution, **LARGE)


class PeriodArithmeticTests(SimpleTestCase):
    MOMENT = datetime(2024, 2, 29, 17, 30, tzinfo=UTC)

    def test_a_period_starts_at_its_calendar_boundary_in_utc(self):
        self.assertEqual(period_start(self.MOMENT, "day"), datetime(2024, 2, 29, tzinfo=UTC))
        self.assertEqual(period_start(self.MOMENT, "month"), datetime(2024, 2, 1, tzinfo=UTC))
        self.assertEqual(period_start(self.MOMENT, "year"), datetime(2024, 1, 1, tzinfo=UTC))

    def test_a_period_ends_where_the_next_begins(self):
        self.assertEqual(period_end(datetime(2024, 2, 29, tzinfo=UTC), "day"), datetime(2024, 3, 1, tzinfo=UTC))
        self.assertEqual(period_end(datetime(2024, 12, 1, tzinfo=UTC), "month"), datetime(2025, 1, 1, tzinfo=UTC))
        self.assertEqual(period_end(datetime(2024, 1, 1, tzinfo=UTC), "year"), datetime(2025, 1, 1, tzinfo=UTC))

    def test_a_period_has_ended_once_its_end_and_the_grace_have_passed(self):
        february = datetime(2024, 2, 1, tzinfo=UTC)
        grace = timedelta(days=2)
        ended = datetime(2024, 3, 3, tzinfo=UTC)

        self.assertFalse(period_has_ended(february, "month", now=datetime(2024, 2, 29, 23, tzinfo=UTC), grace=grace))
        self.assertFalse(period_has_ended(february, "month", now=ended - timedelta(seconds=1), grace=grace))
        self.assertTrue(period_has_ended(february, "month", now=ended, grace=grace))
