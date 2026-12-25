"""A Collection without runs on Full Zarr: its store holds one chunk per calendar
period, written once the period has ended (#909, ADR 0058).

Over the Timeseries API: what it answers, and which COGs it opened to answer.
The sweep is what writes a period: nothing closes one, its end simply passes.
"""

from datetime import UTC, datetime, timedelta
from unittest import mock

from django.test import TestCase

from georiva.core.models import Collection, Item
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import sweep_timeseries_stores

from .support import FullZarrCollectionMixin

STEPS = {
    datetime(2024, 6, 1, tzinfo=UTC): 10.0,
    datetime(2024, 7, 1, tzinfo=UTC): 20.0,
    datetime(2025, 3, 1, tzinfo=UTC): 30.0,
    datetime(2026, 1, 5, tzinfo=UTC): 40.0,
}
EVERY_VALUE = [("2024-06-01T00", 13.0), ("2024-07-01T00", 23.0), ("2025-03-01T00", 33.0), ("2026-01-05T00", 43.0)]


class PeriodCollectionMixin(FullZarrCollectionMixin):
    """A daily Collection without runs on a 10 × 10 grid: its store is chunked by year."""

    def setUp(self):
        super().setUp()
        Collection.objects.filter(pk=self.collection.pk).update(
            is_forecast=False, time_resolution=Collection.TimeResolution.DAILY
        )
        self.collection.refresh_from_db()
        self.steps = {time: self.add_step(time, base) for time, base in STEPS.items()}

    def sweep(self, now: datetime) -> None:
        with mock.patch("django.utils.timezone.now", return_value=now):
            sweep_timeseries_stores.apply(throw=True)
        self.opened.clear()

    def cogs(self, *years) -> list[str]:
        return sorted(asset.href for time, asset in self.steps.items() if time.year in years)


class EndedPeriodsFromTheStoreTests(PeriodCollectionMixin, TestCase):
    def test_ended_periods_are_read_from_the_store_and_equal_direct_read(self):
        direct = self.values(self.point())

        self.sweep(datetime(2026, 1, 10, tzinfo=UTC))
        stored = self.values(self.point())

        self.assertEqual(direct, EVERY_VALUE)
        self.assertEqual(stored, direct)
        self.assertEqual(sorted(self.opened), self.cogs(2026))

    def test_an_area_series_over_ended_periods_is_read_from_the_store_and_equals_direct_read(self):
        direct = self.values(self.area())

        self.sweep(datetime(2026, 1, 10, tzinfo=UTC))
        stored = self.values(self.area())

        self.assertEqual(direct, [(time, value - 1.5) for time, value in EVERY_VALUE])
        self.assertEqual(stored, direct)
        self.assertEqual(sorted(self.opened), self.cogs(2026))

    def test_a_variable_left_out_of_the_store_is_read_directly(self):
        self.sweep(datetime(2026, 1, 10, tzinfo=UTC))
        self.variable.in_timeseries_store = False
        with self.captureOnCommitCallbacks(execute=True):
            self.variable.save()
        self.opened.clear()

        self.assertEqual(self.values(self.point()), EVERY_VALUE)
        self.assertEqual(len(self.opened), 4)

    def test_the_store_is_chunked_by_the_period_its_cadence_chose(self):
        self.sweep(datetime(2026, 1, 10, tzinfo=UTC))

        store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertEqual(store.period, "year")
        self.assertEqual(store.chunk_shape, [366, 10, 10])
        self.assertEqual(sorted(store.committed_periods), ["2024-01-01T00:00:00+00:00", "2025-01-01T00:00:00+00:00"])

    def test_each_update_writes_one_period_and_queues_the_next(self):
        self.sweep(datetime(2026, 1, 10, tzinfo=UTC))

        store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertEqual(len(self.dispatched), 2)
        self.assertEqual(store.build_logs.filter(runs_written=1).count(), 2)

    def test_a_window_inside_a_committed_period_answers_only_its_steps(self):
        self.sweep(datetime(2026, 1, 10, tzinfo=UTC))

        response = self.point(time_start="2024-06-15T00:00:00Z", time_end="2025-12-31T00:00:00Z")

        self.assertEqual(self.values(response), [("2024-07-01T00", 23.0), ("2025-03-01T00", 33.0)])
        self.assertEqual(self.opened, [])

    def test_a_step_arriving_late_in_a_committed_period_is_still_answered(self):
        self.sweep(datetime(2026, 1, 10, tzinfo=UTC))
        self.add_step(datetime(2024, 8, 1, tzinfo=UTC), 50.0)

        self.assertIn(("2024-08-01T00", 53.0), self.values(self.point()))


class PeriodNotWrittenBeforeItEndsTests(PeriodCollectionMixin, TestCase):
    def test_the_current_period_is_not_written(self):
        self.sweep(datetime(2025, 7, 1, tzinfo=UTC))

        self.assertEqual(self.values(self.point()), EVERY_VALUE)
        self.assertEqual(sorted(self.opened), self.cogs(2025, 2026))

    def test_a_period_whose_grace_has_not_passed_is_not_written(self):
        self.sweep(datetime(2026, 1, 2, tzinfo=UTC))

        self.assertEqual(self.values(self.point()), EVERY_VALUE)
        self.assertEqual(sorted(self.opened), self.cogs(2025, 2026))

    def test_a_period_is_written_by_the_first_sweep_after_its_grace(self):
        self.sweep(datetime(2026, 1, 2, tzinfo=UTC))
        self.sweep(datetime(2026, 1, 3, tzinfo=UTC))

        self.assertEqual(self.values(self.point()), EVERY_VALUE)
        self.assertEqual(sorted(self.opened), self.cogs(2026))


class PeriodStoreThatCannotBeKeptTests(PeriodCollectionMixin, TestCase):
    def test_a_collection_on_direct_keeps_no_store(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_route=Collection.TimeseriesRoute.DIRECT)

        self.sweep(datetime(2026, 1, 10, tzinfo=UTC))

        self.assertFalse(TimeseriesStore.objects.exists())
        self.assertEqual(self.dispatched, [])

    def test_a_collection_without_a_time_resolution_is_blocked_and_read_directly(self):
        Collection.objects.filter(pk=self.collection.pk).update(time_resolution="")

        self.sweep(datetime(2026, 1, 10, tzinfo=UTC))

        store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertEqual(store.status, TimeseriesStore.Status.BLOCKED)
        self.assertIn("time resolution", store.blocked_because)
        self.assertEqual(self.values(self.point()), EVERY_VALUE)
        self.assertEqual(len(self.opened), 4)


class PeriodOverrideRewriteTests(PeriodCollectionMixin, TestCase):
    """An admin overrides the period and tile of a store chunked by year (#915)."""

    def test_overriding_the_period_and_tile_rewrites_the_store_and_answers_the_same(self):
        self.sweep(datetime(2026, 1, 10, tzinfo=UTC))
        self.dispatched.clear()
        self.collection.timeseries_chunk_period = Collection.TimeseriesChunkPeriod.MONTH
        self.collection.timeseries_tile_height, self.collection.timeseries_tile_width = 5, 4
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.save()
        self.opened.clear()

        store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertEqual((store.period, store.chunk_shape, store.rewrite), ("month", [31, 5, 4], {}))
        self.assertEqual(
            sorted(store.committed_periods),
            [
                "2024-06-01T00:00:00+00:00",
                "2024-07-01T00:00:00+00:00",
                "2025-03-01T00:00:00+00:00",
                "2026-01-01T00:00:00+00:00",
            ],
        )
        self.assertEqual(len(self.dispatched), 4, "one update task per period")
        self.assertEqual(self.values(self.point()), EVERY_VALUE)
        self.assertEqual(self.opened, [])


class PeriodStoreThatKeepsFailingTests(PeriodCollectionMixin, TestCase):
    NOW = datetime(2026, 1, 10, tzinfo=UTC)

    def test_the_sweep_leaves_a_failing_store_its_backoff(self):
        with mock.patch("georiva.timeseries_store.periods.write_period", side_effect=OSError("bucket went away")):
            self.sweep(self.NOW)
            self.sweep(self.NOW + timedelta(minutes=4))
            self.sweep(self.NOW + timedelta(minutes=6))

        store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertEqual((store.status, store.attempts), (TimeseriesStore.Status.FAILED, 2))
        self.assertEqual(store.build_logs.count(), 2, "at once, then after its five minutes")


class PeriodStoreOfAnotherTimeResolutionTests(PeriodCollectionMixin, TestCase):
    """The Collection's time resolution is corrected before anything was committed."""

    NOW = datetime(2026, 1, 10, tzinfo=UTC)

    def resolve(self, time_resolution):
        Collection.objects.filter(pk=self.collection.pk).update(time_resolution=time_resolution)

    def test_a_store_that_failed_for_it_is_laid_out_afresh(self):
        Item.objects.filter(collection=self.collection, time__year=2025).delete()  # it alone would fit
        self.resolve(Collection.TimeResolution.ANNUAL)
        self.sweep(self.NOW)
        store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertIn("time resolution", store.error)

        self.resolve(Collection.TimeResolution.DAILY)
        self.sweep(self.NOW + timedelta(hours=1))

        store.refresh_from_db()
        self.assertEqual((store.status, store.error), (TimeseriesStore.Status.READY, ""))
        self.assertEqual(store.chunk_shape, [366, 10, 10])
        self.assertEqual(self.values(self.point()), [*EVERY_VALUE[:2], EVERY_VALUE[3]])
        self.assertEqual(sorted(self.opened), self.cogs(2026))

    def test_a_store_waiting_for_its_first_period_to_end_is_laid_out_afresh(self):
        Item.objects.filter(collection=self.collection, time__year__lt=2026).delete()
        self.sweep(self.NOW)
        self.assertEqual(TimeseriesStore.objects.get(collection=self.collection).period, "year")

        self.resolve(Collection.TimeResolution.SUB_HOURLY)
        self.sweep(self.NOW)

        store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertEqual((store.period, store.chunk_shape), ("day", [1440, 10, 10]))
        self.assertEqual(sorted(store.committed_periods), ["2026-01-05T00:00:00+00:00"])

    def test_what_a_dead_build_left_in_the_store_does_not_hold_it_to_its_layout(self):
        """The commit landed; the worker died before the record said so."""
        with mock.patch("georiva.timeseries_store.periods._record", side_effect=OSError("database gone")):
            self.sweep(self.NOW)
        self.resolve(Collection.TimeResolution.SUB_HOURLY)

        self.sweep(self.NOW + timedelta(hours=1))

        store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertEqual((store.status, store.error, store.period), (TimeseriesStore.Status.READY, "", "day"))
        self.assertEqual(self.values(self.point()), EVERY_VALUE)
        self.assertEqual(self.opened, [])
