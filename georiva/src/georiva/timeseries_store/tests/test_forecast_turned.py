"""A Collection turned into a forecast, or back, has its store laid out again (#1081, ADR 0058)."""

from datetime import UTC, datetime
from unittest import mock

from django.test import TestCase

from georiva.analysis.timeseries.tests import at
from georiva.core.models import Collection
from georiva.timeseries_store import periods, writer
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import sweep_timeseries_stores

from .test_period_series import EVERY_VALUE, PeriodCollectionMixin
from .test_runs_that_exist import HeldUpdatesMixin, ThreeRunsMixin

SWEPT = datetime(2026, 1, 10, tzinfo=UTC)
RUN = at(1, 0)


class PeriodStoreTurnedForecastTests(HeldUpdatesMixin, PeriodCollectionMixin, TestCase):
    """2024 and 2025 are committed; then a push feed makes the Collection a forecast."""

    def setUp(self):
        super().setUp()
        with mock.patch("django.utils.timezone.now", return_value=SWEPT):
            sweep_timeseries_stores.apply(throw=True)
            self.drain()

    def turn(self, is_forecast: bool) -> None:
        # As ``PushFeed.mark_collections`` does: no save, so no signal.
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=is_forecast)
        self.collection.refresh_from_db()

    def test_with_no_closed_run_the_sweep_leaves_it_as_it_is(self):
        self.turn(True)

        self.sweep()

        self.assertEqual(self.drain(), 0)
        self.assertEqual(self.store.status, TimeseriesStore.Status.READY)
        self.assertEqual(self.values(self.point()), EVERY_VALUE)

    def test_its_first_run_rewrites_the_store_by_run_once(self):
        self.turn(True)
        self.add_run(RUN, {RUN: 70.0})
        self.close_run(RUN)

        self.assertEqual(self.drain(), 1)

        store = self.store
        self.assertEqual(store.status, TimeseriesStore.Status.READY)
        self.assertEqual((store.period, store.committed_periods), ("", {}))
        self.assertEqual(set(store.committed()), {RUN})
        self.assertEqual(self.values(self.point(reference_time=RUN.isoformat())), [("2026-03-01T00", 73.0)])
        self.assertEqual(self.opened, [])
        self.assertEqual(self.values(self.point()), [*EVERY_VALUE, ("2026-03-01T00", 73.0)])

    def test_turned_back_it_is_stored_by_period_again(self):
        self.turn(True)
        self.add_run(RUN, {RUN: 70.0})
        self.close_run(RUN)
        self.drain()
        self.turn(False)

        with mock.patch("django.utils.timezone.now", return_value=SWEPT):
            sweep_timeseries_stores.apply(throw=True)
            self.assertLess(self.drain(), 5)

        store = self.store
        self.assertEqual(store.period, "year")
        self.assertEqual((store.committed_runs, store.committed_run_assets), ({}, {}))
        self.assertEqual(sorted(store.committed_periods), ["2024-01-01T00:00:00+00:00", "2025-01-01T00:00:00+00:00"])

    def test_turned_during_a_rewrite_with_no_closed_run_it_does_not_fail(self):
        self.save(self.collection, timeseries_chunk_period="month")
        self.drain(1)
        self.assertTrue(self.store.rewrite)
        self.turn(True)

        self.drain()

        self.assertEqual((self.store.status, self.store.error), (TimeseriesStore.Status.READY, ""))


class LayoutChosenButNeverWrittenTests(HeldUpdatesMixin, PeriodCollectionMixin, TestCase):
    def test_a_store_that_wrote_no_period_is_laid_out_by_run_when_a_forecast(self):
        with (
            mock.patch("django.utils.timezone.now", return_value=SWEPT),
            mock.patch.object(periods, "write_period", side_effect=OSError("bucket went away")),
        ):
            sweep_timeseries_stores.apply(throw=True)
            self.drain()
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=True)
        self.collection.refresh_from_db()
        self.add_run(RUN, {RUN: 70.0})
        self.close_run(RUN)
        self.sweep()
        self.drain()

        store = self.store
        self.assertEqual((store.status, store.error), (TimeseriesStore.Status.READY, ""))
        self.assertEqual((store.period, store.chunk_shape), ("", [1, 1, 10, 10]))
        self.assertEqual(self.values(self.point(reference_time=RUN.isoformat())), [("2026-03-01T00", 73.0)])
        self.assertEqual(self.opened, [])


class OneStoresErrorTests(ThreeRunsMixin, TestCase):
    """Whatever goes wrong asking one store, the sweep goes on to the others."""

    def test_an_error_over_a_store_by_run_is_logged_and_the_sweep_goes_on(self):
        self.check(writer, "notice_revised_runs", is_forecast=True)

    def test_an_error_over_a_store_by_period_is_logged_and_the_sweep_goes_on(self):
        self.check(periods, "notice_ended_periods", is_forecast=False)

    def check(self, module, notice, *, is_forecast):
        """Two collections: asking the first's store fails, and the second is still marked."""
        first, second = self.collection, self.another_collection()
        Collection.objects.filter(pk__in=[first.pk, second.pk]).update(
            is_forecast=is_forecast, time_resolution=Collection.TimeResolution.DAILY
        )
        for collection in (first, second):
            TimeseriesStore.of(collection)
        TimeseriesStore.objects.update(status=TimeseriesStore.Status.READY)

        def needs_update(store, *args):
            if store.collection_id == first.pk:
                raise ValueError("cannot tell")
            return True

        with (
            mock.patch.object(module, "needs_update", side_effect=needs_update),
            mock.patch.object(periods, "assets"),
            self.assertLogs(module.__name__, "ERROR") as logs,
        ):
            self.assertEqual(getattr(module, notice)(), 1)

        self.assertIn(first.slug, logs.output[0])
        self.assertEqual(TimeseriesStore.objects.get(collection=second).status, TimeseriesStore.Status.STALE)

    def another_collection(self):
        return Collection.objects.create(
            catalog=self.collection.catalog,
            name="Other",
            slug="other",
            timeseries_route=Collection.TimeseriesRoute.FULL_ZARR,
        )
