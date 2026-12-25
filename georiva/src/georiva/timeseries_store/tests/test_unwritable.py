"""A run or period with a file that cannot be read stops no other (#1081). It is tried again after them, after longer
and longer waits, and the panel names it with the reason. Storage that does not answer is no run's fault: the store
fails, and is retried whole.
"""

import os
from datetime import UTC, datetime, timedelta
from unittest import mock

import numpy as np
import rasterio
from django.test import TestCase
from django.utils import timezone
from rasterio.crs import CRS

from georiva.analysis.timeseries.tests import at
from georiva.core.models import Collection, Item, Variable
from georiva.timeseries_store import writer
from georiva.timeseries_store.models import TimeseriesStore

from .test_period_series import EVERY_VALUE, PeriodCollectionMixin
from .test_several_grids import GridsMixin, RunsMixin

FAILED, READY = TimeseriesStore.Status.FAILED, TimeseriesStore.Status.READY


class BrokenFilesMixin(GridsMixin):
    def lose(self, asset) -> bytes:
        """Delete the asset's object, its row staying; what it held."""
        path = os.path.join(self.tmp, asset.href)
        with open(path, "rb") as file:
            held = file.read()
        os.remove(path)
        return held

    def put_back(self, asset, held: bytes) -> None:
        with open(os.path.join(self.tmp, asset.href), "wb") as file:
            file.write(held)

    def corrupt(self, asset) -> None:
        self.put_back(asset, b"not a raster")

    def after(self, **wait):
        """``wait`` from now, as :meth:`sweep` takes it."""
        return timezone.now() + timedelta(**wait)

    def add_humidity(self) -> Variable:
        return Variable.objects.create(
            collection=self.collection,
            name="Humidity",
            slug="rh",
            source_unit=self.variable.source_unit,
            unit=self.variable.unit,
            value_min=-50,
            value_max=50,
            in_timeseries_store=False,
        )

    def keep(self, variable) -> None:
        variable.in_timeseries_store = True
        with self.captureOnCommitCallbacks(execute=True):
            variable.save()


class UnreadableRunTests(BrokenFilesMixin, RunsMixin, TestCase):
    def close_broken(self, day, how):
        asset = self.add_step(at(day, 0), 10.0 * day, reference_time=at(day, 0))
        held = how(asset)
        self.close_run(at(day, 0))
        return asset, held

    def test_a_missing_file_does_not_stop_the_runs_after_it(self):
        self.check_the_runs_after(self.lose)

    def test_a_corrupt_file_does_not_either(self):
        self.check_the_runs_after(self.corrupt)

    def check_the_runs_after(self, how):
        self.close_broken(1, how)
        for day in (2, 3, 4):
            self.close_on(day)

        self.assertEqual(self.held_days(), [2, 3, 4])
        self.assertEqual(self.store().status, READY)

    def test_more_than_a_few_in_a_row_stop_none_either(self):
        self.close_on(1)
        with mock.patch("georiva.timeseries_store.tasks.dispatch_update"):
            for day in range(2, 8):
                self.close_broken(day, self.lose)
            self.close_on(8)
            for day in range(9, 14):
                self.close_broken(day, self.lose)

        self.sweep()

        self.assertEqual(self.held_days(), [1, 8])

    def test_it_is_retried_after_longer_and_longer_waits_and_not_by_every_build(self):
        self.close_on(1)
        self.close_broken(2, self.lose)
        tried = []
        write = writer.write_run

        def write_run(store, run, **how):
            tried.append(run.reference_time.day)
            return write(store, run, **how)

        self.enterContext(mock.patch.object(writer, "write_run", side_effect=write_run))
        self.close_on(3)
        self.sweep(self.after(minutes=4))
        self.assertEqual(tried, [3])
        self.sweep(self.after(minutes=6))
        self.assertEqual(tried, [3, 2])
        self.sweep(self.after(minutes=12))
        self.assertEqual(tried, [3, 2], "its second wait is fifteen minutes")
        self.sweep(self.after(minutes=22))
        self.assertEqual(tried, [3, 2, 2])

    def test_due_again_it_still_comes_after_the_new_ones(self):
        self.close_broken(1, self.lose)
        with mock.patch("georiva.timeseries_store.tasks.dispatch_update"):
            self.close_on(2)
        order = []
        write = writer.write_run

        def write_run(store, run, **how):
            order.append(run.reference_time.day)
            return write(store, run, **how)

        with mock.patch.object(writer, "write_run", side_effect=write_run):
            self.sweep(self.after(minutes=6))

        self.assertEqual(order, [2, 1])

    def test_its_file_back_it_is_written_and_no_longer_named(self):
        self.close_on(1)
        bad, held = self.close_broken(2, self.lose)
        self.put_back(bad, held)

        self.sweep(self.after(minutes=6))

        self.assertEqual(self.held_days(), [1, 2])
        self.assertNotIn("could not be read", self.panel())
        self.assertIn('w-status--primary"> Ready', self.panel())

    def test_its_file_ingested_again_it_is_written_without_waiting(self):
        self.close_on(1)
        bad, held = self.close_broken(2, self.lose)
        self.put_back(bad, held)
        bad.save()

        self.sweep()

        self.assertEqual(self.held_days(), [1, 2])

    def test_the_panel_names_it_and_why(self):
        self.close_on(1)
        missing, _ = self.close_broken(2, self.lose)
        corrupt, _ = self.close_broken(3, self.corrupt)

        panel = self.panel()

        self.assertNotIn('w-status--primary"> Ready', panel)
        self.assertIn("2 runs could not be written", panel)
        self.assertIn(f"{missing.href} (t2) is not in storage", panel)
        self.assertIn(f"{corrupt.href} (t2) cannot be read", panel)
        self.assertNotIn("another grid", panel)

    def test_storage_that_does_not_answer_fails_the_store_and_blames_no_run(self):
        with (
            mock.patch.object(self.bucket, "open_raster", side_effect=OSError("storage is away")),
            mock.patch.object(self.bucket, "exists", side_effect=OSError("storage is away")),
        ):
            self.close_on(1)

        self.assertEqual((self.store().status, self.store().error), (FAILED, "storage is away"))
        self.sweep(self.after(minutes=6))
        self.assertEqual(self.held_days(), [1])

    def test_a_rewrite_passes_it_over_and_ends(self):
        self.close_on(1)
        self.close_on(2)
        self.close_broken(3, self.lose)
        self.lose(self.collection.items.get(reference_time=at(2, 0)).assets.get())  # held, and lost since
        self.collection.timeseries_tile_height = self.collection.timeseries_tile_width = 5
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.save()

        store = self.store()
        self.assertEqual((store.status, store.rewrite, store.chunk_shape[-2:]), (READY, {}, [5, 5]))
        self.assertEqual(self.held_days(), [1])
        self.assertIn("2 runs could not be written", self.panel())

    def test_a_rewrite_that_can_read_nothing_leaves_the_store_as_it_was(self):
        asset = self.close_on(1)
        self.lose(asset)
        self.collection.timeseries_tile_height = self.collection.timeseries_tile_width = 5
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.save()

        self.assertEqual(self.store().status, FAILED)
        self.assertIn("is not in storage", self.store().error)
        self.opened.clear()
        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 13.0)])
        self.assertEqual(self.opened, [])

    def test_a_variable_kept_later_is_backfilled_past_it(self):
        humidity = self.add_humidity()
        for day in (1, 2):
            self.add_step(at(day, 0), 1.0 * day, reference_time=at(day, 0), variable=humidity)
            self.close_on(day)
        bad = humidity.assets.get(item__reference_time=at(1, 0))
        held = self.lose(bad)
        self.keep(humidity)
        self.close_on(3)

        self.assertEqual((self.store().status, self.store().held_variables), (READY, ["rh", "t2"]))
        self.assertIn("1 run could not be written", self.panel())
        self.opened.clear()
        self.assertEqual([value for _, value in self.values(self.point())], [13.0, 23.0, 33.0])
        self.assertEqual(len(self.opened), 1, "the run it is missing from is read from its files")

        self.put_back(bad, held)
        self.sweep(self.after(minutes=6))
        self.opened.clear()
        found = self.point(variable="nwp/surface/rh")
        self.assertEqual([value for _, value in self.values(found)], [4.0, 5.0])
        self.assertEqual(self.opened, [])


class UnreadablePeriodTests(BrokenFilesMixin, PeriodCollectionMixin, TestCase):
    NOW = datetime(2026, 1, 10, tzinfo=UTC)

    def sweep(self, now=None):
        GridsMixin.sweep(self, now or self.NOW)
        self.opened.clear()

    def years(self):
        return sorted(start.year for start in self.store().committed_period_starts())

    def test_the_periods_after_it_are_written_and_it_is_tried_again(self):
        bad = self.steps[datetime(2024, 7, 1, tzinfo=UTC)]
        held = self.lose(bad)
        self.sweep()

        self.assertEqual((self.years(), self.store().status), ([2025], READY))
        self.assertIn("1 period could not be written", self.panel())
        self.assertIn(f"{bad.href} (t2) is not in storage", self.panel())

        self.put_back(bad, held)
        self.dispatched.clear()
        self.sweep(self.NOW + timedelta(minutes=4))
        self.assertEqual(self.dispatched, [])
        self.sweep(self.NOW + timedelta(minutes=6))
        self.assertEqual(self.years(), [2024, 2025])
        self.assertEqual(self.values(self.point()), EVERY_VALUE)

    def test_the_newest_file_unreadable_the_store_is_laid_out_from_another(self):
        self.lose(self.steps[datetime(2026, 1, 5, tzinfo=UTC)])
        self.corrupt(self.steps[datetime(2025, 3, 1, tzinfo=UTC)])

        self.sweep()

        self.assertEqual((self.years(), self.store().status), ([2024], READY))

    def test_with_no_file_to_lay_it_out_from_the_store_says_so(self):
        for asset in self.steps.values():
            self.lose(asset)

        self.sweep()

        self.assertEqual(self.store().status, FAILED)
        self.assertIn("is not in storage", self.store().error)

    def test_one_with_more_steps_than_its_slots_stops_no_other(self):
        """An annual store that has 2025: 2024 has two steps."""
        Item.objects.filter(collection=self.collection, time__year=2024).delete()
        Collection.objects.filter(pk=self.collection.pk).update(time_resolution="annual")
        self.sweep()
        for month in (1, 2):
            self.add_step(datetime(2023, month, 1, tzinfo=UTC), 1.0)
        self.add_step(datetime(2024, 1, 1, tzinfo=UTC), 1.0)

        self.sweep()

        self.assertEqual((self.years(), self.store().status), ([2024, 2025], READY))
        self.assertIn("time resolution", self.panel())

    def test_a_rewrite_by_another_period_passes_it_over(self):
        self.sweep()
        self.lose(self.steps[datetime(2024, 7, 1, tzinfo=UTC)])
        self.collection.timeseries_chunk_period = Collection.TimeseriesChunkPeriod.MONTH
        with (
            mock.patch("django.utils.timezone.now", return_value=self.NOW),
            self.captureOnCommitCallbacks(execute=True),
        ):
            self.collection.save()

        store = self.store()
        self.assertEqual((store.status, store.period, store.rewrite), (READY, "month", {}))
        self.assertEqual([stamp[:7] for stamp in sorted(store.committed_periods)], ["2024-06", "2025-03"])

    def test_a_variable_kept_later_is_backfilled_past_it(self):
        humidity = self.add_humidity()
        bad = self.add_step(datetime(2024, 6, 1, tzinfo=UTC), 1.0, variable=humidity)
        self.add_step(datetime(2025, 3, 1, tzinfo=UTC), 2.0, variable=humidity)
        self.sweep()
        held = self.lose(bad)
        with mock.patch("django.utils.timezone.now", return_value=self.NOW):
            self.keep(humidity)

        self.assertEqual((self.store().status, self.store().held_variables), (READY, ["rh", "t2"]))
        self.assertEqual(self.values(self.point()), EVERY_VALUE)

        self.put_back(bad, held)
        self.sweep(self.NOW + timedelta(minutes=6))
        found = self.point(variable="nwp/surface/rh")
        self.assertEqual([value for _, value in self.values(found)], [4.0, 5.0])
        self.assertEqual(self.opened, [])


class AnotherCrsTests(RunsMixin, TestCase):
    def test_a_run_of_the_same_numbers_in_another_crs_is_left_out(self):
        self.close_on(1)
        asset = self.add_step(at(2, 0), 20.0, reference_time=at(2, 0))
        with rasterio.open(os.path.join(self.tmp, asset.href), "r+") as src:
            src.crs = CRS.from_epsg(4148)  # degrees on another datum
        self.close_run(at(2, 0))
        self.close_on(3)

        self.assertEqual(self.held_days(), [1, 3])
        self.assertIn("another grid", self.panel())


class AStoreWhoseOldGridIsAllGoneTests(GridsMixin, TestCase):
    """The collection moved to a new grid, and everything on the old one is deleted since."""

    def test_by_run_it_takes_the_new_grid_by_itself(self):
        for day in range(1, 7):
            asset = self.add_step(at(day, 0), 10.0 * day, reference_time=at(day, 0))
            if day > 2:
                self.move(asset, east=0.5)
            self.close_run(at(day, 0))
        self.assertEqual(sorted(run.day for run in self.store().committed()), [1, 2])

        with self.captureOnCommitCallbacks(execute=True):
            Item.objects.filter(collection=self.collection, time__lt=at(3, 0)).delete()

        self.check([33.0, 43.0, 53.0, 63.0])

    def test_by_period_too(self):
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=False, time_resolution="daily")
        now = datetime(2026, 2, 1, tzinfo=UTC)
        self.add_step(datetime(2020, 6, 1, tzinfo=UTC), 10.0)
        self.sweep(now)
        for year in range(2021, 2025):
            self.move(self.add_step(datetime(year, 6, 1, tzinfo=UTC), 20.0), size=5, east=0)
        self.sweep(now)
        self.assertEqual(len(self.store().committed_periods), 1)

        with (
            mock.patch("django.utils.timezone.now", return_value=now),
            self.captureOnCommitCallbacks(execute=True),
        ):
            Item.objects.filter(collection=self.collection, time__year=2020).delete()

        self.check(None)

    def check(self, expected):
        self.opened.clear()
        found = [value for _, value in self.values(self.point())]
        self.assertEqual(self.opened, [], "all from the store")
        if expected:
            self.assertEqual(found, expected)
        self.assertEqual(len(found), 4)
        self.assertFalse(np.isnan(found).any())
        self.assertNotIn("left out", self.panel())
        self.assertEqual(self.store().status, READY)
