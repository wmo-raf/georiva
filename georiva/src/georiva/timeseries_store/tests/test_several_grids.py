"""A Timeseries store holds one grid (#1074). A run or period on another is left out of it, named on the panel and
answered from its COGs; those around it are written. A store none of whose newest data is on its grid says so.
"""

import os
from datetime import UTC, datetime, timedelta
from html import unescape
from unittest import mock

import rasterio
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from rasterio.transform import from_bounds

from georiva.analysis.timeseries.tests import BOUNDS, ORG, SIZE, at, grid
from georiva.core.models import Collection, Variable
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.testing import dial_org, join_org
from georiva.timeseries_store import writer
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import sweep_timeseries_stores

from .support import FullZarrCollectionMixin

RUN = at(1, 0)


class GridsMixin(FullZarrCollectionMixin):
    def move(self, asset, east: float = 10.0, size: int = SIZE):
        """Write ``asset``'s COG again ``east`` degrees off, or of ``size`` cells, as a re-ingest would."""
        west, south, right, north = BOUNDS
        with self.bucket.open_raster(asset.href) as src:
            base, profile = float(src.read(1)[0, 0]), src.profile
        moved = from_bounds(west + east, south, right + east, north, size, size)
        profile.update(width=size, height=size, transform=moved)
        with rasterio.open(os.path.join(self.tmp, asset.href), "w", **profile) as out:
            out.write(grid(base)[:size, :size], 1)
        asset.save()

    def store(self):
        return TimeseriesStore.objects.get(collection=self.collection)

    def panel(self):
        dial_org(self.client, ORG)
        admin, created = get_user_model().objects.get_or_create(username="root", is_superuser=True, is_staff=True)
        if created:
            join_org(admin, ORG, role=OrganisationMembership.Role.ADMIN)
        self.client.force_login(admin)
        response = self.client.get(reverse("collection_items_list", args=[self.collection.pk]))
        page = " ".join(unescape(response.content.decode()).split())
        return page.split('id="ci-timeseries-title"')[1].split("</section>")[0]

    def sweep(self, now=None):
        with mock.patch("django.utils.timezone.now", return_value=now) if now else mock.MagicMock():
            sweep_timeseries_stores.apply(throw=True)


class RunsMixin(GridsMixin):
    def close_on(self, day: int, **moved):
        """A run of one step on ``day``, closed; on another grid where ``moved`` says how."""
        asset = self.add_step(at(day, 0), 10.0 * day, reference_time=at(day, 0))
        if moved:
            self.move(asset, **moved)
        self.close_run(at(day, 0))
        return asset

    def held_days(self):
        return sorted(run.day for run in self.store().committed())


class OneRunOnAnotherGridTests(RunsMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.close_on(1)
        self.bad = self.close_on(2, east=0.5)

    def test_the_runs_after_it_are_written(self):
        self.close_on(3)
        self.close_on(4)

        self.assertEqual(self.held_days(), [1, 3, 4])
        self.assertEqual(self.store().status, "ready")

    def test_so_are_they_when_it_has_another_shape(self):
        self.move(self.bad, east=0, size=5)
        self.close_on(3)

        self.assertEqual(self.held_days(), [1, 3])
        self.assertIn("5×5 cells; the store's grid is 10×10", self.panel())

    def test_it_is_answered_from_its_cogs(self):
        self.close_on(3)
        self.opened.clear()

        # 0.5 degrees is half a cell: the point is in the cell one to the west.
        self.assertEqual(
            self.values(self.point()), [("2026-03-01T00", 13.0), ("2026-03-02T00", 23.0), ("2026-03-03T00", 33.0)]
        )
        self.assertEqual(self.opened, [self.bad.href])

    def test_it_is_not_tried_again_on_every_pass(self):
        self.dispatched.clear()
        self.sweep()
        self.sweep()

        self.assertEqual(self.dispatched, [])

    def test_it_is_tried_again_once_its_files_changed(self):
        self.move(self.bad, east=0)

        self.sweep()

        self.assertEqual(self.held_days(), [1, 2])
        self.assertNotIn("left out", self.panel())

    def test_the_panel_names_it_and_does_not_say_all_is_well(self):
        panel = self.panel()

        self.assertNotIn('w-status--primary"> Ready', panel)
        self.assertIn("1 run left out", panel)
        self.assertIn("2026-03-02 00:00", panel)
        self.assertIn(self.bad.href, panel)
        self.assertIn("less than a cell", panel)
        self.assertNotIn("rebuild the store", panel)

    def test_a_store_all_of_whose_runs_fit_says_nothing_of_it(self):
        self.move(self.bad, east=0)
        self.sweep()

        self.assertNotIn("left out", self.panel())

    def test_a_chunk_rewrite_passes_it_over(self):
        self.close_on(3)
        self.collection.timeseries_tile_height = self.collection.timeseries_tile_width = 5
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.save()

        self.assertEqual(self.store().rewrite, {})
        self.assertEqual(self.store().chunk_shape[-2:], [5, 5])
        self.assertEqual(self.held_days(), [1, 3])


class AStoreWhosePlaceIsStaleTests(RunsMixin, TestCase):
    """Every run from day 2 on is half a cell off, as a global grid is after the upgrade."""

    def setUp(self):
        super().setUp()
        self.close_on(1)

    def close_many(self, days):
        with mock.patch("georiva.timeseries_store.tasks.dispatch_update"):
            for day in days:
                self.close_on(day, east=0.5)
        self.reads = []
        write = writer.write_run

        def write_run(store, run, **how):
            self.reads.append(run)
            return write(store, run, **how)

        with mock.patch.object(writer, "write_run", side_effect=write_run):
            self.sweep()

    def test_a_long_backlog_is_not_walked_through(self):
        self.close_many(range(2, 22))

        self.assertEqual(self.held_days(), [1])
        self.assertLessEqual(len(self.reads), 6)
        self.assertFalse(writer.needs_update(self.store()))

    def test_the_panel_says_the_store_is_to_be_rebuilt(self):
        self.close_many(range(2, 22))

        panel = self.panel()
        self.assertIn("20 runs left out", panel)
        self.assertIn("rebuild the store", panel)

    def test_each_new_run_is_tried_once(self):
        self.close_many(range(2, 22))
        self.dispatched.clear()

        self.close_on(22, east=0.5)
        self.sweep()

        self.assertEqual(len(self.dispatched), 1)
        self.assertEqual(self.held_days(), [1])

    def test_a_run_on_its_grid_again_is_written(self):
        self.close_many(range(2, 5))

        self.close_on(5)
        self.close_on(6)

        self.assertEqual(self.held_days(), [1, 5, 6])
        self.assertNotIn("rebuild the store", self.panel())

    def test_rebuilt_it_takes_the_grid_of_the_newest_run(self):
        self.close_many(range(2, 22))
        self.collection.refresh_from_db()
        for route in (Collection.TimeseriesRoute.DIRECT, None, Collection.TimeseriesRoute.FULL_ZARR):
            if route is None:
                self.store().discard()
                continue
            self.collection.timeseries_route = route
            with self.captureOnCommitCallbacks(execute=True):
                self.collection.save()

        self.assertEqual(self.held_days(), list(range(2, 22)))
        self.assertIn("1 run left out", self.panel())
        self.assertNotIn("rebuild the store", self.panel())


class PeriodsOnAnotherGridTests(GridsMixin, TestCase):
    NOW = datetime(2026, 2, 1, tzinfo=UTC)

    def setUp(self):
        super().setUp()
        Collection.objects.filter(pk=self.collection.pk).update(
            is_forecast=False, time_resolution=Collection.TimeResolution.DAILY
        )
        self.collection.refresh_from_db()

    def years(self):
        return sorted(start.year for start in self.store().committed_period_starts())

    def test_the_periods_after_it_are_written(self):
        assets = {year: self.add_step(datetime(year, 6, 1, tzinfo=UTC), 10.0) for year in range(2021, 2026)}
        self.move(assets[2022])

        self.sweep(self.NOW)

        self.assertEqual(self.years(), [2021, 2023, 2024, 2025])
        self.assertIn("1 period left out", self.panel())
        self.dispatched.clear()
        self.sweep(self.NOW + timedelta(minutes=5))
        self.assertEqual(self.dispatched, [])

        self.move(assets[2022], east=0)
        self.sweep(self.NOW + timedelta(minutes=10))
        self.assertEqual(self.years(), [2021, 2022, 2023, 2024, 2025])

    def test_an_archive_that_changed_grid_part_way_keeps_the_newest(self):
        for year in range(1990, 2026):
            asset = self.add_step(datetime(year, 6, 1, tzinfo=UTC), 10.0)
            if year < 2020:
                self.move(asset)

        self.sweep(self.NOW)

        self.assertEqual(self.years(), list(range(2020, 2026)))
        self.assertLessEqual(len(self.store().refused["at"]), 6)
        self.assertIn("30 periods left out", self.panel())


class AVariableOnAnotherGridTests(GridsMixin, TestCase):
    """``rh`` has as many cells as ``t2``, ten degrees further east."""

    def setUp(self):
        super().setUp()
        self.humidity = Variable.objects.create(
            collection=self.collection,
            name="Humidity",
            slug="rh",
            source_unit=self.variable.source_unit,
            unit=self.variable.unit,
            value_min=-50,
            value_max=50,
        )
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0})
        for hour, base in ((0, 1.0), (6, 2.0)):
            self.move(self.add_step(at(1, hour), base, reference_time=RUN, variable=self.humidity))

    def test_the_run_is_not_written_and_is_answered_from_its_cogs(self):
        self.close_run(RUN)

        self.assertEqual(self.store().committed_runs, {})
        self.assertIn("other cells than the store's", self.panel())
        self.assertIn("leave it out", self.panel())
        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0)])

    def test_left_out_of_the_store_the_others_are_written(self):
        Variable.objects.filter(pk=self.humidity.pk).update(in_timeseries_store=False)

        self.close_run(RUN)

        self.assertEqual(self.store().held_variables, ["t2"])
        self.opened.clear()
        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0)])
        self.assertEqual(self.opened, [])

    def test_left_out_afterwards_the_run_is_tried_again(self):
        self.close_run(RUN)
        self.humidity.refresh_from_db()
        self.humidity.in_timeseries_store = False
        with self.captureOnCommitCallbacks(execute=True):
            self.humidity.save()

        self.assertEqual(self.store().held_variables, ["t2"])
        self.assertEqual(list(self.store().committed()), [RUN])
        self.assertNotIn("left out of", self.panel())

    def test_kept_again_it_alone_is_left_out(self):
        """The store holds ``t2``: ``rh`` cannot be written beside it, and must not stop it."""
        Variable.objects.filter(pk=self.humidity.pk).update(in_timeseries_store=False)
        self.close_run(RUN)
        self.humidity.refresh_from_db()
        self.humidity.in_timeseries_store = True
        with self.captureOnCommitCallbacks(execute=True):
            self.humidity.save()

        self.assertEqual((self.store().status, self.store().held_variables), ("ready", ["t2"]))
        self.assertIn("Humidity", self.panel())
        self.dispatched.clear()
        self.sweep()
        self.assertEqual(self.dispatched, [])

        self.add_run(at(2, 0), {at(2, 0): 30.0})
        self.move(self.add_step(at(2, 0), 3.0, reference_time=at(2, 0), variable=self.humidity))
        self.close_run(at(2, 0))
        self.assertEqual(sorted(self.store().committed()), [RUN, at(2, 0)])
