"""Area statistics come back after a country's boundaries are loaded again (#1074, bug 36).

A load deletes the country's boundaries, and their statistics with them. Each test says
which assets are dispatched to be computed again.
"""

from datetime import timedelta
from unittest import mock

from adminboundarymanager.models import AdminBoundary
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.cache import cache
from django.test import TestCase
from django.utils import timezone

from georiva.analysis.zonal_stats import tasks
from georiva.analysis.zonal_stats.models import BoundaryZonalStats
from georiva.core.models import Asset, Collection, Item
from georiva.organisations.testing import make_org_tree, make_organisation


class BoundariesReloadedTests(TestCase):
    def setUp(self):
        cache.delete_pattern(tasks.redispatch_claim_key("*"))
        self.backlog = self.enterContext(mock.patch.object(tasks, "bookkeeping_backlog", return_value=0))
        self.tree = make_org_tree(make_organisation("igad"))
        self.collection = self.tree["collection"]
        self.collection.boundary_stats_levels = [1]
        self.collection.boundary_stats_timing = Collection.BoundaryStatsTiming.ON_ARRIVAL
        self.collection.save()
        self.tree["item"].delete()
        self.kenya, self.uganda = self.load("KEN"), self.load("UGA")
        self.old, self.recent = self.asset(days=400), self.asset(days=1)

    def load(self, country, level=1):
        shape = MultiPolygon(Polygon.from_bbox((-10, -10, 10, 10)))
        return AdminBoundary.objects.create(gid_0=country, level=level, geom=shape)

    def asset(self, days):
        """A COG of ``days`` ago with statistics for every boundary loaded, as a run leaves it."""
        item = Item.objects.create(collection=self.collection, time=timezone.now() - timedelta(days=days))
        variable = self.tree["variable"]
        asset = Asset.objects.create(item=item, variable=variable, href=f"{days}.tif", format=Asset.Format.COG)
        Asset.objects.filter(pk=asset.pk).update(created=timezone.now() - timedelta(hours=1))
        for boundary in AdminBoundary.objects.all():
            BoundaryZonalStats.objects.create(item=item, variable=variable, boundary=boundary, time=item.time, mean=1)
        return asset

    def reload_kenya(self):
        AdminBoundary.objects.filter(gid_0="KEN").delete()
        self.load("KEN")

    def dispatched(self, task, *args):
        with (
            mock.patch.object(tasks.compute_boundary_zonal_stats, "delay") as delay,
            mock.patch.object(tasks.restore_boundary_stats, "apply_async") as self.again,
        ):
            task(*args)
        return [call.args[0] for call in delay.call_args_list]

    def test_the_sweep_sees_one_country_without_rows_beside_another_with_them(self):
        self.assertEqual(self.dispatched(tasks.sweep_missing_boundary_stats), [])

        self.reload_kenya()

        self.assertEqual(self.dispatched(tasks.sweep_missing_boundary_stats), [self.recent.pk])

    def test_a_country_taken_out_leaves_nothing_missing(self):
        AdminBoundary.objects.filter(gid_0="UGA").delete()

        self.assertEqual(self.dispatched(tasks.sweep_missing_boundary_stats), [])

    def test_a_restore_reaches_the_whole_archive_newest_first(self):
        self.reload_kenya()

        self.assertEqual(self.dispatched(tasks.restore_boundary_stats, [1]), [self.recent.pk, self.old.pk])
        self.again.assert_not_called()

    def test_a_restore_is_of_the_levels_loaded_again_only(self):
        self.reload_kenya()

        self.assertEqual(self.dispatched(tasks.restore_boundary_stats, [2]), [])

    def test_a_restore_starts_no_backfill(self):
        """What a collection never owed is computed when viewed (ADR 0065 §4)."""
        self.reload_kenya()
        self.collection.boundary_stats_on_arrival_since = timezone.now() + timedelta(minutes=1)
        self.collection.save()
        self.assertEqual(self.dispatched(tasks.restore_boundary_stats, [1]), [])

        self.collection.boundary_stats_on_arrival_since = None
        self.collection.boundary_stats_timing = Collection.BoundaryStatsTiming.ON_VIEW
        self.collection.save()
        self.assertEqual(self.dispatched(tasks.restore_boundary_stats, [1]), [])

    def test_a_restore_goes_batch_by_batch(self):
        self.reload_kenya()

        with mock.patch.object(tasks, "MISSING_STATS_BATCH", 1):
            self.assertEqual(self.dispatched(tasks.restore_boundary_stats, [1]), [self.recent.pk])
            first = self.again.call_args.args[0]
            self.assertEqual(self.dispatched(tasks.restore_boundary_stats, *first), [self.old.pk])

    def test_a_restore_waits_for_a_deep_queue(self):
        self.reload_kenya()
        self.backlog.return_value = 10**6

        self.assertEqual(self.dispatched(tasks.restore_boundary_stats, [1], 77), [])
        self.assertEqual(self.again.call_args.args[0], ([1], 77))
