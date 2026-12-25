"""Area statistics follow the Items forecast retention keeps (#1079)."""

from datetime import timedelta
from unittest import mock

from adminboundarymanager.models import AdminBoundary
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.cache import cache
from django.utils import timezone

from georiva.analysis.zonal_stats import tasks
from georiva.analysis.zonal_stats.models import BoundaryZonalStats
from georiva.core.models import Asset, Collection, Item
from georiva.core.tasks import prune_forecast_items
from georiva.core.tests.test_latest_run_retention import LatestRunCase
from georiva.ingestion.models import RunIngestion


class StatisticsOfKeptRunsTests(LatestRunCase):
    def setUp(self):
        super().setUp()
        cache.delete_pattern(tasks.redispatch_claim_key("*"))
        self.boundary = AdminBoundary.objects.create(
            name_0="Testland", gid_0="TST", level=1, geom=MultiPolygon(Polygon.from_bbox((-10, -10, 10, 10)))
        )
        Collection.objects.filter(pk=self.collection.pk).update(
            boundary_stats_levels=[1], boundary_stats_timing=Collection.BoundaryStatsTiming.ON_ARRIVAL
        )

    def compute(self):
        for item in Item.objects.filter(collection=self.collection):
            BoundaryZonalStats.objects.create(
                item=item, variable=self.tree["variable"], boundary=self.boundary, time=item.time, mean=1.0
            )

    def with_statistics(self):
        return set(BoundaryZonalStats.objects.values_list("item_id", flat=True))

    def test_the_previous_run_keeps_its_statistics_while_the_new_one_arrives(self):
        self.hold(0, 24, 48, closed=True)
        run = self.hold(1, 24, closed=False)
        self.compute()

        tasks.sweep_stale_boundary_stats()
        prune_forecast_items()

        self.assertEqual(self.with_statistics(), set(Item.objects.values_list("pk", flat=True)))
        self.assertEqual(self.held(), {0: 2, 1: 1})

        run.close(RunIngestion.Closer.QUIET_PERIOD)
        tasks.sweep_stale_boundary_stats()
        prune_forecast_items()

        self.assertEqual(self.with_statistics(), set(Item.objects.values_list("pk", flat=True)))
        self.assertEqual(self.held(), {1: 1})

    def test_the_latest_complete_run_is_told_from_the_items_not_from_which_have_statistics(self):
        """A run whose statistics are still to be computed is the latest all the same."""
        self.hold(0, 24, closed=True)
        self.compute()
        self.hold(1, 24, closed=True)

        tasks.sweep_stale_boundary_stats()

        self.assertEqual(self.with_statistics(), set())

    def test_statistics_missing_from_either_kept_run_are_computed_again(self):
        self.hold(0, 24, closed=True)
        self.hold(1, 24, closed=False)
        assets = [
            Asset.objects.create(
                item=item, variable=self.tree["variable"], href=f"{item.pk}.tif", format=Asset.Format.COG
            ).pk
            for item in Item.objects.filter(collection=self.collection)
        ]
        Asset.objects.filter(pk__in=assets).update(created=timezone.now() - timedelta(hours=1))

        with (
            mock.patch.object(tasks, "bookkeeping_backlog", return_value=0),
            mock.patch.object(tasks.compute_boundary_zonal_stats, "delay") as delay,
        ):
            tasks.sweep_missing_boundary_stats()

        self.assertCountEqual([call.args[0] for call in delay.call_args_list], assets)
