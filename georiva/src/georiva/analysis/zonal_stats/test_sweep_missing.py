"""``sweep_missing_boundary_stats`` — the recovery path for a dropped run (#402).

The absence of ``BoundaryZonalStats`` rows for a COG asset is the signal, so
each test builds a collection with a COG asset and asks which assets the sweep
re-dispatches.
"""

from datetime import UTC, datetime, timedelta
from unittest import mock

from adminboundarymanager.models import AdminBoundary
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.cache import cache
from django.test import TestCase, override_settings
from django.utils import timezone

from georiva.analysis.zonal_stats import tasks
from georiva.analysis.zonal_stats.models import BoundaryZonalStats
from georiva.core.models import Asset, Collection, Item, Variable
from georiva.ingestion.models import RunIngestion
from georiva.organisations.testing import make_org_tree, make_organisation

DELAY = "georiva.analysis.zonal_stats.tasks.compute_boundary_zonal_stats.delay"


class SweepMissingBoundaryStatsTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.boundary = AdminBoundary.objects.create(
            name_0="Testland",
            gid_0="TST",
            level=1,
            geom=MultiPolygon(Polygon.from_bbox((-10, -10, 10, 10))),
        )
        cls.tree = make_org_tree(make_organisation("kenya"))
        cls.collection = cls.tree["collection"]
        cls.collection.boundary_stats_levels = [1]
        cls.collection.boundary_stats_timing = Collection.BoundaryStatsTiming.ON_ARRIVAL
        cls.collection.save()
        # The tree's own item sits in March; a hypertable cannot move a row
        # across chunks, so replace it rather than re-time it.
        cls.tree["item"].delete()
        cls.item = Item.objects.create(collection=cls.collection, time=timezone.now() - timedelta(days=1))
        cls.asset = Asset.objects.create(
            item=cls.item, variable=cls.tree["variable"], href="x.tif", format=Asset.Format.COG
        )
        cls.age(cls.asset, minutes=60)

    def setUp(self):
        # A claim outlives the test's transaction, and the run: the worker's Redis
        # database is not emptied between runs, and a later run can hand a new
        # asset the pk an earlier run claimed (#869). Clear every claim, not just
        # the shared asset's.
        cache.delete_pattern(tasks.redispatch_claim_key("*"))
        self.waiting(0)

    def waiting(self, messages):
        """Say how many messages wait on the bookkeeping queue."""
        patcher = mock.patch.object(tasks, "bookkeeping_backlog", return_value=messages)
        patcher.start()
        self.addCleanup(patcher.stop)

    @staticmethod
    def age(asset, *, minutes):
        Asset.objects.filter(pk=asset.pk).update(created=timezone.now() - timedelta(minutes=minutes))

    def sweep(self):
        with mock.patch(DELAY) as delay:
            tasks.sweep_missing_boundary_stats()
        return [call.args[0] for call in delay.call_args_list]

    def give_stats(self):
        BoundaryZonalStats.objects.create(
            item=self.item, variable=self.tree["variable"], boundary=self.boundary, time=self.item.time, mean=1.0
        )

    def test_an_asset_with_no_rows_is_redispatched(self):
        self.assertEqual(self.sweep(), [self.asset.pk])

    def test_an_asset_with_rows_is_left_alone(self):
        self.give_stats()
        self.assertEqual(self.sweep(), [])

    def test_an_asset_saved_after_its_rows_is_left_alone(self):
        # Staleness is the harvest's recovery to judge (#717): a local asset
        # is recomputed by its own save.
        self.give_stats()
        Asset.objects.filter(pk=self.asset.pk).update(modified=timezone.now() + timedelta(minutes=5))
        self.assertEqual(self.sweep(), [])

    def test_a_just_saved_asset_is_given_time_for_its_own_run(self):
        self.age(self.asset, minutes=1)
        self.assertEqual(self.sweep(), [])

    def test_history_beyond_the_window_is_not_scanned(self):
        self.item.delete()
        old = Item.objects.create(collection=self.collection, time=timezone.now() - timedelta(days=30))
        old_asset = Asset.objects.create(
            item=old, variable=self.tree["variable"], href="o.tif", format=Asset.Format.COG
        )
        self.age(old_asset, minutes=60)
        self.assertEqual(self.sweep(), [])

    def test_a_collection_without_levels_is_skipped(self):
        self.collection.boundary_stats_levels = []
        self.collection.save()
        self.assertEqual(self.sweep(), [])

    def test_a_collection_computing_on_view_is_skipped(self):
        self.collection.boundary_stats_timing = Collection.BoundaryStatsTiming.ON_VIEW
        self.collection.save()
        self.assertEqual(self.sweep(), [])

    def test_what_was_written_before_the_switch_to_on_arrival_is_skipped(self):
        """Switching starts no backfill (ADR 0065 §4): older data is computed when viewed."""
        self.collection.boundary_stats_on_arrival_since = timezone.now() + timedelta(minutes=1)
        self.collection.save()
        self.assertEqual(self.sweep(), [])

        self.collection.boundary_stats_on_arrival_since = timezone.now() - timedelta(days=2)
        self.collection.save()
        self.assertEqual(self.sweep(), [self.asset.pk])

    def test_a_collection_switched_off_is_skipped(self):
        self.collection.boundary_stats_timing = Collection.BoundaryStatsTiming.OFF
        self.collection.save()
        self.assertEqual(self.sweep(), [])

    # -- a Variable's own switch (#995) ----------------------------------------

    def add_rainfall(self):
        """A second Variable with a COG of the same Item, missing its statistics too."""
        unit = self.tree["variable"].unit
        rainfall = Variable.objects.create(
            collection=self.collection, name="Rainfall", slug="rainfall", source_unit=unit, unit=unit
        )
        asset = Asset.objects.create(item=self.item, variable=rainfall, href="r.tif", format=Asset.Format.COG)
        self.age(asset, minutes=60)
        return asset

    def switch_variable(self, **fields):
        Variable.objects.filter(pk=self.tree["variable"].pk).update(**fields)

    def test_a_variable_that_is_off_is_left_out_and_the_others_are_not(self):
        rainfall = self.add_rainfall()
        self.switch_variable(has_area_map=False)

        self.assertEqual(self.sweep(), [rainfall.pk])

    def test_what_was_written_before_a_variable_was_turned_on_is_owed_by_the_others_only(self):
        rainfall = self.add_rainfall()
        self.switch_variable(area_map_since=timezone.now() + timedelta(minutes=1))
        self.assertEqual(self.sweep(), [rainfall.pk])

        self.switch_variable(area_map_since=timezone.now() - timedelta(days=2))
        self.assertEqual(self.sweep(), [self.asset.pk])  # rainfall's is claimed

    def test_levels_with_no_boundaries_loaded_are_skipped(self):
        """Otherwise every pass would re-dispatch a run that can write nothing."""
        AdminBoundary.objects.all().delete()
        self.assertEqual(self.sweep(), [])

    def test_a_non_cog_asset_is_ignored(self):
        Asset.objects.filter(pk=self.asset.pk).update(format=Asset.Format.PNG)
        self.assertEqual(self.sweep(), [])

    def test_a_past_forecast_the_pruner_would_delete_is_not_recomputed(self):
        self.collection.is_forecast = True
        self.collection.retain_past_forecasts = False
        self.collection.save()
        self.assertEqual(self.sweep(), [])

    def test_a_superseded_run_the_pruner_would_delete_is_not_recomputed(self):
        self.collection.is_forecast = True
        self.collection.retain_past_forecasts = True
        self.collection.retain_latest_run_only = True
        self.collection.save()
        Item.objects.filter(pk=self.item.pk).update(reference_time=datetime(2026, 1, 1, tzinfo=UTC))
        newer = Item.objects.create(
            collection=self.collection,
            time=timezone.now() + timedelta(days=1),
            reference_time=datetime(2026, 1, 2, tzinfo=UTC),
        )
        newer_asset = Asset.objects.create(
            item=newer, variable=self.tree["variable"], href="y.tif", format=Asset.Format.COG
        )
        self.age(newer_asset, minutes=60)
        run, _ = RunIngestion.record_file(self.collection, newer.reference_time)
        run.close(RunIngestion.Closer.MANUAL)
        self.assertEqual(self.sweep(), [newer_asset.pk])

    def test_an_inactive_collection_is_skipped(self):
        self.collection.is_active = False
        self.collection.save()
        self.assertEqual(self.sweep(), [])

    def test_one_failed_enqueue_does_not_stop_the_pass(self):
        with mock.patch(DELAY, side_effect=RuntimeError("broker down")):
            tasks.sweep_missing_boundary_stats()  # must not raise

    def test_a_backed_up_queue_is_not_handed_the_same_asset_every_pass(self):
        self.assertEqual(self.sweep(), [self.asset.pk])
        self.assertEqual(self.sweep(), [])

    @override_settings(GEORIVA_ZONAL_STATS_SWEEP_MAX_BACKLOG=10)
    def test_a_deep_queue_is_given_nothing_until_it_drains(self):
        self.waiting(11)
        self.assertEqual(self.sweep(), [])
        self.waiting(10)
        self.assertEqual(self.sweep(), [self.asset.pk])

    def test_a_queue_whose_length_is_unknown_does_not_stop_the_sweep(self):
        self.waiting(None)
        self.assertEqual(self.sweep(), [self.asset.pk])

    def test_a_run_that_died_between_levels_is_recovered(self):
        AdminBoundary.objects.create(
            name_0="Testland",
            gid_0="TST",
            level=2,
            geom=MultiPolygon(Polygon.from_bbox((-5, -5, 5, 5))),
        )
        self.collection.boundary_stats_levels = [1, 2]
        self.collection.save()
        self.give_stats()  # level 1 written, level 2 never was
        self.assertEqual(self.sweep(), [self.asset.pk])


class BookkeepingBacklogTests(TestCase):
    """The length comes from the broker's own list, under the queue's name."""

    def broker(self, llen):
        connection = mock.MagicMock()
        connection.__enter__.return_value.default_channel.client.llen = llen
        return mock.patch.object(tasks.app, "connection_for_read", return_value=connection)

    def test_it_is_the_length_of_the_bookkeeping_queue(self):
        with self.broker(lambda name: {"georiva-bookkeeping": 7}[name]):
            self.assertEqual(tasks.bookkeeping_backlog(), 7)

    def test_a_broker_that_does_not_answer_gives_no_length(self):
        with self.broker(mock.Mock(side_effect=ConnectionError("down"))):
            self.assertIsNone(tasks.bookkeeping_backlog())


class ComputeRetryTests(TestCase):
    """Only failures a retry can cure are retried; the sweep covers the rest."""

    @classmethod
    def setUpTestData(cls):
        AdminBoundary.objects.create(
            name_0="Testland",
            gid_0="TST",
            level=1,
            geom=MultiPolygon(Polygon.from_bbox((-10, -10, 10, 10))),
        )
        tree = make_org_tree(make_organisation("kenya"))
        tree["collection"].boundary_stats_levels = [1]
        tree["collection"].boundary_stats_timing = Collection.BoundaryStatsTiming.ON_ARRIVAL
        tree["collection"].save()
        Asset.objects.filter(pk=tree["asset"].pk).update(format=Asset.Format.COG)
        cls.asset = tree["asset"]

    def run_task(self, failure, *, reading=False):
        """Run the task with ``failure`` raised while computing — or, with
        ``reading``, while opening and reading the COG (ADR 0043 §7)."""
        from celery.exceptions import Retry

        service = "georiva.analysis.zonal_stats.service"
        read = {"side_effect": failure} if reading else {"return_value": mock.Mock()}
        compute = {"return_value": []} if reading else {"side_effect": failure}
        with (
            mock.patch(f"{service}.read_band", **read),
            mock.patch(f"{service}.compute_stats_from_band", **compute),
            mock.patch.object(tasks.compute_boundary_zonal_stats, "retry", side_effect=Retry()) as retry,
        ):
            try:
                tasks.compute_boundary_zonal_stats(self.asset.pk)
            except Retry:
                return retry.called, None
            except Exception as exc:
                return retry.called, exc
        return retry.called, None

    def test_a_transient_failure_is_retried(self):
        from django.db import OperationalError

        retried, _ = self.run_task(OperationalError("connection dropped"))
        self.assertTrue(retried)

    def test_an_unreadable_cog_is_not_retried(self):
        from rasterio.errors import RasterioIOError

        retried, raised = self.run_task(RasterioIOError("not a tiff"))
        self.assertFalse(retried)
        self.assertIsInstance(raised, RasterioIOError)

    def test_a_cog_that_cannot_be_opened_is_not_retried(self):
        from rasterio.errors import RasterioIOError

        retried, raised = self.run_task(RasterioIOError("not a tiff"), reading=True)
        self.assertFalse(retried)
        self.assertIsInstance(raised, RasterioIOError)

    def test_an_io_failure_while_reading_is_retried(self):
        retried, _ = self.run_task(ConnectionResetError("upstream reset"), reading=True)
        self.assertTrue(retried)
