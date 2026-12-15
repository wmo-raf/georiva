"""Work already done is not done again (#981).

A level's shapes are parsed once per process until its boundaries are loaded
again, and an asset whose rows are up to date is neither read nor written.
"""

from datetime import timedelta
from unittest import mock

import numpy as np
from adminboundarymanager.models import AdminBoundary
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.management import call_command
from django.test import TestCase
from django.utils import timezone
from rasterio.transform import from_bounds

from georiva.analysis.zonal_stats import service, tasks
from georiva.analysis.zonal_stats.models import BoundaryZonalStats
from georiva.analysis.zonal_stats.wagtail_hooks import enqueue_zonal_stats_on_cog_save
from georiva.core.models import Asset, Collection, Variable
from georiva.organisations.testing import make_org_tree, make_organisation


def load_boundary(bbox=(-10, -10, 10, 10), level=1):
    return AdminBoundary.objects.create(
        name_0="Testland", gid_0="TST", level=level, geom=MultiPolygon(Polygon.from_bbox(bbox))
    )


class ComputeOnceTests(TestCase):
    def setUp(self):
        service._shapes_held.clear()
        self.addCleanup(service._shapes_held.clear)
        self.boundary = load_boundary()
        self.tree = make_org_tree(make_organisation("kenya"))
        self.tree["collection"].boundary_stats_levels = [1, 2]
        self.tree["collection"].boundary_stats_timing = Collection.BoundaryStatsTiming.ON_ARRIVAL
        self.tree["collection"].save()
        self.asset = self.tree["asset"]
        Asset.objects.filter(pk=self.asset.pk).update(format=Asset.Format.COG)
        self.value = 1.0
        patcher = mock.patch.object(service, "read_band", side_effect=self.read_band)
        self.read = patcher.start()
        self.addCleanup(patcher.stop)

    def read_band(self, location):
        data = np.full((40, 40), self.value, dtype="float32")
        return service.Band(data=data, transform=from_bounds(-20, -20, 20, 20, 40, 40), crs="EPSG:4326")

    def compute(self, **kwargs):
        tasks.compute_boundary_zonal_stats(self.asset.pk, **kwargs)

    def rewrite_asset(self):
        Asset.objects.get(pk=self.asset.pk).save()

    def means(self):
        return dict(BoundaryZonalStats.objects.values_list("boundary_id", "mean"))

    # -- shapes -------------------------------------------------------------

    def test_a_levels_shapes_are_parsed_once_for_two_assets(self):
        with mock.patch.object(service, "_shape_of", wraps=service._shape_of) as parsed:
            self.compute()
            self.rewrite_asset()
            self.compute()

        self.assertEqual(self.read.call_count, 2)
        self.assertEqual(parsed.call_count, 1)

    def test_a_boundary_load_is_noticed(self):
        self.compute()
        # As a loader does it: the old rows out, new ones in.
        self.boundary.delete()
        smaller = load_boundary((-5, -5, 5, 5))

        self.compute()

        row = BoundaryZonalStats.objects.get()
        self.assertEqual((row.boundary_id, row.count), (smaller.pk, 100))

    # -- rows up to date ------------------------------------------------------

    def test_an_asset_with_current_rows_is_not_computed_again(self):
        self.compute()
        self.value = 2.0
        self.compute()

        self.assertEqual(self.read.call_count, 1)
        self.assertEqual(self.means(), {self.boundary.pk: 1.0})

    def test_a_rewritten_asset_is_computed_again(self):
        self.compute()
        self.rewrite_asset()
        self.value = 2.0
        self.compute()

        self.assertEqual(self.means(), {self.boundary.pk: 2.0})

    def test_an_asset_rewritten_while_it_was_computed_is_computed_again(self):
        def rewritten_after_the_read(location):
            band = self.read_band(location)
            self.rewrite_asset()
            return band

        self.read.side_effect = rewritten_after_the_read
        self.compute()
        self.read.side_effect = self.read_band
        self.value = 2.0
        self.compute()  # the rewrite's own run

        self.assertEqual(self.means(), {self.boundary.pk: 2.0})

    def test_a_level_loaded_since_is_computed(self):
        self.compute()
        second = load_boundary((-5, -5, 5, 5), level=2)
        self.compute()

        self.assertEqual(set(self.means()), {self.boundary.pk, second.pk})

    def test_no_boundary_at_the_levels_reads_nothing(self):
        AdminBoundary.objects.all().delete()
        self.compute()

        self.read.assert_not_called()

    def test_overwrite_computes_all_the_same(self):
        self.compute()
        self.value = 2.0
        self.compute(overwrite=True)

        self.assertEqual(self.means(), {self.boundary.pk: 2.0})

    # -- the command ----------------------------------------------------------

    def command(self, *flags):
        catalog, collection = self.tree["catalog"], self.tree["collection"]
        call_command(
            "compute_boundary_stats",
            *flags,
            collection=f"kenya/{catalog.slug}/{collection.slug}",
            stdout=mock.Mock(),
        )

    def test_the_command_skips_current_rows_unless_told_to_overwrite(self):
        self.command("--sync")
        self.value = 2.0
        self.command("--sync")
        self.assertEqual(self.means(), {self.boundary.pk: 1.0})

        self.command("--sync", "--overwrite")
        self.assertEqual(self.means(), {self.boundary.pk: 2.0})

    def test_the_command_hands_overwrite_to_the_task(self):
        with mock.patch.object(tasks.compute_boundary_zonal_stats, "delay") as delay:
            self.command("--overwrite")
        delay.assert_called_once_with(self.asset.pk, overwrite=True, asked=True)

    def switch(self, **fields):
        Collection.objects.filter(pk=self.tree["collection"].pk).update(**fields)

    def command_over_all(self):
        call_command("compute_boundary_stats", "--all", "--sync", stdout=mock.Mock())

    def test_the_command_computes_a_collection_named_though_it_is_off(self):
        self.switch(boundary_stats_timing=Collection.BoundaryStatsTiming.OFF)

        self.command("--sync")

        self.assertEqual(self.means(), {self.boundary.pk: 1.0})

    def test_a_run_queued_before_the_collection_switched_away_computes_nothing(self):
        for timing in (Collection.BoundaryStatsTiming.OFF, Collection.BoundaryStatsTiming.ON_VIEW):
            self.switch(boundary_stats_timing=timing)
            self.compute()
            self.assertEqual(self.means(), {}, timing)
        self.read.assert_not_called()

    # -- a Variable's own switch (#995) ---------------------------------------

    def switch_variable(self, on):
        Variable.objects.filter(pk=self.tree["variable"].pk).update(has_area_map=on)

    def saved_cog(self):
        """The asset pks enqueued when the COG is saved as the pipeline saves it."""
        asset = Asset.objects.get(pk=self.asset.pk)
        with (
            mock.patch.object(tasks.compute_boundary_zonal_stats, "delay") as delay,
            self.captureOnCommitCallbacks(execute=True),
        ):
            enqueue_zonal_stats_on_cog_save(asset)
        return [call.args[0] for call in delay.call_args_list]

    def test_an_arriving_cog_of_a_variable_that_is_off_is_not_enqueued(self):
        self.assertEqual(self.saved_cog(), [self.asset.pk])

        self.switch_variable(on=False)
        self.assertEqual(self.saved_cog(), [])

    def test_a_run_queued_before_its_variable_was_turned_off_computes_nothing(self):
        self.switch_variable(on=False)

        self.compute()
        self.compute(asked=True, overwrite=True)

        self.read.assert_not_called()

    def test_the_command_leaves_out_a_variable_that_is_off_even_when_named(self):
        self.switch_variable(on=False)

        self.command("--sync")
        self.command("--sync", "--variable", self.tree["variable"].slug)
        self.command_over_all()
        with mock.patch.object(tasks.compute_boundary_zonal_stats, "delay") as delay:
            self.command()

        self.read.assert_not_called()
        delay.assert_not_called()

    def test_turning_it_off_and_on_again_keeps_rows_that_are_not_computed_again(self):
        self.compute()
        self.switch_variable(on=False)
        self.compute()
        self.assertEqual(self.means(), {self.boundary.pk: 1.0})

        self.switch_variable(on=True)
        self.compute()
        self.assertEqual(self.read.call_count, 1)

    def test_the_command_computes_what_was_written_before_it_was_turned_on(self):
        Variable.objects.filter(pk=self.tree["variable"].pk).update(area_map_since=timezone.now() + timedelta(days=1))

        self.command("--sync")

        self.assertEqual(self.means(), {self.boundary.pk: 1.0})

    def test_a_run_the_command_queued_computes_a_collection_that_is_off(self):
        self.switch(boundary_stats_timing=Collection.BoundaryStatsTiming.OFF)

        with mock.patch.object(
            tasks.compute_boundary_zonal_stats, "delay", side_effect=tasks.compute_boundary_zonal_stats
        ):
            self.command()

        self.assertEqual(self.means(), {self.boundary.pk: 1.0})

    def test_the_command_over_all_leaves_out_a_collection_that_is_off(self):
        self.switch(boundary_stats_timing=Collection.BoundaryStatsTiming.OFF)
        self.command_over_all()
        self.assertEqual(self.means(), {})

        self.switch(boundary_stats_timing=Collection.BoundaryStatsTiming.ON_ARRIVAL)
        self.command_over_all()
        self.assertEqual(self.means(), {self.boundary.pk: 1.0})
