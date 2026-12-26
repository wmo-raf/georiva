"""
Engine tests — a live derived product's unit run through run()/run_unit(), on small
real rasters, asserting on the records it produces.
"""

import copy
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import numpy as np
from django.utils import timezone

from georiva.core.models import Asset, Item
from georiva.processing import products
from georiva.processing.engine import run
from georiva.processing.models import DerivationLink, DerivationRun
from georiva.processing.units import OutputAsset, unit_hash

from .workflow_data import LiveMeanTemperature, reduce_over_t


def _mock_writer():
    w = MagicMock()
    w.bucket.save.side_effect = lambda path, data: path
    w.write_cog.side_effect = lambda arr, path, *a, **k: (path, None)
    return w


class UnitThroughTheEngineTests(LiveMeanTemperature):
    def test_a_unit_produces_a_cog_asset_and_a_link_per_input(self):
        result = self.run_unit()

        self.assertEqual(result.status, "completed")
        item = Item.objects.get(pk=result.item_id)
        self.product.refresh_from_db()
        self.assertEqual(item.collection, self.product.output_collection)
        self.assertEqual(item.time, datetime(2026, 1, 1, tzinfo=UTC))

        # A served COG (data role) — visuals are derived on demand (ADR 0021).
        cog = item.assets.get()
        self.assertEqual((cog.format, cog.roles), (Asset.Format.COG, ["data"]))

        links = DerivationLink.objects.filter(derived_item=item)
        self.assertEqual(sorted(link.source_item_id for link in links), sorted(i.pk for i in self.items))
        self.assertEqual(
            {(link.engine_type, link.digest, link.input_hash) for link in links},
            {(self.engine_type, self.product.published_digest, result.input_hash)},
        )

    def test_an_item_made_again_says_when(self):
        """STAC's ``updated`` and the item page's "Updated" are the Item's own ``modified``."""
        item = Item.objects.get(pk=self.run_unit().item_id)
        Item.objects.filter(pk=item.pk).update(modified=datetime(2026, 1, 9, tzinfo=UTC), properties={})
        before = timezone.now()

        self.assertEqual(self.run_unit().item_id, item.pk)

        item.refresh_from_db()
        self.assertGreaterEqual(item.modified, before)

    def test_derivation_run_records_lifecycle(self):
        result = self.run_unit()
        run_rec = DerivationRun.objects.get(engine_type=self.engine_type)
        self.assertEqual(run_rec.status, DerivationRun.Status.COMPLETED)
        self.assertEqual(run_rec.produced_item_id, result.item_id)
        self.assertEqual(run_rec.input_hash, result.input_hash)

    def test_second_concurrent_acquire_is_blocked_by_lock(self):
        uhash = unit_hash(self.unit)
        first = DerivationRun.acquire(engine_type=self.engine_type, digest="1", unit_key=self.unit, unit_hash=uhash)
        self.assertIsNotNone(first)
        second = DerivationRun.acquire(engine_type=self.engine_type, digest="1", unit_key=self.unit, unit_hash=uhash)
        self.assertIsNone(second)

    def test_rerun_unchanged_inputs_is_noop(self):
        self.assertEqual(self.run_unit().status, "completed")

        self.assertEqual(self.run_unit().status, "skipped")

        self.assertEqual(Item.objects.filter(collection__derived_by=self.engine_type).count(), 1)

    def test_changed_checksum_recomputes_in_place(self):
        first = self.run_unit()
        Asset.objects.filter(item=self.items[0]).update(checksum="DIFFERENT")

        second = self.run_unit()

        self.assertEqual(second.status, "completed")
        self.assertNotEqual(second.input_hash, first.input_hash)
        # Overwrite in place — still one item, one link per input.
        self.assertEqual(second.item_id, first.item_id)
        self.assertEqual(DerivationLink.objects.filter(derived_item_id=second.item_id).count(), 3)
        item = Item.objects.get(pk=second.item_id)
        self.assertEqual(item.properties["derivation"]["input_hash"], second.input_hash)

    def republish(self, graph):
        products.edit(self.product, graph=graph)
        products.publish(self.product)
        self.engine = products.product_units(self.engine_type)

    def test_an_output_made_as_areas_keeps_no_raster_of_the_workflow_before(self):
        """The Item says what is true of what it holds now, and the raster's file goes with it (#1078)."""
        item = Item.objects.get(pk=self.run_unit().item_id)
        raster = item.assets.get()
        graph = copy.deepcopy(self.product.graph)
        nodes = graph["process_graph"]
        nodes["reduce"].pop("result")
        nodes["areas"] = {
            "process_id": "contour_areas",
            "arguments": {"data": {"from_node": "reduce"}, "levels": [0]},
            "result": True,
        }
        self.republish(graph)

        deleting = patch("georiva.core.storage.asset_deletion.dispatch")
        with deleting as deleted, self.captureOnCommitCallbacks(execute=True):
            self.assertEqual(self.run_unit().item_id, item.pk)

        self.assertEqual([a.format for a in item.assets.all()], [Asset.Format.GEOJSON])
        self.assertIn(raster.href, {href for call in deleted.call_args_list for href in call.args[0]})
        item.refresh_from_db()
        self.assertEqual((item.width, item.height), (None, None))
        self.assertEqual(item.bounds, item.assets.get().extent)

    def test_an_output_made_again_keeps_its_asset(self):
        first = Item.objects.get(pk=self.run_unit().item_id).assets.get()
        self.republish(reduce_over_t("max", units="degC"))

        self.assertEqual(Item.objects.get(pk=self.run_unit().item_id).assets.get().pk, first.pk)

    def test_dispatch_fans_out_one_task_per_unit(self):
        units = [self.unit, {**self.unit, "n": 2}]
        with patch("georiva.processing.tasks.run_unit_task") as task:
            run(self.engine, {"units": units}, dispatch=True, origin=self.engine_type)
        self.assertEqual(task.delay.call_count, 2)
        self.assertEqual(
            [(c.kwargs["engine_type"], c.kwargs["unit"], c.kwargs["origin"]) for c in task.delay.call_args_list],
            [(self.engine_type, unit, self.engine_type) for unit in units],
        )

    def test_run_unit_expands_the_derived_collections_extent(self):
        result = self.run_unit()

        collection = Item.objects.get(pk=result.item_id).collection
        self.assertEqual(collection.bounds, [30.0, -2.0, 35.0, 2.0])
        self.assertEqual(collection.time_start, datetime(2026, 1, 1, tzinfo=UTC))

    def rebuild_over(self, bounds):
        """Build the unit, then again after its output was recorded over ``bounds``; the recalculations asked."""
        item = Item.objects.get(pk=self.run_unit().item_id)
        Item.objects.filter(pk=item.pk).update(bounds=bounds)
        item.collection.widen_extent(item.time, item.time, bounds)
        Asset.objects.filter(item=self.items[0]).update(checksum="DIFFERENT")
        with (
            patch("georiva.core.tasks.recalculate_extents.delay") as delay,
            self.captureOnCommitCallbacks(execute=True),
        ):
            self.assertEqual(self.run_unit().status, "completed")
        return item.collection, delay

    def test_a_unit_rebuilt_over_a_smaller_area_asks_for_its_collections_extent(self):
        collection, delay = self.rebuild_over([20.0, -9.0, 50.0, 9.0])

        delay.assert_called_once_with([collection.pk])
        self.assertTrue(collection.recalculate_extent())
        self.assertEqual(collection.bounds, [30.0, -2.0, 35.0, 2.0])

    def test_a_unit_rebuilt_over_the_same_area_asks_nothing(self):
        _, delay = self.rebuild_over([30.0, -2.0, 35.0, 2.0])

        delay.assert_not_called()

    def test_nor_does_one_in_a_clipped_catalog(self):
        """Its Item is first registered over the whole grid, then over what was cut from it."""

        def cropped(materializer, data, bounds, clipper, crs="EPSG:4326"):
            return data, [31.0, -1.0, 34.0, 1.0]

        with (
            patch("georiva.processing.engine.catalog_clipper", return_value=MagicMock(is_active=False)),
            patch("georiva.ingestion.materialization.AssetMaterializer.clip_array", cropped),
        ):
            collection, delay = self.rebuild_over([31.0, -1.0, 34.0, 1.0])

        self.assertEqual(collection.items.get().bounds, [31.0, -1.0, 34.0, 1.0])
        delay.assert_not_called()


class OriginTests(LiveMeanTemperature):
    def test_run_unit_stamps_origin_on_the_derivation_run(self):
        self.run_unit(origin=self.engine_type)
        self.assertEqual(DerivationRun.objects.get().origin, self.engine_type)

    def test_re_running_without_origin_keeps_the_existing_stamp(self):
        self.run_unit(origin=self.engine_type)
        Asset.objects.filter(item=self.items[0]).update(checksum="DIFFERENT")

        self.run_unit()

        self.assertEqual(DerivationRun.objects.get().origin, self.engine_type)


class RegisterAssetMaterializationTests(LiveMeanTemperature):
    """An array OutputAsset materializes the served COG through the shared AssetMaterializer."""

    def test_cog_output_asset_materializes_cog(self):
        from georiva.ingestion.materialization import AssetMaterializer
        from georiva.processing.engine import _register_asset

        writer = _mock_writer()
        item = Item.objects.create(collection=self.collection, time=datetime(2020, 1, 1, tzinfo=UTC))
        data = np.full((3, 2), 12.0, dtype="float32")

        assets = _register_asset(
            item,
            OutputAsset(variable=self.variable, array=data, bounds=[0, 0, 1, 1], width=2, height=3),
            writer,
            AssetMaterializer(writer),
        )

        writer.write_cog.assert_called_once()
        self.assertEqual({a.format for a in assets}, {Asset.Format.COG})
        # The grid the array was written with, on its asset and on the item that holds no other.
        self.assertEqual((assets[0].raster_bounds, assets[0].width, assets[0].height), ([0, 0, 1, 1], 2, 3))
        self.assertEqual((item.bounds, item.width, item.height), ([0, 0, 1, 1], 2, 3))


class AssetOutputPathTests(LiveMeanTemperature):
    """Derived assets use the SAME path scheme as ingestion:
    {org}/{cat}/{coll}/{var}/{Y}/{MM}/{DD}/{var}_{HHMMSS}[__ref{...}].{ext}."""

    def test_non_forecast_asset_path_matches_the_ingestion_scheme(self):
        from georiva.processing.engine import _asset_output_path

        item = Item.objects.create(collection=self.collection, time=datetime(2026, 5, 1, tzinfo=UTC))

        self.assertEqual(
            _asset_output_path(item, self.variable, "cog"), "kenya/models/daily/t2m/2026/05/01/t2m_000000.tif"
        )
        self.assertEqual(
            _asset_output_path(item, self.variable, "geojson"),
            "kenya/models/daily/t2m/2026/05/01/t2m_000000.geojson",
        )

    def test_forecast_asset_path_carries_the_reference_time(self):
        from georiva.processing.engine import _asset_output_path

        item = Item.objects.create(
            collection=self.collection,
            time=datetime(2026, 5, 1, 6, tzinfo=UTC),
            reference_time=datetime(2026, 5, 1, tzinfo=UTC),
        )
        path = _asset_output_path(item, self.variable, "cog")
        self.assertEqual(path, "kenya/models/daily/t2m/2026/05/01/t2m_060000__ref20260501T000000.tif")


class SoftTimeLimitReleasesLockTests(LiveMeanTemperature):
    """When a unit hits the Celery soft time limit, SoftTimeLimitExceeded is
    raised inside run_unit; it's caught, the run is marked FAILED, and the lock
    is released immediately — so a slow/hung unit recovers at once rather than
    holding its lock until LOCK_TIMEOUT."""

    def test_soft_time_limit_marks_the_run_failed_and_frees_the_lock(self):
        from celery.exceptions import SoftTimeLimitExceeded

        with patch("georiva.processing.workflows.run.run_graph", side_effect=SoftTimeLimitExceeded()):
            with self.assertRaises(SoftTimeLimitExceeded):
                self.run_unit()

        run_rec = DerivationRun.objects.get(engine_type=self.engine_type)
        self.assertEqual(run_rec.status, DerivationRun.Status.FAILED)
        self.assertFalse(run_rec.is_stale)


class GlobalGridBoundsTests(LiveMeanTemperature):
    """A global field whose cell centres sit on the poles (a 0.25° forecast's 721 rows): its cells' edges
    are half a cell past them, and an Item's bounds must still be a place on Earth for the map."""

    def global_result(self):
        import xarray as xr

        y = np.linspace(90.0, -90.0, 19)
        x = np.arange(-180.0, 180.0, 10.0)
        return xr.DataArray(
            np.full((len(y), len(x)), 1.5, dtype="float32"),
            dims=("y", "x"),
            coords={"y": y, "x": x},
            attrs={"units": "degC"},
        )

    def test_the_output_items_bounds_are_within_longitude_and_latitude(self):
        with patch("georiva.processing.workflows.run.run_graph", return_value=self.global_result()):
            self.run_unit()

        self.product.refresh_from_db()
        item = Item.objects.get(collection=self.product.output_collection)
        west, south, east, north = item.bounds
        self.assertEqual((west, south, north), (-180.0, -90.0, 90.0))
        self.assertAlmostEqual(east, 175.0)
        self.assertEqual((item.width, item.height), (36, 19))

    def test_the_outputs_cells_are_where_the_result_had_them(self):
        """Only the Item's bounds are cut: the COG keeps each cell's centre (#1074)."""
        with patch("georiva.processing.workflows.run.run_graph", return_value=self.global_result()):
            self.run_unit()

        self.product.refresh_from_db()
        item = Item.objects.get(collection=self.product.output_collection)
        with item.assets.get().location.open_raster() as cog:
            self.assertEqual(tuple(cog.bounds), (-185.0, -95.0, 175.0, 95.0))
        self.assertEqual(item.grid_bounds, [-185.0, -95.0, 175.0, 95.0])

    def test_a_unit_run_again_on_a_finer_grid_says_its_new_size(self):
        """#1074, bug 33: the Item is updated in place, its grid with it."""
        with patch("georiva.processing.workflows.run.run_graph", return_value=self.global_result()):
            self.run_unit()
        Asset.objects.filter(item=self.items[0]).update(checksum="DIFFERENT")
        finer = self.global_result().interp(y=np.linspace(90.0, -90.0, 37), x=np.arange(-180.0, 175.0, 5.0))

        with patch("georiva.processing.workflows.run.run_graph", return_value=finer):
            self.assertEqual(self.run_unit().status, "completed")

        self.product.refresh_from_db()
        item = Item.objects.get(collection=self.product.output_collection)
        with item.assets.get().location.open_raster() as cog:
            self.assertEqual((cog.width, cog.height), (71, 37))
            self.assertEqual((item.width, item.height), (cog.width, cog.height))
            self.assertEqual(item.grid_bounds, list(cog.bounds))
