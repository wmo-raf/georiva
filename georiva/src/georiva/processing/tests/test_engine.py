"""
Engine tests — recipes are exercised *through* run()/run_unit(), with storage
and the AssetWriter mocked. Mirrors sources/tests/test_loader_fetchrun.py
(mock I/O, assert on produced records).
"""

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

from django.test import TestCase

from georiva.core.models import Asset, Catalog, Collection, Item, Unit, Variable
from georiva.organisations.testing import make_organisation
from georiva.processing.engine import run, run_unit
from georiva.processing.models import DerivationLink, DerivationRun
from georiva.processing.recipe import (
    SOURCE_UNIT,
    BaseRecipe,
    OutputAsset,
    OutputItem,
    ResolvedInput,
)
from georiva.processing.tests.recipes import CopyRecipe


def _mock_writer():
    w = MagicMock()
    w.bucket.save.side_effect = lambda path, data: path
    w.write_cog.side_effect = lambda arr, path, *a, **k: (path, None)
    return w


class _CopyFixture(TestCase):
    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CMIP6", slug="cmip6", file_format="geotiff"
        )
        self.pub_col = Collection.objects.create(catalog=self.catalog, slug="tas", name="tas")
        self.unit = Unit.objects.create(name="Celsius", symbol="C")
        self.variable = Variable.objects.create(
            collection=self.pub_col,
            slug="tas",
            name="tas",
            source_unit=self.unit,
            unit=self.unit,
            value_min=0,
            value_max=50,
        )
        self.src_col = Collection.objects.create(catalog=self.catalog, slug="tas-raw", name="tas raw")
        self.src_var = Variable.objects.create(
            collection=self.src_col,
            slug="tas",
            name="tas",
            source_unit=self.unit,
            unit=self.unit,
            value_min=0,
            value_max=50,
        )
        self.src_item = Item.objects.create(
            collection=self.src_col,
            time=datetime(2020, 1, 1, tzinfo=UTC),
            bounds=[0, 0, 1, 1],
            crs="EPSG:4326",
            width=10,
            height=10,
        )
        self.src_asset = Asset.objects.create(
            item=self.src_item,
            variable=self.src_var,
            href="test-org/cmip6/tas-raw/tas/2020/01/01/tas_000000.tif",
            roles=["data"],
            format=Asset.Format.COG,
            checksum="abc123",
        )

    def _unit(self):
        return {"item_id": self.src_item.pk}

    def _run_copy(self):
        import numpy as np

        data = np.full((10, 10), 5.0, dtype="float32")
        with patch.object(
            CopyRecipe,
            "read_raster",
            return_value=(data, [0, 0, 1, 1], "EPSG:4326", 10, 10),
        ):
            return run_unit(CopyRecipe(), self._unit(), writer=_mock_writer())


class CopyThroughEngineTests(_CopyFixture):
    def test_a_unit_produces_a_cog_asset_and_a_link(self):

        result = self._run_copy()

        self.assertEqual(result.status, "completed")
        item = Item.objects.get(pk=result.item_id)
        self.assertEqual(item.collection, self.pub_col)
        self.assertEqual(item.time, datetime(2020, 1, 1, tzinfo=UTC))

        # A served COG (data role) — visuals are derived on demand (ADR 0021).
        cog = item.assets.get(format=Asset.Format.COG)
        self.assertEqual(cog.variable, self.variable)
        self.assertEqual(cog.roles, ["data"])
        self.assertFalse(item.assets.filter(format=Asset.Format.PNG).exists())

        link = DerivationLink.objects.get(derived_item=item)
        self.assertEqual(link.source_item, self.src_item)
        self.assertEqual(link.recipe_id, "copy")
        self.assertEqual(link.recipe_version, "4")
        self.assertEqual(link.input_hash, result.input_hash)

    def test_derivation_run_records_lifecycle(self):
        result = self._run_copy()
        run_rec = DerivationRun.objects.get(recipe_type="copy")
        self.assertEqual(run_rec.status, DerivationRun.Status.COMPLETED)
        self.assertEqual(run_rec.produced_item_id, result.item_id)
        self.assertEqual(run_rec.input_hash, result.input_hash)

    def test_second_concurrent_acquire_is_blocked_by_lock(self):
        # First acquire takes the lock and leaves it RUNNING (not released).
        from georiva.processing.recipe import unit_hash

        uhash = unit_hash(self._unit())
        first = DerivationRun.acquire(
            recipe_type="copy",
            recipe_version="1",
            unit_key=self._unit(),
            unit_hash=uhash,
        )
        self.assertIsNotNone(first)
        second = DerivationRun.acquire(
            recipe_type="copy",
            recipe_version="1",
            unit_key=self._unit(),
            unit_hash=uhash,
        )
        self.assertIsNone(second)

    def test_rerun_unchanged_inputs_is_noop(self):
        first = self._run_copy()
        self.assertEqual(first.status, "completed")

        second = self._run_copy()
        self.assertEqual(second.status, "skipped")

        self.assertEqual(Item.objects.filter(collection=self.pub_col).count(), 1)
        self.assertEqual(DerivationLink.objects.count(), 1)

    def test_changed_checksum_recomputes_in_place(self):
        first = self._run_copy()

        self.src_asset.checksum = "DIFFERENT"
        self.src_asset.save(update_fields=["checksum"])

        second = self._run_copy()
        self.assertEqual(second.status, "completed")
        self.assertNotEqual(second.input_hash, first.input_hash)

        # Overwrite in place — still one item, one link.
        self.assertEqual(Item.objects.filter(collection=self.pub_col).count(), 1)
        self.assertEqual(DerivationLink.objects.count(), 1)
        item = Item.objects.get(pk=second.item_id)
        self.assertEqual(item.properties["derivation"]["input_hash"], second.input_hash)

    def test_dispatch_fans_out_one_task_per_unit(self):
        Item.objects.create(collection=self.src_col, time=datetime(2020, 1, 2, tzinfo=UTC))
        with patch("georiva.processing.tasks.run_unit_task") as task:
            run(CopyRecipe(), {"collection_slug": "tas-raw"}, dispatch=True)
        self.assertEqual(task.delay.call_count, 2)
        _, kwargs = task.delay.call_args
        self.assertEqual(kwargs["recipe_type"], "copy")


class _FakeRecipe(BaseRecipe):
    """A trivial recipe of fixed inputs — proves the engine is recipe-agnostic."""

    type = "fake"
    input_units = {"src": SOURCE_UNIT}
    version = "1"

    def __init__(self, collection, variable, source_item, source_asset):
        self._c, self._v, self._si, self._sa = (collection, variable, source_item, source_asset)

    def enumerate_units(self, selector):
        return [{"n": 1}]

    def resolve_inputs(self, unit):
        return {"src": ResolvedInput("src", True, [self._si], [self._sa])}

    def outputs(self, unit):
        return OutputItem(
            collection=self._c,
            time=datetime(2022, 6, 1, tzinfo=UTC),
            bounds=[0, 0, 1, 1],
            crs="EPSG:4326",
            width=4,
            height=4,
        )

    def transform(self, unit, resolved):
        import numpy as np

        return [
            OutputAsset(
                variable=self._v,
                roles=["data"],
                format="cog",
                array=np.zeros((4, 4), dtype="float32"),
                bounds=[0, 0, 1, 1],
                crs="EPSG:4326",
                width=4,
                height=4,
            )
        ]


class EngineIsRecipeAgnosticTests(_CopyFixture):
    def test_fake_recipe_runs_through_engine(self):
        recipe = _FakeRecipe(self.pub_col, self.variable, self.src_item, self.src_asset)
        result = run_unit(recipe, {"n": 1}, writer=_mock_writer())

        self.assertEqual(result.status, "completed")
        item = Item.objects.get(pk=result.item_id)
        # The shared materializer writes the COG from the one data
        # OutputAsset — visuals are derived on demand (ADR 0021).
        self.assertEqual(
            set(item.assets.values_list("format", flat=True)),
            {"cog"},
        )
        self.assertEqual(DerivationLink.objects.filter(derived_item=item).count(), 1)
        self.assertEqual(
            DerivationRun.objects.get(recipe_type="fake").status,
            DerivationRun.Status.COMPLETED,
        )


class RegisterAssetMaterializationTests(_CopyFixture):
    """An array OutputAsset materializes the served COG through the shared
    AssetMaterializer; an explicit format='png' OutputAsset addresses
    nothing and is skipped."""

    def _item(self):
        return Item.objects.create(
            collection=self.pub_col,
            time=datetime(2020, 1, 1, tzinfo=UTC),
            bounds=[0, 0, 1, 1],
            crs="EPSG:4326",
            width=2,
            height=3,
        )

    def _materializer(self, writer):
        from georiva.ingestion.materialization import AssetMaterializer

        return AssetMaterializer(writer)

    def test_cog_output_asset_materializes_cog(self):
        import numpy as np

        from georiva.processing.engine import _register_asset
        from georiva.processing.recipe import OutputAsset

        writer = _mock_writer()
        item = self._item()
        data = np.full((3, 2), 12.0, dtype="float32")

        assets, grid = _register_asset(
            item,
            OutputAsset(
                variable=self.variable,
                roles=["data"],
                format="cog",
                array=data,
                bounds=[0, 0, 1, 1],
                crs="EPSG:4326",
                width=2,
                height=3,
            ),
            writer,
            self._materializer(writer),
        )

        writer.write_cog.assert_called_once()
        writer.write_metadata.assert_not_called()
        self.assertEqual(
            {a.format for a in assets},
            {Asset.Format.COG},
        )
        # The grid the array was written with — run_unit stamps it on the item.
        self.assertEqual(grid, ([0, 0, 1, 1], 2, 3))
        self.assertFalse(item.assets.filter(format=Asset.Format.PNG).exists())

    def test_explicit_png_output_asset_is_skipped(self):
        import numpy as np

        from georiva.processing.engine import _register_asset
        from georiva.processing.recipe import OutputAsset

        writer = _mock_writer()
        item = self._item()
        data = np.full((3, 2), 12.0, dtype="float32")

        assets, grid = _register_asset(
            item,
            OutputAsset(
                variable=self.variable,
                roles=["visual"],
                format="png",
                array=data,
                bounds=[0, 0, 1, 1],
                crs="EPSG:4326",
                width=2,
                height=3,
            ),
            writer,
            self._materializer(writer),
        )

        self.assertEqual(assets, [])
        self.assertIsNone(grid)
        writer.write_cog.assert_not_called()

    def test_run_unit_expands_the_derived_collections_extent(self):
        self.assertIsNone(self.pub_col.bounds)

        result = self._run_copy()

        self.assertEqual(result.status, "completed")
        self.pub_col.refresh_from_db()
        self.assertEqual(self.pub_col.bounds, [0, 0, 1, 1])
        self.assertEqual(
            self.pub_col.time_start,
            datetime(2020, 1, 1, tzinfo=UTC),
        )


class AssetOutputPathTests(_CopyFixture):
    """Derived assets use the SAME path scheme as ingestion (ADR follow-up):
    {cat}/{coll}/{var}/{Y}/{MM}/{DD}/{var}_{HHMMSS}[__ref{...}].{ext} — the date
    lives in the path, the filename carries only the time (plus a forecast ref).
    Previously the engine wrote {var}_{YYYYMMDDTHHMMSS}, which no href-agnostic
    consumer (built for the ingestion scheme) could resolve."""

    def test_non_forecast_asset_path_matches_the_ingestion_scheme(self):
        from datetime import datetime

        from georiva.core.models import Item
        from georiva.processing.engine import _asset_output_path

        item = Item.objects.create(
            collection=self.pub_col,
            time=datetime(2026, 5, 1, 0, 0, 0, tzinfo=UTC),
        )
        path = _asset_output_path(item, self.variable, "cog")
        self.assertEqual(path, "test-org/cmip6/tas/tas/2026/05/01/tas_000000.tif")

        png = _asset_output_path(item, self.variable, "png")
        self.assertEqual(png, "test-org/cmip6/tas/tas/2026/05/01/tas_000000.png")

    def test_forecast_asset_path_carries_the_reference_time(self):
        from datetime import datetime

        from georiva.core.models import Item
        from georiva.processing.engine import _asset_output_path

        item = Item.objects.create(
            collection=self.pub_col,
            time=datetime(2026, 5, 1, 6, 0, 0, tzinfo=UTC),
            reference_time=datetime(2026, 5, 1, 0, 0, 0, tzinfo=UTC),
        )
        path = _asset_output_path(item, self.variable, "cog")
        self.assertEqual(path, "test-org/cmip6/tas/tas/2026/05/01/tas_060000__ref20260501T000000.tif")


class SoftTimeLimitReleasesLockTests(_CopyFixture):
    """When a unit hits the Celery soft time limit, SoftTimeLimitExceeded is
    raised inside run_unit; it's caught, the run is marked FAILED, and the lock
    is released immediately — so a slow/hung unit recovers at once rather than
    holding its lock until LOCK_TIMEOUT."""

    def test_soft_time_limit_marks_the_run_failed_and_frees_the_lock(self):
        from celery.exceptions import SoftTimeLimitExceeded

        from georiva.processing.engine import run_unit
        from georiva.processing.models import DerivationRun

        recipe = CopyRecipe()
        # The soft limit fires mid-read; run_unit's `except Exception` catches it.
        with patch.object(CopyRecipe, "read_raster", side_effect=SoftTimeLimitExceeded()):
            with self.assertRaises(SoftTimeLimitExceeded):
                run_unit(recipe, self._unit(), writer=_mock_writer())

        run = DerivationRun.objects.get(recipe_type="copy")
        self.assertEqual(run.status, DerivationRun.Status.FAILED)
        # FAILED is immediately reclaimable — the lock isn't held to LOCK_TIMEOUT
        # (it's not RUNNING; is_stale is a property, False for a non-RUNNING run).
        self.assertNotEqual(run.status, DerivationRun.Status.RUNNING)
        self.assertFalse(run.is_stale)
