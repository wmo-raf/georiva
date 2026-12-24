"""Files on different grids can fill one Item: each Asset says its own grid, and the Item nothing false (#1074).

Each cell holds its own place, ``1000 × latitude + longitude``, and what an Asset says is held against its COG.
"""

from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import numpy as np
import rasterio
from django.db import connection
from django.test.utils import CaptureQueriesContext
from rasterio.transform import from_origin

from georiva.core.grids import several_grids
from georiva.core.models import Asset, Catalog, Collection, Item, Variable
from georiva.core.raster_crs import crs_of_collections, labels_of_collection
from georiva.core.storage import storage
from georiva.core.tasks import recalculate_extents, settle_item_grids
from georiva.formats.tests.published import place_in

from .test_several_grids import GridsFixture

#: 2° cells over 30..40 E, 10 S..10 N.
COARSE = (np.arange(9.0, -10.0, -2), np.arange(31.0, 40.0, 2))
#: 1° cells over 30..34 E, 0..5 N: within the coarse grid.
FINE = (np.arange(4.5, 0.0, -1), np.arange(30.5, 34.0))
COARSE_BOUNDS, FINE_BOUNDS = [30.0, -10.0, 40.0, 10.0], [30.0, 0.0, 34.0, 5.0]

FIRST = "test-org/wrf/surface/GR--20260101T0000--first.nc"
AGAIN = "test-org/wrf/surface/GR--20260101T0000--again.nc"

#: The snippets docs/upgrade-ingestion-corrections.md has pasted, in order, to correct such Items: word for word.
GUIDE = [
    '''\
from collections import Counter
from django.db.models import F, Q
from georiva.core.models import Asset, Catalog, Collection, Item, Variable
from georiva.core.storage import storage
from georiva.core.storage.asset_location import remote_q

ours = Asset.objects.filter(format=Asset.Format.COG).exclude(remote_q())

def show(assets):
    """How many of these assets each variable has, and over which valid times."""
    found = {}
    for org, catalog, collection, variable, time in assets.values_list(
        "item__collection__catalog__organisation__slug", "item__collection__catalog__slug",
        "item__collection__slug", "variable__slug", "item__time",
    ).iterator():
        found.setdefault(f"{org}/{catalog}/{collection}/{variable}", []).append(time)
    for name, times in sorted(found.items()):
        print(len(times), name, min(times), "to", max(times))
''',
    """\
other_size = ours.filter(raster_bounds=None, item__harvested_by=None).exclude(
    Q(item__width=F("width")) & Q(item__height=F("height"))
)
show(other_size)
""",
    """\
from django.db import transaction
from georiva.core import grids
corrected = set()
for asset in list(other_size):
    with storage.assets.open_raster(asset.href) as cog:
        found = grids.recorded(cog.bounds, cog.crs.to_string(), cog.width, cog.height)
    with transaction.atomic():
        item = Item.objects.select_for_update().get(pk=asset.item_id)
        Asset.objects.filter(pk=asset.pk).update(**found)
        grids.settle(item)
    corrected.add(item.collection_id)

for collection in Collection.objects.filter(pk__in=corrected):
    collection.recalculate_extent()
""",
]


class TwoFilesOnTwoGridsTests(GridsFixture):
    def setUp(self):
        super().setUp()
        self.collection = self.make_collection("surface", {"a": "a", "b": "b"})

    def assert_placed(self, **bounds):
        """Each variable's Asset says where its COG's cells are, and they are there."""
        self.assert_only_stored(*bounds)
        for asset in Asset.objects.select_related("item", "variable"):
            with storage.assets.open_raster(asset.href) as cog:
                self.assertEqual(list(cog.bounds), bounds[asset.variable.slug])
                self.assertEqual(asset.raster_bounds, list(cog.bounds))
                self.assertEqual((asset.grid.width, asset.grid.height), (cog.width, cog.height))
                self.assertEqual(asset.grid.crs, cog.crs.to_string())
                self.assertEqual(asset.grid.resolution, cog.res)

    def assert_item_covers_both(self):
        item = Item.objects.get()
        self.assertEqual(item.bounds, COARSE_BOUNDS)
        self.assertEqual((item.width, item.height, item.resolution_x, item.resolution_y), (None,) * 4)
        self.assertIsNone(item.raster_bounds)
        self.assertEqual(item.crs, "EPSG:4326")

    def test_one_of_two_variables_sent_again_finer(self):
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=COARSE))
        self.assertTrue(self.send_grids(key=AGAIN, b=FINE))

        self.assert_placed(a=COARSE_BOUNDS, b=FINE_BOUNDS)
        self.assert_item_covers_both()

    def test_the_finer_first(self):
        self.assertTrue(self.send_grids(key=AGAIN, b=FINE))
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE))

        self.assert_placed(a=COARSE_BOUNDS, b=FINE_BOUNDS)
        self.assert_item_covers_both()

    def test_once_all_are_on_one_grid_the_item_says_it_again(self):
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=COARSE))
        self.assertTrue(self.send_grids(key=AGAIN, b=FINE))
        self.assertTrue(self.send_grids(key=AGAIN.replace("again", "a"), a=FINE))

        self.assert_placed(a=FINE_BOUNDS, b=FINE_BOUNDS)
        item = Item.objects.get()
        self.assertEqual(item.bounds, FINE_BOUNDS)
        self.assertEqual((item.width, item.height, item.resolution_x), (4, 5, 1.0))

    @contextmanager
    def committed(self):
        """What is done inside is committed, and the tasks that then settle Items and extents are run."""

        def settle(pks):
            settle_item_grids.apply(args=[pks]).get()

        def recalculate(pks):
            recalculate_extents.apply(args=[pks]).get()

        with (
            patch("georiva.core.tasks.settle_item_grids.delay", side_effect=settle) as self.settling,
            patch("georiva.core.tasks.recalculate_extents.delay", side_effect=recalculate),
            patch("georiva.core.tasks.delete_asset_objects.delay"),
            self.captureOnCommitCallbacks(execute=True),
        ):
            yield

    def test_an_asset_removed_leaves_the_item_saying_the_grid_of_the_other(self):
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=FINE))
        self.collection.refresh_from_db()
        self.assertEqual(self.collection.bounds, COARSE_BOUNDS)

        with self.committed():
            Asset.objects.filter(variable__slug="a").delete()

        self.assert_placed(b=FINE_BOUNDS)
        item = Item.objects.get()
        self.assertEqual((item.bounds, item.width, item.height), (FINE_BOUNDS, 4, 5))
        self.collection.refresh_from_db()
        self.assertEqual(self.collection.bounds, FINE_BOUNDS)

    def test_a_variable_deleted_does_the_same(self):
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=FINE))

        with self.committed():
            self.collection.variables.get(slug="a").delete()

        item = Item.objects.get()
        self.assertEqual((item.bounds, item.width, item.height), (FINE_BOUNDS, 4, 5))

    def test_items_of_one_collection_that_lost_an_asset_ask_for_one_recalculation(self):
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=FINE))
        item = Item.objects.get()
        fine = Asset.objects.get(variable__slug="b")
        for hour in (2, 3):
            item.pk = fine.pk = None
            item.time += timedelta(hours=hour)
            item.save(force_insert=True)
            fine.item = item
            fine.save(force_insert=True)
        Asset.objects.filter(variable__slug="a").delete()

        # Each Item is settled in a transaction of its own, which a test's hides: what each asks is counted.
        with patch("georiva.core.extent_recalculation._ask") as asked:
            settle_item_grids.apply(args=[list(Item.objects.values_list("pk", flat=True))]).get()

        self.assertEqual({tuple(item.bounds) for item in Item.objects.all()}, {tuple(FINE_BOUNDS)})
        self.assertEqual([call.args[0] for call in asked.call_args_list], [self.collection.pk])

    def test_an_item_deleted_settles_nothing(self):
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=FINE))

        with self.committed():
            Item.objects.get().delete()

        self.settling.assert_not_called()

    def test_all_sent_again_over_less_the_collection_narrows(self):
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=COARSE))

        with self.committed():
            self.assertTrue(self.send_grids(key=AGAIN, a=FINE))
        self.collection.refresh_from_db()
        self.assertEqual(self.collection.bounds, COARSE_BOUNDS)  # b still reaches that far

        with self.committed():
            self.assertTrue(self.send_grids(key=AGAIN.replace("again", "last"), a=FINE, b=FINE))
        self.assert_placed(a=FINE_BOUNDS, b=FINE_BOUNDS)
        self.collection.refresh_from_db()
        self.assertEqual(self.collection.bounds, FINE_BOUNDS)

    def test_a_projected_grid_beside_one_in_degrees(self):
        catalog = Catalog.objects.filter(pk=self.catalog.pk)
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE))
        catalog.update(file_format="geotiff")
        Variable.objects.filter(slug="b").update(sources=[("primary", {"source_name": "band_1"})])
        crs, xs, ys = "EPSG:32737", 200_000 + 20_000 * np.arange(0.5, 6), 9_900_000 - 20_000 * np.arange(0.5, 5)
        Variable.objects.filter(slug="a").update(is_active=False)

        key = "test-org/wrf/surface/GR--20260101T0000--2026010101.tif"
        self.assertTrue(self.send(lambda path: self.geotiff(path, crs, ys, xs), key))

        asset = Asset.objects.get(variable__slug="b")
        with storage.assets.open_raster(asset.href) as cog:
            self.assertEqual(list(cog.bounds), [200_000, 9_800_000, 320_000, 9_900_000])
            self.assertEqual(asset.raster_bounds, list(cog.bounds))
            np.testing.assert_allclose(cog.read(1), place_in(crs, ys, xs), atol=0.02)
        item = Item.objects.get()
        self.assertEqual((item.crs, item.width, item.crs_label), ("", None, "EPSG:4326, EPSG:32737"))
        self.assertEqual(item.bounds, COARSE_BOUNDS)  # b lies within it
        self.assertEqual(crs_of_collections([self.collection.pk]), {self.collection.pk: ["EPSG:4326", crs]})
        self.assertEqual(labels_of_collection(self.collection), ["EPSG:4326", crs])

    def test_the_crss_are_named_in_one_order_however_the_rows_are_read(self):
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=FINE))
        Asset.objects.filter(variable__slug="b").update(crs="EPSG:32737")
        Item.objects.update(crs="")
        with connection.cursor() as cursor:
            # As the planner reads a small table: in the order its rows lie, an updated one last.
            cursor.execute("SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off")

        for slug in ("a", "b"):
            Asset.objects.filter(variable__slug=slug).update(file_size=1)
            self.assertEqual(Item.objects.get().crs_label, "EPSG:4326, EPSG:32737")

    def geotiff(self, path, crs, ys, xs):
        west, north, cell = xs[0] - (xs[1] - xs[0]) / 2, ys[0] + (xs[1] - xs[0]) / 2, xs[1] - xs[0]
        with rasterio.open(
            path,
            "w",
            driver="GTiff",
            width=len(xs),
            height=len(ys),
            count=1,
            dtype="float32",
            crs=crs,
            transform=from_origin(west, north, cell, cell),
        ) as out:
            out.write(place_in(crs, ys, xs), 1)


class AssetsWrittenBeforeGridsWereRecordedTests(TwoFilesOnTwoGridsTests):
    """The cases above again, over rows that record no grid of their own, and what only such rows can be."""

    def send_grids(self, key=None, **grids):
        # Every row there already is as it was before the upgrade, wherever its Item could speak for it.
        if Item.objects.filter(width__isnull=False).exists():
            Asset.objects.update(raster_bounds=None, crs=None)
        return super().send_grids(key, **grids)

    def test_the_items_grid_speaks_for_them(self):
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=COARSE))
        Asset.objects.update(raster_bounds=None, crs=None)

        for asset in Asset.objects.all():
            self.assertEqual(list(asset.grid.bounds), COARSE_BOUNDS)
            self.assertEqual((asset.grid.crs, asset.grid.width, asset.grid.height), ("EPSG:4326", 5, 10))
            self.assertEqual(asset.extent, COARSE_BOUNDS)

    def test_but_not_for_one_of_another_size(self):
        """As the last file left an Item that two files on two grids filled."""
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=FINE))
        Asset.objects.update(raster_bounds=None, crs=None)
        Item.objects.update(bounds=FINE_BOUNDS, width=4, height=5, resolution_x=1.0, resolution_y=1.0)

        a, b = Asset.objects.order_by("variable__slug")
        self.assertIsNone(a.grid)
        self.assertEqual(list(b.grid.bounds), FINE_BOUNDS)
        self.assertTrue(several_grids(a.item))

        self.assertTrue(super().send_grids(key=AGAIN, a=COARSE))
        self.assert_placed(a=COARSE_BOUNDS, b=FINE_BOUNDS)
        self.assert_item_covers_both()

    def test_the_repair_the_upgrade_guide_gives(self):
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=FINE))
        Asset.objects.update(raster_bounds=None, crs=None)
        Item.objects.update(bounds=FINE_BOUNDS, width=4, height=5, resolution_x=1.0, resolution_y=1.0)
        Collection.objects.update(bounds=FINE_BOUNDS)
        shell = {}

        with patch("builtins.print") as printed:
            for snippet in GUIDE:
                exec(snippet, shell)  # noqa: S102 -- as an operator pastes it

        self.assertTrue(printed.call_args.args[1].endswith("/surface/a"), printed.call_args)
        self.assertFalse(shell["other_size"].all().exists())
        self.assert_placed(a=COARSE_BOUNDS, b=FINE_BOUNDS)
        self.assert_item_covers_both()
        self.collection.refresh_from_db()
        self.assertEqual(self.collection.bounds, COARSE_BOUNDS)

    def test_the_guide_gives_that_repair(self):
        guide = Path(__file__).resolve().parents[5] / "docs" / "upgrade-ingestion-corrections.md"
        if not guide.exists():
            self.skipTest("only the code is mounted here, not the docs")
        for snippet in GUIDE:
            self.assertIn(f"```python\n{snippet}```", guide.read_text())


class OneGridTests(GridsFixture):
    def test_files_on_one_grid_cost_the_item_no_query_more(self):
        self.make_collection("surface", {"a": "a", "b": "b"})
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE, b=COARSE))
        with CaptureQueriesContext(connection) as captured:
            self.assertTrue(self.send_grids(key=AGAIN, a=COARSE, b=COARSE))

        statements = [query["sql"] for query in captured]
        self.assertFalse([sql for sql in statements if sql.startswith('UPDATE "georivacore_item"') and "bounds" in sql])
        # Nor are the Item's Assets read: it says the grid of the one written, so of every other.
        self.assertFalse([sql for sql in statements if sql.endswith('ORDER BY "georivacore_asset"."id" ASC')])

    def test_a_grid_that_differs_by_the_rounding_of_its_coordinates_is_the_same(self):
        self.make_collection("surface", {"a": "a", "b": "b"})
        self.assertTrue(self.send_grids(key=FIRST, a=COARSE))
        self.assertTrue(self.send_grids(key=AGAIN, b=(COARSE[0] + 1e-6, COARSE[1])))

        item = Item.objects.get()
        self.assertEqual((item.width, item.height), (5, 10))
        self.assertFalse(several_grids(item))
        self.assertEqual(item.bounds, Asset.objects.get(variable__slug="b").extent)
