"""A file sent again on a finer grid: every record says the grid the COG now has (#1074, bug 33)."""

import tempfile
from pathlib import Path

import numpy as np

from georiva.core.models import Asset, Item
from georiva.core.storage import storage
from georiva.core.tasks import recalculate_extents
from georiva.ingestion.models import FileIngestion
from georiva.ingestion.tests import test_partial_ingestion as partial
from georiva.ingestion.tests.test_partial_ingestion import LEADS, PipelineFixture

#: Half the spacing of the fixture's grid, over the same -2..6 N, 29..35 E.
FINER_LATS = np.arange(5.5, -2.0, -1.0, dtype="float32")
FINER_LONS = np.arange(29.5, 35.0, 1.0, dtype="float32")


#: The fixture's cells, but for the outermost ring: 0..4 N, 31..33 E.
INNER_LATS = np.arange(3.0, 0.0, -2.0, dtype="float32")
INNER_LONS = np.array([31.5, 32.5], dtype="float32")


class AFileSentAgainAtTwiceTheResolutionTests(PipelineFixture):
    def send(self, lats, lons):
        with tempfile.TemporaryDirectory() as tmp, self.grid("LATS", lats), self.grid("LONS", lons):
            path = Path(tmp) / "wrf.nc"
            partial.write_file(path)
            self.origin.save(self.key, path.read_bytes())
        FileIngestion.reset_for_reingest(self.BUCKET, self.key)

    def grid(self, name, value):
        return partial.patch.object(partial, name, value)

    def test_the_item_and_its_assets_say_the_grid_of_the_cog(self):
        self.assertTrue(self.ingest())
        before = {item.pk: (item.width, item.height, item.resolution_x) for item in Item.objects.all()}
        self.assertEqual(set(before.values()), {(3, 4, 2.0)})

        self.send(FINER_LATS, FINER_LONS)
        self.assertTrue(self.ingest())

        items = Item.objects.prefetch_related("assets__variable")
        self.assertEqual({item.pk for item in items}, set(before))
        self.assertEqual(len(items), len(LEADS))
        for item in items:
            self.assertEqual((item.width, item.height), (6, 8))
            self.assertEqual((item.resolution_x, item.resolution_y), (1.0, 1.0))
            self.assertEqual(item.grid_bounds, [29.0, -2.0, 35.0, 6.0])
            for asset in item.assets.all():
                with storage.assets.open_raster(asset.href) as cog:
                    self.assertEqual((cog.width, cog.height), (item.width, item.height))
                    self.assertEqual((asset.width, asset.height), (cog.width, cog.height))
                    self.assertEqual(cog.res, (item.resolution_x, item.resolution_y))
                    self.assertEqual(list(cog.bounds), item.grid_bounds)
                    if asset.variable.slug == "lat":
                        np.testing.assert_array_equal(cog.read(1), np.repeat(FINER_LATS[:, None], 6, axis=1))
        self.collection.refresh_from_db()
        self.assertEqual(self.collection.bounds, [29.0, -2.0, 35.0, 6.0])

    def test_over_a_smaller_area_the_collection_narrows_to_its_cogs(self):
        self.assertTrue(self.ingest())
        self.collection.refresh_from_db()
        self.assertEqual(self.collection.bounds, [29.0, -2.0, 35.0, 6.0])

        self.send(INNER_LATS, INNER_LONS)
        with (
            partial.patch(
                "georiva.core.tasks.recalculate_extents.delay",
                side_effect=lambda pks: recalculate_extents.apply(args=[pks]).get(),
            ),
            self.captureOnCommitCallbacks(execute=True),
        ):
            self.assertTrue(self.ingest())

        self.collection.refresh_from_db()
        self.assertEqual(self.collection.bounds, [31.0, 0.0, 33.0, 4.0])
        for asset in Asset.objects.select_related("variable"):
            with storage.assets.open_raster(asset.href) as cog:
                self.assertEqual(list(cog.bounds), self.collection.bounds)
                if asset.variable.slug == "lat":
                    np.testing.assert_array_equal(cog.read(1), np.repeat(INNER_LATS[:, None], 2, axis=1))
