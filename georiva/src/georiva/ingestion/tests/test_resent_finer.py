"""A file sent again on a finer grid: every record says the grid the COG now has (#1074, bug 33)."""

import tempfile
from pathlib import Path

import numpy as np

from georiva.core.models import Item
from georiva.core.storage import storage
from georiva.ingestion.models import FileIngestion
from georiva.ingestion.tests import test_partial_ingestion as partial
from georiva.ingestion.tests.test_partial_ingestion import LEADS, PipelineFixture

#: Half the spacing of the fixture's grid, over the same -2..6 N, 29..35 E.
FINER_LATS = np.arange(5.5, -2.0, -1.0, dtype="float32")
FINER_LONS = np.arange(29.5, 35.0, 1.0, dtype="float32")


class AFileSentAgainAtTwiceTheResolutionTests(PipelineFixture):
    def send_finer(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            self.grid("LATS", FINER_LATS),
            self.grid("LONS", FINER_LONS),
        ):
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

        self.send_finer()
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
