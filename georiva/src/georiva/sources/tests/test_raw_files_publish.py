"""A feed's fetched files are published, whatever products read them (ADR 0066 §8).

There is no staging tier: every collection's files land in the sources bucket and
are ingested to published Items, which products read.
"""

import os
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

from django.test import TestCase

from georiva.core.models import Catalog, Collection
from georiva.core.storage import BucketType
from georiva.organisations.testing import make_organisation
from georiva.sources.loader import Loader
from georiva.sources.models import DataFeed


class RawFilesArePublishedTests(TestCase):
    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        self.collection = Collection.objects.create(name="Monthly", slug="chirps-monthly", catalog=self.catalog)
        self.feed = DataFeed.objects.create(name="Feed", catalog=self.catalog)

    def test_a_fetched_file_is_stored_in_the_sources_bucket(self):
        ds = MagicMock()
        ds.name = "chirps"
        loader = Loader(data_source=ds, collection=self.collection, data_feed=self.feed)

        tmp = tempfile.NamedTemporaryFile(suffix=".tif", delete=False)
        tmp.write(b"data" * 500)
        tmp.close()
        try:
            with patch("georiva.sources.loader.storage") as mock_storage:
                bucket = MagicMock()
                mock_storage.bucket.return_value = bucket
                loader._store_file(Path(tmp.name), "chirps/chirps-monthly/chirps-v2.0.2026.01.tif")

            mock_storage.bucket.assert_called_with(BucketType.SOURCES)
            self.assertTrue(bucket.save.called)
        finally:
            os.unlink(tmp.name)
