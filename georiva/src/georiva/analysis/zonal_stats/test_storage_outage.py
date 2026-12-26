"""Area statistics are tried again when storage is away, and not when the COG is what is wrong (#1082).

GDAL says the same (``RasterioIOError``) of a local file it could not fetch — on
opening it or on a later block — as of one it cannot decode, so these tests
have the bucket itself serve the object, or not.
"""

import os
from unittest import mock

from adminboundarymanager.models import AdminBoundary
from botocore.exceptions import EndpointConnectionError
from celery.exceptions import Retry
from django.contrib.gis.geos import MultiPolygon, Polygon
from rasterio.errors import RasterioIOError

from georiva.analysis.zonal_stats import tasks
from georiva.analysis.zonal_stats.models import BoundaryZonalStats
from georiva.analysis.zonal_stats.test_range_read import KEY, _write_cog
from georiva.core.models import Asset
from georiva.core.testing import AssetsBucketTestCase
from georiva.organisations.testing import make_org_tree, make_organisation

AWAY = EndpointConnectionError(endpoint_url="http://minio:9000")


class _FailsToRead:
    """An open raster whose blocks storage no longer serves."""

    def __init__(self, src):
        self.src = src

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.src.close()

    def __getattr__(self, name):
        return getattr(self.src, name)

    def read(self, *args, **kwargs):
        raise RasterioIOError("Read failed. See previous exception for details.")


class StorageOutageTests(AssetsBucketTestCase):
    def setUp(self):
        super().setUp()
        AdminBoundary.objects.create(
            name_0="Testland", gid_0="TST", level=1, geom=MultiPolygon(Polygon.from_bbox((-10, -10, 10, 10)))
        )
        tree = make_org_tree(make_organisation("kenya"))
        tree["collection"].boundary_stats_levels = [1]
        tree["collection"].boundary_stats_timing = "on_arrival"
        tree["collection"].save()
        Asset.objects.filter(pk=tree["asset"].pk).update(format=Asset.Format.COG, href=KEY)
        self.asset = tree["asset"]
        self.path = self.bucket.storage.path(KEY)
        _write_cog(self.path)
        seam = mock.patch("georiva.core.storage.asset_location.storage", mock.Mock(assets=self.bucket))
        seam.start()
        self.addCleanup(seam.stop)

    def run_task(self):
        """What the task ended as: ``"retried"``, ``"done"``, or the error it failed with."""
        with mock.patch.object(tasks.compute_boundary_zonal_stats, "retry", side_effect=Retry()):
            try:
                tasks.compute_boundary_zonal_stats(self.asset.pk)
            except Retry:
                return "retried"
            except Exception as exc:
                return exc
        return "done"

    def failing(self, method, error):
        return mock.patch.object(self.bucket, method, side_effect=error)

    def test_storage_that_does_not_answer_is_retried(self):
        with self.failing("open_raster", RasterioIOError("Opener failed")), self.failing("exists", AWAY):
            self.assertEqual(self.run_task(), "retried")

    def test_an_object_that_is_listed_but_not_served_is_retried(self):
        with self.failing("open_raster", RasterioIOError("Read failed")), self.failing("open", AWAY):
            self.assertEqual(self.run_task(), "retried")

    def test_a_later_block_that_storage_does_not_serve_is_retried(self):
        open_raster = self.bucket.open_raster

        with self.failing("open_raster", lambda key: _FailsToRead(open_raster(key))), self.failing("open", AWAY):
            self.assertEqual(self.run_task(), "retried")

    def failing_reads(self):
        """Files that open and whose every read fails, as GDAL's reads of them do."""
        served = mock.MagicMock(spec=["read", "seek", "tell", "__enter__", "__exit__"])
        served.read.side_effect = OSError("storage is away")
        return mock.patch("fsspec.implementations.local.LocalFileSystem.open", return_value=served)

    def test_an_object_whose_first_bytes_are_not_served_is_retried(self):
        """This one ended the worker's process (#1104)."""
        with self.failing_reads(), self.failing("open", AWAY):
            self.assertEqual(self.run_task(), "retried")

    def test_an_outage_over_by_the_time_storage_is_asked_costs_no_retry(self):
        open_raster, failures = self.bucket.open_raster, [RasterioIOError("Read failed")]

        def fail_once(key):
            if failures:
                raise failures.pop()
            return open_raster(key)

        with self.failing("open_raster", fail_once):
            self.assertEqual(self.run_task(), "done")
        self.assertEqual(BoundaryZonalStats.objects.count(), 1)

    def test_a_second_outage_after_storage_answered_is_retried(self):
        digest, answers = self.bucket.digest, [None, AWAY]

        def answer_once(key):
            if (error := answers.pop(0)) is not None:
                raise error
            return digest(key)

        with self.failing("open_raster", RasterioIOError("Read failed")), self.failing("digest", answer_once):
            self.assertEqual(self.run_task(), "retried")

    def test_a_corrupt_cog_is_not_retried(self):
        with open(self.path, "wb") as f:
            f.write(b"not a tiff")
        self.assertIsInstance(self.run_task(), RasterioIOError)

    def test_a_cog_cut_short_is_not_retried(self):
        os.truncate(self.path, os.path.getsize(self.path) // 2)
        self.assertIsInstance(self.run_task(), RasterioIOError)

    def test_a_missing_object_is_not_retried(self):
        os.remove(self.path)
        self.assertIsInstance(self.run_task(), RasterioIOError)

    def test_an_object_deleted_while_storage_is_asked_is_not_retried(self):
        with self.failing("open_raster", RasterioIOError("Read failed")), self.failing("open", FileNotFoundError(KEY)):
            self.assertIsInstance(self.run_task(), RasterioIOError)
