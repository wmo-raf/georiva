"""Opening a raster never trusts a listing of its folder.

A worker keeps one s3fs filesystem for its whole life (fsspec caches the instance), and
GDAL, opening a GeoTIFF, listed the object's folder to look for sidecar files. s3fs kept
that listing with no expiry, so the next forecast step written into the same folder was
"not there" to that worker until it restarted: every forti publish and zonal-stats read
of the newest step failed with GDAL's stale errno ("Resource temporarily unavailable").
"""

import tempfile
from unittest.mock import patch

import numpy as np
import rasterio
from django.core.files.storage import FileSystemStorage
from django.test import SimpleTestCase, override_settings
from fsspec.implementations.local import LocalFileSystem
from rasterio.transform import from_origin

from georiva.core.storage import storage
from georiva.core.storage.manager import Bucket, BucketType

FOLDER = "org/cat/col/var/2026/12/04"


def _write_cog(path):
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=4,
        height=4,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(0, 4, 1, 1),
    ) as dst:
        dst.write(np.ones((1, 4, 4), dtype="float32"))


class _ListingSpy(LocalFileSystem):
    """A local filesystem that records every folder it is asked to list."""

    cachable = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.listed = []

    def ls(self, path, *args, **kwargs):
        self.listed.append(path)
        return super().ls(path, *args, **kwargs)


class OpenRasterDoesNotListTheFolderTests(SimpleTestCase):
    def test_opening_a_raster_lists_nothing(self):
        root = tempfile.mkdtemp()
        bucket = Bucket(BucketType.ASSETS, "assets")
        bucket._storage = FileSystemStorage(location=root)
        bucket.save(f"{FOLDER}/.keep", b"")
        _write_cog(f"{root}/{FOLDER}/a.tif")
        spy = _ListingSpy()

        with patch("fsspec.filesystem", return_value=spy), bucket.open_raster(f"{FOLDER}/a.tif") as src:
            self.assertEqual(src.read(1).shape, (4, 4))

        self.assertEqual(spy.listed, [])


@override_settings(
    GEORIVA_STORAGE_BACKEND="s3",
    AWS_ACCESS_KEY_ID="k",
    AWS_SECRET_ACCESS_KEY="s",
    AWS_S3_ENDPOINT_URL="http://minio.invalid:9000",
)
class TheReadFilesystemKeepsNoListingTests(SimpleTestCase):
    def test_a_folder_listing_is_never_kept(self):
        fs = storage.get_zarr_fs()

        fs.dircache["georiva-assets/" + FOLDER] = [{"name": "georiva-assets/" + FOLDER + "/a.tif"}]

        self.assertNotIn("georiva-assets/" + FOLDER, fs.dircache)
