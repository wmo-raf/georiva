"""Storage that fails while a raster is read is an error, never the end of the process (#1104).

rasterio's read callback let an exception out as a count of 2**64 - 1 bytes. On the first
read of a file that aborted the process; later in the opening GDAL went on without what it
could not read, and gave a raster with no CRS, no nodata or no mask.
"""

import contextlib
import os
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import numpy as np
import rasterio
from celery.exceptions import SoftTimeLimitExceeded
from django.core.files.storage import FileSystemStorage
from django.test import SimpleTestCase
from fsspec.implementations.local import LocalFileSystem
from rasterio.errors import RasterioIOError
from rasterio.transform import from_origin

from georiva.core import values
from georiva.core.storage.manager import Bucket, BucketType

KEY = "a.tif"

#: Opens a raster on the S3 server at argv[1]; says how that ended.
OPEN_FROM_S3 = """
import sys
import django
django.setup()
from django.test import override_settings
from rasterio.errors import RasterioIOError
from storages.backends.s3 import S3Storage
from georiva.core.storage.manager import Bucket, BucketType

bucket = Bucket(BucketType.ASSETS, "assets")
bucket._storage = S3Storage(bucket_name="georiva-assets")
with override_settings(
    GEORIVA_STORAGE_BACKEND="s3", AWS_ACCESS_KEY_ID="k", AWS_SECRET_ACCESS_KEY="s", AWS_S3_ENDPOINT_URL=sys.argv[1]
):
    try:
        bucket.open_raster("org/a.tif")
    except RasterioIOError as exc:
        print("refused:", type(exc.__cause__).__name__)
"""


class _AnswersHeadOnly(BaseHTTPRequestHandler):
    """S3 that has every object and serves none. It answers 403, which its client does not try
    again: a 5xx ends the same way, after half a minute of retries."""

    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Length", "4096")
        self.send_header("ETag", '"e"')
        self.send_header("Last-Modified", "Fri, 04 Dec 2026 00:00:00 GMT")
        self.end_headers()

    def do_GET(self):
        self.send_response(403)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


class FirstReadFailsTests(SimpleTestCase):
    def test_storage_that_serves_no_byte_of_a_file_it_has_does_not_end_the_process(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), _AnswersHeadOnly)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()

        ended = subprocess.run(
            [sys.executable, "-c", OPEN_FROM_S3, f"http://127.0.0.1:{server.server_port}"],
            capture_output=True,
            text=True,
            timeout=120,
        )

        self.assertEqual(ended.returncode, 0, ended.stderr[-2000:])
        self.assertIn("refused: PermissionError", ended.stdout)


class _FailingOnce(LocalFileSystem):
    """A local filesystem one of whose reads, the ``at``-th, raises ``error``."""

    cachable = False

    def __init__(self):
        super().__init__()
        self.reads, self.at, self.error = 0, None, OSError("storage is away")

    def open(self, path, mode="rb", **kwargs):
        return _FailingFile(self, path)


class _FailingFile:
    def __init__(self, fs, path):
        self.fs, self.file = fs, open(path, "rb")

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.file.close()

    def __getattr__(self, name):
        return getattr(self.file, name)

    def read(self, size=-1):
        self.fs.reads += 1
        if self.fs.reads == self.fs.at:
            raise self.fs.error
        return self.file.read(size)


class OneReadFailsTests(SimpleTestCase):
    """Storage fails one read, and answers every other."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.bucket = Bucket(BucketType.ASSETS, "assets")
        self.bucket._storage = FileSystemStorage(location=folder.name)
        _write_masked_raster(os.path.join(folder.name, KEY))
        self.fs = _FailingOnce()
        seam = patch("fsspec.filesystem", return_value=self.fs)
        seam.start()
        self.addCleanup(seam.stop)
        with self.bucket.open_raster(KEY) as src:
            self.reads_to_open = self.fs.reads
            self.assertTrue(np.ma.getmaskarray(src.read(1, masked=True))[0, 0])
            self.reads_in_all = self.fs.reads

    def fail_at(self, at, error=None):
        self.fs.reads, self.fs.at = 0, at
        if error is not None:
            self.fs.error = error

    def test_any_read_of_the_opening_refuses_the_raster_and_says_why(self):
        self.assertGreater(self.reads_to_open, 1)
        for at in range(1, self.reads_to_open + 1):
            with self.subTest(read=at):
                self.fail_at(at)
                with self.assertRaises(RasterioIOError) as refused:
                    self.bucket.open_raster(KEY)
                self.assertIs(refused.exception.__cause__, self.fs.error)

    def test_any_later_read_is_an_error_and_never_values_without_their_mask(self):
        self.assertGreater(self.reads_in_all, self.reads_to_open)
        for at in range(self.reads_to_open + 1, self.reads_in_all + 1):
            with self.subTest(read=at):
                self.fail_at(at)
                with self.assertRaises(RasterioIOError) as refused, self.bucket.open_raster(KEY) as src:
                    src.read(1, masked=True)
                self.assertIs(refused.exception.__cause__, self.fs.error)

    def test_an_error_made_nothing_of_is_raised_when_the_raster_is_closed(self):
        self.fail_at(self.reads_to_open + 1)
        with self.assertRaises(RasterioIOError) as refused, self.bucket.open_raster(KEY) as src:
            with contextlib.suppress(RasterioIOError):
                src.read(1)
        self.assertIs(refused.exception.__cause__, self.fs.error)

    def test_a_reading_session_never_gives_values_without_their_mask(self):
        """It reads the values first and the mask after them, so no read is left to fail when the mask's does."""
        asset = values.Stored(BucketType.ASSETS, KEY)
        with patch("georiva.core.values.session.storage.bucket", return_value=self.bucket):
            self.fail_at(None)
            self.assertTrue(np.isnan(values.field(asset).data[0, 0]))
            for at in range(self.reads_to_open + 1, self.fs.reads + 1):
                with self.subTest(read=at):
                    self.fail_at(at)
                    with self.assertRaises(RasterioIOError):
                        values.field(asset)

    def test_a_raster_opened_again_is_read(self):
        self.fail_at(1)
        with self.assertRaises(RasterioIOError):
            self.bucket.open_raster(KEY)

        with self.bucket.open_raster(KEY) as src:
            self.assertEqual(src.read(1)[-1, -1], 1.0)

    def test_a_task_stopped_during_any_read_hears_it(self):
        for error in (SystemExit("stopping"), SoftTimeLimitExceeded()):
            for at in range(1, self.reads_in_all + 1):
                with self.subTest(error=error, read=at):
                    self.fail_at(at, error)
                    with self.assertRaises(type(error)), self.bucket.open_raster(KEY) as src:
                        src.read(1, masked=True)


def _write_masked_raster(path):
    """Tiled, with an internal mask over its first rows: GDAL reads the mask's directory only when asked for values."""
    data = np.ones((64, 64), dtype="float32")
    mask = np.full((64, 64), 255, dtype="uint8")
    mask[:16] = 0
    with (
        rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True),
        rasterio.open(
            path,
            "w",
            driver="GTiff",
            width=64,
            height=64,
            count=1,
            dtype="float32",
            crs="EPSG:4326",
            transform=from_origin(0, 64, 1, 1),
            tiled=True,
            blockxsize=16,
            blockysize=16,
            compress="deflate",
        ) as dst,
    ):
        dst.write(data, 1)
        dst.write_mask(mask)
