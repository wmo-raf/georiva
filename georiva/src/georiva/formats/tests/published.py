"""Shared by the handler tests: one file through ingestion, down to the COG it wrote."""

import shutil
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import rasterio
from adminboundarymanager.models import AdminBoundary
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.test import TestCase, override_settings
from rasterio.crs import CRS
from rasterio.warp import transform

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.geoprocessing.placement import is_lon_lat
from georiva.ingestion.asset_writer import AssetWriter
from georiva.ingestion.clipper import BoundaryClipper
from georiva.ingestion.extractor import VariableExtractor
from georiva.ingestion.handlers.context import IngestionContext
from georiva.ingestion.handlers.ingestion_handler import IngestionHandler
from georiva.organisations.testing import make_organisation

TIME = datetime(2026, 1, 1, tzinfo=UTC)


def place(lats, lons) -> np.ndarray:
    """A field of (lat, lon) whose value is each cell's own place."""
    return (1000 * np.asarray(lats)[:, None] + np.asarray(lons)[None, :]).astype("float32")


def place_in(crs, ys, xs) -> np.ndarray:
    """``place`` over a grid in ``crs``: each cell's own latitude and longitude, wherever its CRS puts it."""
    if is_lon_lat(crs):
        return place(ys, xs)
    x, y = np.meshgrid(xs, ys)
    lons, lats = transform(crs, "EPSG:4326", x.ravel(), y.ravel())
    return (1000 * np.asarray(lats) + np.asarray(lons)).reshape(x.shape).astype("float32")


class FolderBucket:
    """A bucket that keeps each object in a folder, by key."""

    def __init__(self, root: Path):
        self.root = root

    def put(self, key, content):
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content.read())
        return key, f"receipt:{key}"

    def size(self, key):
        return (self.root / key).stat().st_size


class PublishedFixture(TestCase):
    """One file through the real handler, clipper, extractor and writer, and the COG read back."""

    plugin_class = None
    source_name = "t"

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.enterContext(override_settings(GEORIVA_TEMP_DIR=str(self.root)))
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Cat", slug="cat", file_format=self.plugin_class.name
        )
        self.collection = Collection.objects.create(catalog=catalog, slug="col", name="col")
        unit, _ = Unit.objects.get_or_create(name="Millimetre", defaults={"symbol": "mm"})
        Variable.objects.create(
            collection=self.collection,
            slug="t",
            name="t",
            source_unit=unit,
            unit=unit,
            sources=[("primary", {"source_name": self.source_name})],
        )

    def ingest(self, path: Path, boundary=None):
        if boundary is not None:
            boundary = AdminBoundary.objects.create(
                name_0="Testland", gid_0="TST", level=0, geom=MultiPolygon(Polygon.from_bbox(boundary))
            )
        plugin = self.plugin_class()
        self.addCleanup(plugin.clear_cache)
        bucket = FolderBucket(self.root / "assets")
        handler = IngestionHandler(
            IngestionContext(
                plugin=plugin,
                clipper=BoundaryClipper(boundary),
                writer=AssetWriter(bucket),
                extractor=VariableExtractor(plugin),
                origin_bucket="sources",
            )
        )
        item, assets, _clip, failed = handler.process_timestamp(
            collection=self.collection, local_path=path, timestamp=TIME, source_file=f"sources:{path.name}"
        )
        self.assertEqual(failed, [])
        return item, bucket.root / assets[0].href

    def assert_published(self, path: Path, bounds, *, boundary=None, extent=None, crs="EPSG:4326"):
        """The COG covers ``bounds`` in ``crs``, north up, and each of its cells holds its own place.
        The Item records ``extent``, in longitude and latitude: ``bounds`` when not given.

        Returns the Item, the COG's path and its values."""
        item, cog = self.ingest(path, boundary)
        with rasterio.open(cog) as src:
            data, placed = src.read(1), src.transform
            np.testing.assert_allclose(tuple(src.bounds), bounds, atol=1e-6)
            self.assertEqual(src.crs, CRS.from_user_input(crs))
        self.assertLess(placed.e, 0, "the COG is north up")
        rows, cols = data.shape
        ys = placed.f + (np.arange(rows) + 0.5) * placed.e
        xs = placed.c + (np.arange(cols) + 0.5) * placed.a
        # A clipped COG has no value outside its boundary; the cells inside it are the ones to place.
        held = np.isfinite(data)
        self.assertTrue(held.any(), "the COG holds values")
        np.testing.assert_allclose(data[held], place_in(crs, ys, xs)[held], atol=0.02)
        np.testing.assert_allclose(item.bounds, bounds if extent is None else extent, atol=1e-6)
        self.assertEqual((item.width, item.height), (cols, rows))
        return item, cog, data
