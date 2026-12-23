"""
The overviews of a COG that holds a direction (#1074): a map zoomed out reads
them, and the average of 350° and 10° is 180° — the opposite way. So a
direction's overview holds cells of the field, never averages of them, however
the direction came to be: computed from u and v, read from a file as it is,
copied from an Upstream, or made by a product.
"""

import shutil
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import rasterio
from django.test import SimpleTestCase, override_settings
from rasterio.transform import from_origin

from georiva.core.models import Catalog, Collection, Item, Unit, Variable
from georiva.core.testing import AssetsBucketTestCase
from georiva.formats.geotiff import GeoTIFFFormatPlugin
from georiva.geoprocessing import wind_from_direction
from georiva.harvest.materialize import materialize
from georiva.harvest.tests.support import HarvestFeedMixin, day, rain_href
from georiva.ingestion.asset_writer import AssetWriter
from georiva.ingestion.extractor import VariableExtractor
from georiva.ingestion.handlers.asset_handler import AssetHandler
from georiva.ingestion.materialization import AssetMaterializer
from georiva.organisations.testing import make_organisation
from georiva.processing.engine import _register_asset
from georiva.processing.units import OutputAsset

TIME = datetime(2026, 3, 1, 12, tzinfo=UTC)
SIZE = 16
BOUNDS = (30.0, -8.0, 46.0, 8.0)
#: Every 2 x 2 block holds 350° and 10° alike: north, whose average is 180°, south.
NORTHERLY = np.where(np.indices((SIZE, SIZE)).sum(axis=0) % 2, 350.0, 10.0).astype("float32")


def unit(symbol):
    return Unit.objects.filter(symbol=symbol).first() or Unit.objects.create(symbol=symbol, name=f"test {symbol}")


def tiff(path, bands):
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=SIZE,
        height=SIZE,
        count=len(bands),
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(30.0, 8.0, 1.0, 1.0),
    ) as dst:
        dst.write(np.stack(bands).astype("float32"))
    return path


class DirectionsInACogTestCase(AssetsBucketTestCase):
    def setUp(self):
        super().setUp()
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        self.enterContext(override_settings(GEORIVA_TEMP_DIR=str(self.folder)))
        self.writer = AssetWriter(self.bucket)

    def levels(self, asset):
        """What the asset's COG holds at full resolution, and in its first overview."""
        path = Path(self.tmp) / asset.href
        with rasterio.open(path) as cog:
            full = cog.read(1)
        with rasterio.open(path, overview_level=0) as cog:
            self.assertEqual(cog.shape, (SIZE // 2, SIZE // 2))
            return full, cog.read(1)

    def assert_northerly(self, asset):
        full, overview = self.levels(asset)
        # A direction computed from u and v is within a rounding of its angle.
        np.testing.assert_allclose(full, NORTHERLY, atol=1e-3)
        north = np.isclose(overview, 350, atol=1e-3) | np.isclose(overview, 10, atol=1e-3)
        self.assertTrue(north.all(), f"the overview holds {np.unique(overview)}")


class DirectionOverviewTests(DirectionsInACogTestCase):
    def setUp(self):
        super().setUp()
        catalog = Catalog.objects.create(
            organisation=make_organisation("kenya"), name="Models", slug="models", file_format="geotiff"
        )
        self.collection = Collection.objects.create(catalog=catalog, name="Wind", slug="wind")
        self.item = Item.objects.create(collection=self.collection, time=TIME)

    def variable(self, symbol="°", sources=None, **fields):
        return Variable.objects.create(
            collection=self.collection,
            name="Field",
            slug="field",
            source_unit=unit(symbol),
            unit=unit(symbol),
            sources=sources or [("primary", {"source_name": "band_1"})],
            **fields,
        )

    def ingested(self, variable, *bands):
        handler = AssetHandler(self.writer, VariableExtractor(GeoTIFFFormatPlugin()))
        (asset,) = handler.process_variable(
            item=self.item,
            variable=variable,
            local_path=tiff(self.folder / "wind_20260301T120000.tif", bands),
            timestamp=TIME,
            bounds=BOUNDS,
            crs="EPSG:4326",
            width=SIZE,
            height=SIZE,
        )
        return asset

    def test_a_direction_computed_from_u_and_v_is_not_averaged(self):
        u, v = -np.sin(np.radians(NORTHERLY)), -np.cos(np.radians(NORTHERLY))
        np.testing.assert_allclose(wind_from_direction(u, v), NORTHERLY, atol=1e-3)
        variable = self.variable(
            transform_type=Variable.TransformType.VECTOR_DIRECTION,
            sources=[("u_component", {"source_name": "band_1"}), ("v_component", {"source_name": "band_2"})],
        )

        self.assert_northerly(self.ingested(variable, u, v))

    def test_a_direction_read_from_a_file_by_its_standard_name_is_not_averaged(self):
        variable = self.variable(standard_name="sea_surface_wave_from_direction")

        self.assert_northerly(self.ingested(variable, NORTHERLY))

    def test_a_direction_read_from_a_file_saying_only_its_unit_is_not_averaged(self):
        self.assert_northerly(self.ingested(self.variable("Degree true"), NORTHERLY))

    def test_any_other_field_is_still_averaged(self):
        full, overview = self.levels(self.ingested(self.variable("K", standard_name="air_temperature"), NORTHERLY))

        np.testing.assert_array_equal(full, NORTHERLY)
        np.testing.assert_array_equal(overview, np.full_like(overview, 180.0))

    def test_a_products_direction_is_not_averaged(self):
        # As the engine makes a product's output Variable: a unit, and no standard name.
        output = OutputAsset(
            variable=self.variable("degree"), array=NORTHERLY, bounds=list(BOUNDS), width=SIZE, height=SIZE
        )

        (asset,), _ = _register_asset(self.item, output, self.writer, AssetMaterializer(self.writer))

        self.assert_northerly(asset)


class HarvestedDirectionOverviewTests(HarvestFeedMixin, DirectionsInACogTestCase):
    def test_the_local_copy_of_a_remote_direction_is_not_averaged(self):
        variable = self.map_variable("rainfall")
        Variable.objects.filter(pk=variable.pk).update(standard_name="wind_from_direction")
        self.upstream.add_item(day(3), {"rainfall": rain_href(3)})
        self.upstream.rasters[rain_href(3)] = NORTHERLY
        self.harvest()
        asset = variable.assets.get()
        self.feed.materialize_start = day(3)
        self.feed.save()

        materialize(asset.pk, upstream=self.upstream, writer=self.writer)

        asset.refresh_from_db()
        self.assert_northerly(asset)


class HoldsADirectionTests(SimpleTestCase):
    """``Variable.holds_direction``: which Variables' values are angles on a circle."""

    def holds(self, symbol="", standard_name="", transform=Variable.TransformType.PASSTHROUGH):
        return Variable(
            source_unit=Unit(symbol=symbol), standard_name=standard_name, transform_type=transform
        ).holds_direction

    def test_a_direction_transform_does(self):
        self.assertTrue(self.holds("m/s", transform=Variable.TransformType.VECTOR_DIRECTION))

    def test_its_standard_name_says(self):
        for name, expected in {
            "wind_from_direction": True,
            "sea_water_velocity_to_direction": True,
            "sea_surface_wave_from_direction_at_variance_spectral_density_maximum": True,
            "direction_of_sea_ice_velocity": True,
            "solar_azimuth_angle": True,
            # Angles, but not on a circle: their averages are sound.
            "solar_zenith_angle": False,
            "sea_surface_wave_directional_spread": False,
            "wind_speed": False,
        }.items():
            with self.subTest(name):
                self.assertIs(self.holds("degree", name), expected)

    def test_with_no_standard_name_its_unit_says(self):
        for symbol, expected in {
            "°": True,
            "degree": True,
            "degrees": True,
            "deg": True,
            "Degree true": True,
            "degrees_true": True,
            "radian": True,
            "°C": False,
            "degC": False,
            "degrees_north": False,
            "dimensionless": False,
            "%": False,
            "m/s": False,
            "": False,
            "not a unit": False,
        }.items():
            with self.subTest(symbol):
                self.assertIs(self.holds(symbol), expected)
