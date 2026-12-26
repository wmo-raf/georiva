"""A grid is stored where it is, in its own CRS, and only the extent recorded for the catalog is wrapped
and cut to -180..180 and -90..90 (#1074, bugs 10-13).

As in ``test_orientation``, every cell holds its own place, ``1000 × latitude + longitude``, and every test
reads the COG the pipeline wrote.
"""

from unittest import mock

import eccodes
import numpy as np
import rasterio
import xarray as xr
from adminboundarymanager.models import AdminBoundary
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.test import override_settings
from rasterio.crs import CRS
from rasterio.transform import Affine
from rasterio.warp import transform_bounds

from georiva.analysis.zonal_stats.service import _grid_of, compute_stats_from_array
from georiva.core import values
from georiva.formats.geotiff import GeoTIFFFormatPlugin
from georiva.formats.grib import GRIBFormatPlugin
from georiva.formats.netcdf import NetCDFFormatPlugin
from georiva.formats.tests.published import TIME, PublishedFixture, place, place_in
from georiva.processing.workflows.load import _grid as load_grid
from georiva.stac.serializers import STACItemSerializer

# A global grid with centres on the poles, as GFS and ERA5 have it, at 2.5°: 73 rows, 144 columns.
POLE_TO_POLE = np.linspace(90.0, -90.0, 73)
FROM_GREENWICH = np.arange(144) * 2.5
FROM_THE_ANTIMERIDIAN = np.arange(144) * 2.5 - 180
GLOBE = (-181.25, -91.25, 178.75, 91.25)
GLOBE_EXTENT = (-180.0, -90.0, 178.75, 90.0)

# Mali's box: it crosses Greenwich. In 2.5° cells centred on multiples of 2.5°, what it covers.
MALI = (-12.2, 10.1, 4.3, 25.0)
MALI_CELLS = (-13.75, 8.75, 6.25, 26.25)
# Senegal's box: wholly west of Greenwich.
SENEGAL = (-17.5, 12.3, -11.3, 16.7)
SENEGAL_CELLS = (-18.75, 11.25, -11.25, 18.75)

# UTM 37 south over Kenya and Tanzania: 20 km cells, 30 columns and 40 rows.
UTM = "EPSG:32737"
UTM_X = 200_000 + 20_000 * np.arange(30) + 10_000
UTM_Y = 10_000_000 - 20_000 * np.arange(40) - 10_000
UTM_BOUNDS = (200_000.0, 9_200_000.0, 800_000.0, 10_000_000.0)


# West Africa on whole degrees.
LATS, LONS = np.arange(19.5, 9.0, -1), np.arange(-19.5, -9.0)


def write_geotiff(root, data, y, x, crs="EPSG:4326"):
    x_res = x[1] - x[0]
    y_res = y[0] - y[1] if len(y) > 1 else x_res
    path = root / "20260101.tif"
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=len(x),
        height=len(y),
        count=1,
        dtype="float32",
        crs=crs,
        transform=Affine(x_res, 0, x[0] - x_res / 2, 0, -y_res, y[0] + y_res / 2),
    ) as dst:
        dst.write(data, 1)
    return path


def wrapped(lons) -> np.ndarray:
    """``lons`` in -180..180: what a cell stored at 200°E holds is that it lies at 160°W."""
    lons = np.asarray(lons)
    return np.where(lons >= 180, lons - 360, lons)


class GlobalGridTests:
    """What each format's handler must do of a global grid. ``file(lats, lons)`` stores ``place`` of each cell."""

    def test_a_global_grid_from_greenwich(self):
        self.assert_published(self.file(POLE_TO_POLE, FROM_GREENWICH), GLOBE, extent=GLOBE_EXTENT)

    def test_a_global_grid_from_greenwich_whose_cells_begin_there(self):
        self.assert_published(self.file(POLE_TO_POLE[:-1] - 1.25, FROM_GREENWICH + 1.25), (-180.0, -90.0, 180.0, 90.0))

    def test_a_global_grid_from_the_antimeridian(self):
        self.assert_published(self.file(POLE_TO_POLE, FROM_THE_ANTIMERIDIAN), GLOBE, extent=GLOBE_EXTENT)

    @override_settings(GEORIVA_CHUNK_THRESHOLD_PIXELS=1)
    def test_a_global_grid_read_in_blocks(self):
        lons = 0.15 * np.arange(2400)

        self.assert_published(
            self.file(np.array([10.0, 9.85, 9.7]), lons),
            (-180.075, 9.625, 179.925, 10.075),
            extent=(-180.0, 9.625, 179.925, 10.075),
        )

    def test_a_global_grid_from_greenwich_clipped_across_it(self):
        self.assert_published(self.file(POLE_TO_POLE, FROM_GREENWICH), MALI_CELLS, boundary=MALI)

    def test_a_global_grid_from_greenwich_clipped_west_of_it(self):
        self.assert_published(self.file(POLE_TO_POLE, FROM_GREENWICH), SENEGAL_CELLS, boundary=SENEGAL)

    def test_a_grid_wholly_east_of_180(self):
        self.assert_published(self.file(np.arange(5.0, -5.0, -1), np.arange(190.0, 200.0)), (-170.5, -4.5, -160.5, 5.5))

    def test_a_grid_crossing_the_antimeridian_is_refused(self):
        with self.assertRaisesRegex(ValueError, "antimeridian"):
            self.ingest(self.file(np.arange(5.0, -5.0, -1), np.arange(170.0, 190.0)))


class NarrowWindowTests:
    """A boundary under which there is one row, one column or one cell (#1074, bug 13)."""

    def narrow(self):
        return self.file(LATS, LONS)

    def test_one_row(self):
        # The Gambia on a 1° grid.
        gambia = (-16.8, 13.1, -13.8, 13.8)

        self.assert_published(self.narrow(), (-17.0, 13.0, -13.0, 14.0), boundary=gambia)

    def test_one_column(self):
        self.assert_published(self.narrow(), (-17.0, 12.0, -16.0, 16.0), boundary=(-16.8, 12.1, -16.1, 15.8))

    def test_one_cell(self):
        self.assert_published(self.narrow(), (-17.0, 13.0, -16.0, 14.0), boundary=(-16.8, 13.1, -16.1, 13.8))

    def test_a_file_of_one_row(self):
        # Its height is not said: the cell is taken to be square.
        self.assert_published(self.file(np.array([10.0]), np.arange(20.0, 25.0, 0.5)), (19.75, 9.75, 24.75, 10.25))


class ProjectedGridTests:
    """A grid in a declared projected CRS is stored in it."""

    def test_a_projected_grid(self):
        item, _, _ = self.assert_published(
            self.projected(), UTM_BOUNDS, crs=UTM, extent=transform_bounds(UTM, "EPSG:4326", *UTM_BOUNDS)
        )

        self.assertEqual(item.crs, UTM)
        self.assertEqual(tuple(item.grid_bounds), UTM_BOUNDS)
        self.assertEqual((item.resolution_x, item.resolution_y), (20_000, 20_000))

    def test_a_projected_grid_clipped(self):
        # 37°E is 277.6 km and 39°E, the zone's middle, 500 km; 4°S is 9 557.8 km and 2°S 9 778.9 km:
        # out to whole 20 km cells.
        boundary = (37.0, -4.0, 39.0, -2.0)
        _, _, data = self.assert_published(
            self.projected(),
            (260_000.0, 9_540_000.0, 500_000.0, 9_780_000.0),
            crs=UTM,
            boundary=boundary,
            extent=transform_bounds(UTM, "EPSG:4326", 260_000, 9_540_000, 500_000, 9_780_000),
        )

        # Only the cells inside the boundary hold a value: each says it lies from 4°S to 2°S.
        inside = data[np.isfinite(data)]
        self.assertGreaterEqual(inside.min(), -4000 + 37)
        self.assertLessEqual(inside.max(), -2000 + 39)
        # 2° by 2° there is about 222 km by 221 km, 122 cells of 20 km.
        self.assertAlmostEqual(inside.size, 122, delta=6)


class ReadersOfAProjectedGridTests(PublishedFixture):
    """What reads the COG of a projected grid finds each place where it is."""

    plugin_class = GeoTIFFFormatPlugin
    source_name = "band_1"

    def setUp(self):
        super().setUp()
        self.item, cog = self.ingest(write_geotiff(self.root, place_in(UTM, UTM_Y, UTM_X), UTM_Y, UTM_X, UTM))
        assets = mock.Mock()
        assets.open_raster.side_effect = lambda key: rasterio.open(cog)
        self.enterContext(mock.patch("georiva.core.storage.asset_location.storage", mock.Mock(assets=assets)))
        self.asset = self.item.assets.get()

    def test_a_point(self):
        # 20 km cells: the cell's own latitude is at most a tenth of a degree away.
        self.assertAlmostEqual(values.point(self.asset, 38.0, -3.0), -3000 + 38, delta=100)

    def test_the_cells_under_a_box(self):
        field = values.window(self.asset, (37.0, -4.0, 39.0, -2.0))

        self.assertGreater(field.data.size, 120)
        self.assertGreaterEqual(field.data.min(), -4250)
        self.assertLessEqual(field.data.max(), -1750)

    def test_area_statistics(self):
        area = AdminBoundary.objects.create(
            name_0="Testland", gid_0="TST", level=1, geom=MultiPolygon(Polygon.from_bbox((37.0, -4.0, 39.0, -2.0)))
        )
        field = values.field(self.asset)

        (stats,) = compute_stats_from_array(field.data, field.transform, field.crs, [area])

        self.assertAlmostEqual(stats["mean"], -3000 + 38, delta=20)
        self.assertGreaterEqual(stats["min"], -4000)
        self.assertLessEqual(stats["max"], -1950)

    def test_its_grid_is_the_one_areas_are_counted_on(self):
        grid = _grid_of(self.collection)

        self.assertEqual(tuple(grid.transform)[:6], (20_000, 0, 200_000, 0, -20_000, 10_000_000))
        self.assertEqual(grid.crs, UTM)

    def test_stac_describes_the_raster_in_its_crs_and_its_box_in_degrees(self):
        properties = STACItemSerializer(self.item, context={"variable": self.asset.variable}).get_properties(self.item)

        self.assertEqual(properties["proj:epsg"], 32737)
        self.assertEqual(properties["proj:transform"], [20_000, 0, 200_000, 0, -20_000, 10_000_000])
        self.assertLess(self.item.bounds[2], 45)

    def test_a_product_refuses_it(self):
        with self.assertRaisesRegex(ValueError, "CRS EPSG:32737"):
            load_grid(self.asset)

    def test_a_grid_in_degrees_ingested_over_it_replaces_all_it_said(self):
        self.ingest(write_geotiff(self.root, place(LATS, LONS), LATS, LONS))

        self.item.refresh_from_db()
        self.assertEqual(self.item.crs, "EPSG:4326")
        self.assertIsNone(self.item.raster_bounds)
        self.assertEqual(self.item.grid_bounds, [-20.0, 9.0, -9.0, 20.0])
        self.assertEqual((self.item.width, self.item.height, self.item.resolution_x), (11, 11, 1.0))


class ReadersOfAGridMeasuredFromParisTests(PublishedFixture):
    """Voirol 1875 (Paris), over northern Algeria: geographic, in grads, and 2.34 degrees off (#1080)."""

    plugin_class = GeoTIFFFormatPlugin
    source_name = "band_1"
    PARIS = "EPSG:4811"

    def setUp(self):
        super().setUp()
        y, x = np.arange(41.95, 38.0, -0.1), np.arange(-4.95, 8.0, 0.1)
        self.item, cog = self.ingest(write_geotiff(self.root, place_in(self.PARIS, y, x), y, x, self.PARIS))
        assets = mock.Mock()
        assets.open_raster.side_effect = lambda key: rasterio.open(cog)
        self.enterContext(mock.patch("georiva.core.storage.asset_location.storage", mock.Mock(assets=assets)))
        self.asset = self.item.assets.get()

    def test_its_extent_is_in_degrees_from_greenwich(self):
        true = transform_bounds(self.PARIS, "EPSG:4326", -5.0, 38.0, 8.0, 42.0)

        np.testing.assert_allclose(self.asset.extent, true, atol=1e-6)

    def test_a_point(self):
        # Algiers.
        self.assertAlmostEqual(values.point(self.asset, 3.05, 36.75), 36750 + 3, delta=60)

    def test_a_product_refuses_it(self):
        with self.assertRaisesRegex(ValueError, "not longitudes and latitudes"):
            load_grid(self.asset)


class NetCDFPlacementTests(GlobalGridTests, NarrowWindowTests, ProjectedGridTests, PublishedFixture):
    plugin_class = NetCDFFormatPlugin

    def write(self, data, y, x, *, names=("lat", "lon"), units=(None, None), **attrs):
        ds = xr.Dataset(
            {"t": (("time", *names), data[None])},
            coords={
                "time": [np.datetime64(TIME.replace(tzinfo=None))],
                names[0]: (names[0], y, {"units": units[0]} if units[0] else {}),
                names[1]: (names[1], x, {"units": units[1]} if units[1] else {}),
            },
            attrs=attrs,
        )
        path = self.root / "grid.nc"
        ds.to_netcdf(path, engine="netcdf4")
        return path

    def file(self, lats, lons):
        return self.write(place(lats, wrapped(lons)), lats, lons)

    def projected(self, **kwargs):
        return self.write(place_in(UTM, UTM_Y, UTM_X), UTM_Y, UTM_X, names=("y", "x"), **{"crs": UTM, **kwargs})

    def test_a_projected_crs_declared_as_wkt(self):
        self.assert_published(
            self.projected(crs=CRS.from_user_input(UTM).to_wkt()),
            UTM_BOUNDS,
            crs=UTM,
            extent=transform_bounds(UTM, "EPSG:4326", *UTM_BOUNDS),
        )

    def test_projected_axes_not_in_the_units_of_their_crs_are_refused(self):
        path = self.write(
            place_in(UTM, UTM_Y, UTM_X), UTM_Y / 1000, UTM_X / 1000, names=("y", "x"), units=("km", "km"), crs=UTM
        )

        with self.assertRaisesRegex(ValueError, "km"):
            self.ingest(path)

    def test_a_crs_that_cannot_be_read_is_refused(self):
        with self.assertRaisesRegex(ValueError, "UTM zone 37"):
            self.ingest(self.projected(crs="UTM zone 37"))


class GeoTIFFPlacementTests(GlobalGridTests, NarrowWindowTests, ProjectedGridTests, PublishedFixture):
    plugin_class = GeoTIFFFormatPlugin
    source_name = "band_1"

    def write(self, data, y, x, crs="EPSG:4326"):
        return write_geotiff(self.root, data, y, x, crs)

    def file(self, lats, lons):
        return self.write(place(lats, wrapped(lons)), lats, lons)

    def projected(self):
        return self.write(place_in(UTM, UTM_Y, UTM_X), UTM_Y, UTM_X, UTM)

    def test_a_global_grid_repeating_its_seam_column(self):
        self.assert_published(self.file(POLE_TO_POLE, np.arange(145) * 2.5), GLOBE, extent=GLOBE_EXTENT)

    def test_a_projected_grid_without_an_epsg_code(self):
        # An Africa-wide Albers of its own: its WKT is longer than any code.
        albers = "+proj=aea +lat_1=20 +lat_2=-23 +lat_0=0 +lon_0=25 +datum=WGS84 +units=m"
        x, y = 100_000 * np.arange(10) + 50_000.0, 50_000.0 - 100_000 * np.arange(12)
        bounds = (0.0, -1_100_000.0, 1_000_000.0, 100_000.0)

        item, _, _ = self.assert_published(
            self.write(place_in(albers, y, x), y, x, albers),
            bounds,
            crs=albers,
            extent=transform_bounds(albers, "EPSG:4326", *bounds),
        )

        self.assertEqual(CRS.from_user_input(item.crs), CRS.from_user_input(albers))

    def test_metres_without_a_crs_are_refused(self):
        with self.assertRaisesRegex(ValueError, "not in degrees"):
            self.ingest(self.write(place_in(UTM, UTM_Y, UTM_X), UTM_Y, UTM_X, None))


class GRIBPlacementTests(GlobalGridTests, NarrowWindowTests, PublishedFixture):
    plugin_class = GRIBFormatPlugin
    source_name = "2t"

    def message(self, sample, keys, data):
        handle = eccodes.codes_grib_new_from_samples(sample)
        try:
            for key, value in {**keys, "dataDate": 20260101, "dataTime": 0, "bitsPerValue": 24}.items():
                eccodes.codes_set(handle, key, value)
            eccodes.codes_set(handle, "shortName", "2t")
            eccodes.codes_set_values(handle, np.asarray(data, dtype="float64").ravel())
            path = self.root / "grid.grib2"
            with open(path, "wb") as f:
                eccodes.codes_write(handle, f)
        finally:
            eccodes.codes_release(handle)
        return path

    def file(self, lats, lons):
        keys = {
            "Ni": len(lons),
            "Nj": len(lats),
            "latitudeOfFirstGridPointInDegrees": float(lats[0]),
            "latitudeOfLastGridPointInDegrees": float(lats[-1]),
            "longitudeOfFirstGridPointInDegrees": float(lons[0]),
            "longitudeOfLastGridPointInDegrees": float(lons[-1]),
            "iDirectionIncrementInDegrees": float(lons[1] - lons[0]),
        }
        keys["jDirectionIncrementInDegrees"] = float(lats[0] - lats[1]) if len(lats) > 1 else 0.5
        return self.message("regular_ll_sfc_grib2", keys, place(lats, wrapped(lons)))

    def test_a_lambert_grid_is_refused(self):
        keys = {
            "gridType": "lambert",
            "Nx": 6,
            "Ny": 5,
            "latitudeOfFirstGridPointInDegrees": -5.0,
            "longitudeOfFirstGridPointInDegrees": 33.0,
            "LoVInDegrees": 37.0,
            "DxInMetres": 100_000,
            "DyInMetres": 100_000,
            "Latin1InDegrees": -2.0,
            "Latin2InDegrees": 2.5,
        }
        path = self.message("regular_ll_sfc_grib2", keys, np.zeros((5, 6)))

        with self.assertRaisesRegex(ValueError, "lambert"):
            self.ingest(path)

    def test_a_reduced_gaussian_grid_is_refused(self):
        handle = eccodes.codes_grib_new_from_samples("reduced_gg_sfc_grib2")
        path = self.root / "reduced.grib2"
        try:
            eccodes.codes_set(handle, "shortName", "2t")
            eccodes.codes_set(handle, "dataDate", 20260101)
            eccodes.codes_set(handle, "dataTime", 0)
            with open(path, "wb") as f:
                eccodes.codes_write(handle, f)
        finally:
            eccodes.codes_release(handle)

        with self.assertRaisesRegex(ValueError, "reduced_gg"):
            self.ingest(path)
