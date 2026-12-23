"""Whatever order a file stores its rows and columns in, its values land where they belong (#1074, bugs 6-9).

Every fixture's cells hold their own place, ``1000 × latitude + longitude``, and
every test reads the COG the pipeline wrote: a cell holding another place's
value was published in the wrong place. The Item's box says where the COG is.
"""

import eccodes
import numpy as np
import rasterio
import xarray as xr
from django.test import override_settings
from rasterio.transform import Affine

from georiva.formats.geotiff import GeoTIFFFormatPlugin
from georiva.formats.grib import GRIBFormatPlugin
from georiva.formats.netcdf import NetCDFFormatPlugin
from georiva.formats.tests.published import TIME, PublishedFixture, place

# 20 rows of 1° cells over 10S-10N, 30 columns over 20-50E: neither the same
# size each way nor centred on any boundary used here.
LATS = np.arange(-9.5, 10.0)
LONS = np.arange(20.5, 50.0)
WHOLE = (20.0, -10.0, 50.0, 10.0)

# A boundary in the north and west of the grid, and the cells it covers.
BOUNDARY = (30.0, 4.0, 35.0, 8.0)


class NetCDFOrientationTests(PublishedFixture):
    plugin_class = NetCDFFormatPlugin

    def file(self, lats=LATS, lons=LONS, *, dims=("time", "lat", "lon"), names=("lat", "lon"), attrs=({}, {})):
        """``place`` stored with its dimensions in the order of ``dims``."""
        lat, lon = names
        field = xr.DataArray(
            place(lats, lons)[None],
            dims=("time", lat, lon),
            coords={
                "time": [np.datetime64(TIME.replace(tzinfo=None))],
                lat: (lat, lats, attrs[0]),
                lon: (lon, lons, attrs[1]),
            },
        )
        path = self.root / "grid.nc"
        field.transpose(*dims).to_dataset(name="t").to_netcdf(path, engine="netcdf4")
        return path

    def test_a_north_up_grid(self):
        self.assert_published(self.file(LATS[::-1]), WHOLE)

    def test_a_south_up_grid(self):
        self.assert_published(self.file(), WHOLE)

    def test_a_clipped_north_up_grid(self):
        self.assert_published(self.file(LATS[::-1]), BOUNDARY, boundary=BOUNDARY)

    def test_a_clipped_south_up_grid(self):
        self.assert_published(self.file(), BOUNDARY, boundary=BOUNDARY)

    def test_longitude_before_latitude(self):
        self.assert_published(self.file(dims=("time", "lon", "lat")), WHOLE)

    def test_longitude_before_latitude_clipped(self):
        self.assert_published(self.file(dims=("lon", "lat", "time")), BOUNDARY, boundary=BOUNDARY)

    def test_columns_stored_east_to_west(self):
        self.assert_published(self.file(lons=LONS[::-1]), WHOLE)

    def test_columns_stored_east_to_west_clipped(self):
        self.assert_published(self.file(lons=LONS[::-1]), BOUNDARY, boundary=BOUNDARY)

    # NCL's names for a GRIB file's axes: only their units say what they are.
    BY_UNITS = {
        "dims": ("time", "lat_0", "lon_0"),
        "names": ("lat_0", "lon_0"),
        "attrs": ({"units": "degrees_north"}, {"units": "degrees_east"}),
    }

    def test_axes_known_by_their_units(self):
        self.assert_published(self.file(**self.BY_UNITS), WHOLE)

    def test_axes_known_by_their_units_clipped(self):
        self.assert_published(self.file(**self.BY_UNITS), BOUNDARY, boundary=BOUNDARY)

    @override_settings(GEORIVA_CHUNK_THRESHOLD_PIXELS=1)
    def test_a_south_up_grid_read_in_blocks(self):
        lats = -59.975 + 0.05 * np.arange(2100)

        self.assert_published(self.file(lats, LONS[:8]), (20.0, -60.0, 28.0, 45.0))

    def test_a_list_of_points_is_refused(self):
        # One dimension carries both coordinates: evenly spaced stations, not a grid.
        points = np.arange(5.0)
        ds = xr.Dataset(
            {"t": (("time", "station"), np.zeros((1, 5), dtype="float32"))},
            coords={
                "time": [np.datetime64(TIME.replace(tzinfo=None))],
                "lat": ("station", points),
                "lon": ("station", points + 20),
            },
        )
        path = self.root / "stations.nc"
        ds.to_netcdf(path, engine="netcdf4")

        with self.assertRaisesRegex(ValueError, "station.*list of points"):
            self.ingest(path)


class GeoTIFFOrientationTests(PublishedFixture):
    plugin_class = GeoTIFFFormatPlugin
    source_name = "band_1"

    def file(self, lats=LATS, lons=LONS, transform=None):
        x_res, y_res = lons[1] - lons[0], lats[1] - lats[0]
        path = self.root / "20260101.tif"
        with rasterio.open(
            path,
            "w",
            driver="GTiff",
            width=len(lons),
            height=len(lats),
            count=1,
            dtype="float32",
            crs="EPSG:4326",
            transform=transform or Affine(x_res, 0, lons[0] - x_res / 2, 0, y_res, lats[0] - y_res / 2),
        ) as dst:
            dst.write(place(lats, lons), 1)
        return path

    def test_a_north_up_grid_clipped(self):
        self.assert_published(self.file(LATS[::-1]), BOUNDARY, boundary=BOUNDARY)

    def test_a_south_up_grid(self):
        self.assert_published(self.file(), WHOLE)

    def test_a_south_up_grid_clipped(self):
        self.assert_published(self.file(), BOUNDARY, boundary=BOUNDARY)

    @override_settings(GEORIVA_CHUNK_THRESHOLD_PIXELS=1)
    def test_a_south_up_grid_read_in_blocks(self):
        lats = -59.975 + 0.05 * np.arange(2100)

        self.assert_published(self.file(lats, LONS[:8]), (20.0, -60.0, 28.0, 45.0))

    def test_rounding_in_the_geotransform_is_not_a_rotation(self):
        path = self.file(LATS[::-1], transform=Affine(1, 1e-12, 20, 1e-12, -1, 10))

        self.assert_published(path, WHOLE)

    def test_a_rotated_or_mirrored_grid_is_refused(self):
        for name, transform in {
            "rotated": Affine(1, 0.2, 20, 0.2, -1, 10),
            "rotated a quarter turn": Affine(0, 1, 20, -1, 0, 10),
            "stored east to west": Affine(-1, 0, 50, 0, -1, 10),
        }.items():
            with self.subTest(name), self.assertRaisesRegex(ValueError, "rotated or stored east to west"):
                self.ingest(self.file(LATS[::-1], transform=transform))


class GRIBOrientationTests(PublishedFixture):
    plugin_class = GRIBFormatPlugin
    source_name = "2t"

    def file(self, lats=LATS, lons=LONS, *, columns_first=False):
        """``place`` in one message, scanned in the order of ``lats`` and ``lons``."""
        field = place(lats, lons).astype("float64")
        handle = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
        try:
            for key, value in {
                "Ni": len(lons),
                "Nj": len(lats),
                "iScansNegatively": int(lons[0] > lons[-1]),
                "jScansPositively": int(lats[0] < lats[-1]),
                "jPointsAreConsecutive": int(columns_first),
                "latitudeOfFirstGridPointInDegrees": float(lats[0]),
                "latitudeOfLastGridPointInDegrees": float(lats[-1]),
                "jDirectionIncrementInDegrees": abs(float(lats[1] - lats[0])),
                "longitudeOfFirstGridPointInDegrees": float(lons[0]),
                "longitudeOfLastGridPointInDegrees": float(lons[-1]),
                "iDirectionIncrementInDegrees": abs(float(lons[1] - lons[0])),
                "dataDate": 20260101,
                "dataTime": 0,
                "bitsPerValue": 24,
                "shortName": "2t",
            }.items():
                eccodes.codes_set(handle, key, value)
            eccodes.codes_set_values(handle, (field.T if columns_first else field).ravel())
            path = self.root / "grid.grib2"
            with open(path, "wb") as f:
                eccodes.codes_write(handle, f)
        finally:
            eccodes.codes_release(handle)
        return path

    def test_a_north_up_grid_clipped(self):
        self.assert_published(self.file(LATS[::-1]), BOUNDARY, boundary=BOUNDARY)

    def test_a_south_up_grid(self):
        self.assert_published(self.file(), WHOLE)

    def test_a_south_up_grid_clipped(self):
        self.assert_published(self.file(), BOUNDARY, boundary=BOUNDARY)

    @override_settings(GEORIVA_CHUNK_THRESHOLD_PIXELS=1)
    def test_a_south_up_grid_read_in_blocks(self):
        lats = -59.975 + 0.05 * np.arange(2100)

        self.assert_published(self.file(lats, LONS[:8]), (20.0, -60.0, 28.0, 45.0))

    def test_columns_scanned_east_to_west(self):
        self.assert_published(self.file(LATS[::-1], LONS[::-1]), WHOLE)

    def test_points_scanned_column_by_column(self):
        self.assert_published(self.file(columns_first=True), BOUNDARY, boundary=BOUNDARY)
