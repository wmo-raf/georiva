"""The values a file holds are the values stored: none erased, none kept that means "no value", and none left
packed (#1074, bugs 19 and 20).

What ingestion stores is read back from the COG the pipeline wrote. ``open_variable`` of a GeoTIFF, which the
push feed wizard reads a sample with, is held to the same: every cell its own place.
"""

import netCDF4
import numpy as np
import rasterio
from django.core.files.uploadedfile import SimpleUploadedFile
from rasterio.enums import ColorInterp
from rasterio.transform import Affine

from georiva.formats.base import NotInFileError, UnsupportedGridError
from georiva.formats.geotiff import GeoTIFFFormatPlugin
from georiva.formats.netcdf import NetCDFFormatPlugin
from georiva.formats.tests.published import PublishedFixture, place
from georiva.ingestion.upload_wizard_views import scan_sample

NAN = np.nan


class NetCDFFillValueTests(PublishedFixture):
    plugin_class = NetCDFFormatPlugin

    def stored(self, dtype, raw, *, fill=None, **attrs):
        """The COG's cells for a file holding ``raw`` in its two rows, north first, as the file has them."""
        path = self.root / "packed.nc"
        with netCDF4.Dataset(path, "w") as ds:
            for name, axis, units in (("lat", [1.0, 0.0], "degrees_north"), ("lon", [30.0, 31.0], "degrees_east")):
                ds.createDimension(name, 2)
                ds.createVariable(name, "f8", (name,))[:] = axis
                ds[name].units = units
            field = ds.createVariable("t", dtype, ("lat", "lon"), fill_value=fill)
            field.set_auto_maskandscale(False)
            field.setncatts(attrs)
            field[:] = np.array(raw, dtype=dtype)
        _item, cog = self.ingest(path)
        with rasterio.open(cog) as src:
            return src.read(1)

    def test_a_value_equal_to_the_packed_fill_value_is_kept(self):
        # 120 is 0.0 °C, and 0, the fill value as packed, is no value.
        cells = self.stored("u1", [[120, 0], [121, 119]], fill=0, scale_factor=0.5, add_offset=-60.0)

        np.testing.assert_array_equal(cells, [[0.0, NAN], [0.5, -0.5]])

    def test_a_fill_value_of_unpacked_values(self):
        cells = self.stored("f4", [[1, -9999.9], [2, 3]], fill=-9999.9)

        np.testing.assert_array_equal(cells, [[1, NAN], [2, 3]])

    def test_whole_numbers_of_hours(self):
        # xarray takes a variable in hours for a duration, and leaves its missing cells as a number.
        cells = self.stored("i2", [[5, -99], [0, 7]], fill=-99, units="hours")

        np.testing.assert_array_equal(cells, [[5, NAN], [0, 7]])

    def test_a_missing_value_written_as_text(self):
        cells = self.stored("f4", [[1, -9999], [2, 3]], missing_value="-9999")

        np.testing.assert_array_equal(cells, [[1, NAN], [2, 3]])

    def test_a_missing_value_written_as_text_of_packed_values(self):
        cells = self.stored("i2", [[10, -1], [0, 20]], missing_value="-1", scale_factor=0.5, add_offset=0.5)

        np.testing.assert_array_equal(cells, [[5.5, NAN], [0.5, 10.5]])

    def test_a_missing_value_that_is_no_number_is_passed_over(self):
        cells = self.stored("f4", [[1, 2], [3, 4]], missing_value="none")

        np.testing.assert_array_equal(cells, [[1, 2], [3, 4]])


class GeoTIFFFixture(PublishedFixture):
    plugin_class = GeoTIFFFormatPlugin
    source_name = "band_1"

    def write(
        self,
        *bands,
        dtype="float32",
        west=30.0,
        south_up=False,
        cell=1.0,
        scale=None,
        shown=None,
        colorinterp=None,
        **profile,
    ):
        """Each of ``bands`` in the order the file stores its rows, over cells of ``cell`` degrees from 0N down
        (or up). ``shown`` is its internal mask: 0 hides a cell."""
        path = self.root / "20260101.tif"
        rows, columns = np.shape(bands[0])
        with (
            rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True),
            rasterio.open(
                path,
                "w",
                driver="GTiff",
                width=columns,
                height=rows,
                count=len(bands),
                dtype=dtype,
                crs="EPSG:4326",
                transform=Affine(cell, 0, west, 0, cell if south_up else -cell, 0),
                **profile,
            ) as dst,
        ):
            if colorinterp:
                dst.colorinterp = colorinterp
            for number, band in enumerate(bands, 1):
                dst.write(np.asarray(band).astype(dtype), number)
            if scale:
                dst.scales, dst.offsets = zip(*[scale] * len(bands), strict=True)
            if shown is not None:
                dst.write_mask(np.asarray(shown, dtype="uint8"))
        return path


class GeoTIFFValuesTests(GeoTIFFFixture):
    def stored(self, *args, **kwargs):
        _item, cog = self.ingest(self.write(*args, **kwargs))
        with rasterio.open(cog) as src:
            return src.read(1)

    def test_the_scale_and_offset_a_band_declares(self):
        cells = self.stored([[2950, -1], [0, 10]], dtype="int16", nodata=-1, scale=(0.1, -5.0))

        np.testing.assert_allclose(cells, [[290.0, NAN], [-5.0, -4.0]], rtol=1e-6)

    def test_a_scaled_value_equal_to_the_nodata_value_is_kept(self):
        cells = self.stored([[120, 0], [121, 119]], dtype="uint8", nodata=0, scale=(0.5, -60.0))

        np.testing.assert_array_equal(cells, [[0.0, NAN], [0.5, -0.5]])

    def test_nodata_values_float32_cannot_hold_exactly(self):
        for nodata in (-9999.9, -99.9, 1e20, -3.4e38, 9.969209968386869e36):
            with self.subTest(nodata=nodata):
                self.collection.items.all().delete()
                np.testing.assert_array_equal(self.stored([[1, nodata], [2, 3]], nodata=nodata), [[1, NAN], [2, 3]])

    def test_a_cell_the_files_mask_hides_has_no_value(self):
        # 0 is a value here, so nothing but the mask says which cells have none.
        cells = self.stored([[0, 5], [0, 7]], shown=[[255, 0], [0, 255]])

        np.testing.assert_array_equal(cells, [[0, NAN], [NAN, 7]])

    def test_a_masked_file_that_is_packed_and_declares_nodata_too(self):
        cells = self.stored(
            [[10, 20], [-1, 40]], dtype="int16", nodata=-1, scale=(0.5, 1.0), shown=[[255, 0], [255, 255]]
        )

        np.testing.assert_array_equal(cells, [[6, NAN], [NAN, 21]])

    def test_a_cell_an_alpha_band_makes_transparent_has_no_value(self):
        # GDAL makes a mask of an alpha band of whole numbers only, and of none beside a nodata value.
        for dtype, nodata in (("uint8", None), ("float32", None), ("uint8", 9)):
            with self.subTest(dtype, nodata=nodata):
                self.collection.items.all().delete()
                cells = self.stored(
                    [[4, 5], [6, 7]],
                    [[255, 0], [0, 255]],
                    dtype=dtype,
                    nodata=nodata,
                    colorinterp=(ColorInterp.gray, ColorInterp.alpha),
                )

                np.testing.assert_array_equal(cells, [[4, NAN], [NAN, 7]])

    def test_a_mask_is_laid_out_as_its_cells_are(self):
        """A global grid from 0 to 360, stored south up: its cells are put in another order as they are read."""
        band = np.arange(16.0).reshape(2, 8)
        shown = np.where(np.isin(band, (1, 6, 11)), 0, 255)
        masked = self.stored(band, west=0.0, cell=45.0, south_up=True, shown=shown)
        self.collection.items.all().delete()
        marked = self.stored(np.where(shown, band, -1), west=0.0, cell=45.0, south_up=True, nodata=-1)

        self.assertEqual(np.isnan(marked).sum(), 3)
        np.testing.assert_array_equal(masked, marked)


class OpenAGeoTIFFTests(GeoTIFFFixture):
    def assert_opened(self, path, bounds, window=None, band="band_1"):
        """What ``open_variable`` hands out covers ``bounds``, north up, each cell holding its own place."""
        with GeoTIFFFormatPlugin().open_variable(path, band, window=window) as opened:
            cells = opened.compute()
        west, south, east, north = bounds
        np.testing.assert_allclose(opened.bounds, bounds)
        self.assertEqual((opened.height, opened.width), cells.shape)
        self.assertEqual(cells.shape, (round(north - south), round(east - west)))
        np.testing.assert_allclose(cells, place(np.arange(north, south, -1) - 0.5, np.arange(west, east) + 0.5))

    def test_a_north_up_grid(self):
        path = self.write(place(-0.5 - np.arange(20), 30.5 + np.arange(30)))

        self.assert_opened(path, (30, -20, 60, 0))
        self.assert_opened(path, (35, -5, 39, -2), window=(5, 2, 4, 3))

    def test_a_south_up_grid(self):
        path = self.write(place(0.5 + np.arange(20), 30.5 + np.arange(30)), south_up=True)

        self.assert_opened(path, (30, 0, 60, 20))
        self.assert_opened(path, (35, 15, 39, 18), window=(5, 2, 4, 3))

    def test_a_global_grid_from_greenwich(self):
        lons = 0.5 + np.arange(360)
        path = self.write(place(-0.5 - np.arange(6), np.where(lons > 180, lons - 360, lons)), west=0.0)

        self.assert_opened(path, (-180, -6, 180, 0))
        # Across Greenwich, where the file's last and first columns meet.
        self.assert_opened(path, (-12, -5, 4, -2), window=(168, 2, 16, 3))

    def test_a_grid_of_several_blocks(self):
        lats, lons = -0.005 * (1 + 2 * np.arange(2100)), 30 + 0.005 * (1 + 2 * np.arange(2050))
        path = self.write(place(lats, lons), cell=0.01)

        with GeoTIFFFormatPlugin().open_variable(path, "band_1") as opened:
            self.assertGreater(opened.data.data.npartitions, 1)
            np.testing.assert_array_equal(opened.compute(), place(lats, lons))

    def test_a_later_band(self):
        cells = place(-0.5 - np.arange(4), 30.5 + np.arange(5))

        self.assert_opened(self.write(cells * 0, cells), (30, -4, 35, 0), band="band_2")

    def test_a_band_the_file_lacks(self):
        with self.assertRaisesRegex(NotInFileError, "Band 3 not found"):
            self.assert_opened(self.write([[1, 2]], [[3, 4]]), (30, -1, 32, 0), band="band_3")

    def test_a_rotated_raster_is_refused(self):
        path = self.write([[1.0, 2.0], [3.0, 4.0]])
        with rasterio.open(path, "r+") as dst:
            dst.transform = Affine(1, 0.5, 30, 0.5, -1, 0)

        with self.assertRaises(UnsupportedGridError):
            self.assert_opened(path, (30, -2, 32, 0))


class AGeoTIFFSampleTests(GeoTIFFFixture):
    """The push feed wizard proposes a value range from the values a sample holds."""

    def scanned(self, *args, **kwargs):
        path = self.write(*args, **kwargs)
        found = scan_sample(SimpleUploadedFile("20260101.tif", path.read_bytes()))
        self.assertNotIn("error", found)
        return [(v["value_min"], v["value_max"]) for v in found["variables"]]

    def test_a_range_for_each_band(self):
        found = self.scanned([[1, 9], [5, -9999]], [[100, 300], [200, -9999]], nodata=-9999)

        self.assertEqual(found, [(1, 9), (100, 300)])

    def test_the_range_is_of_the_values_and_not_of_how_they_are_packed(self):
        found = self.scanned([[2900, 3100], [-1, 3000]], dtype="int16", nodata=-1, scale=(0.1, 0))

        self.assertEqual(found, [(290, 310)])

    def test_a_sample_of_no_values(self):
        self.assertEqual(self.scanned([[-1, -1], [-1, -1]], nodata=-1), [(None, None)])
