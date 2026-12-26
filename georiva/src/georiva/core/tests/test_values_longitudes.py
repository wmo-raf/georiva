"""A map kept on longitudes 0..360 is read west of Greenwich as east of it, and a place a
projection does not reach is no value (#1077).

Every cell here holds its own longitude, -180..180, so the value a read answers says which
place it read. The tile server answers the same places of the same grids alike
(``titiler-app/tests/test_places_west_of_greenwich.py``).
"""

import math
import tempfile
from dataclasses import replace
from pathlib import Path

import numpy as np
import rasterio
from affine import Affine
from rasterio.enums import ColorInterp
from rasterio.transform import from_bounds

from georiva.core import values
from georiva.core.models import Variable
from georiva.core.models.variable import VectorComponents
from georiva.core.testing import AssetsBucketTestCase
from georiva.core.tests.test_values import LocalAndRemote
from georiva.harvest.testing import LocalStore, StoreArray

#: The cell centres of each grid, 10° apart.
GRIDS = {
    "on the degree": np.arange(0.0, 360.0, 10.0),
    "repeating its first column": np.arange(0.0, 361.0, 10.0),
    "between degrees": np.arange(5.0, 360.0, 10.0),
}
LATITUDES = np.arange(-85.0, 86.0, 10.0)


def longitudes_held(longitudes) -> np.ndarray:
    signed = np.where(longitudes >= 180, longitudes - 360, longitudes)
    return np.tile(signed, (len(LATITUDES), 1)).astype(np.float32)


def raster_bytes(data, bounds, *, crs="EPSG:4326", scale=1.0, offset=0.0, **said) -> bytes:
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "grid.tif"
        height, width = data.shape
        shape = {"width": width, "height": height, "count": 1, "dtype": data.dtype}
        place = {"crs": crs, "transform": from_bounds(*bounds, width, height)}
        with rasterio.open(path, "w", driver="GTiff", **shape, **place, **said) as dst:
            dst.write(data, 1)
            dst.scales, dst.offsets = (scale,), (offset,)
        return path.read_bytes()


def box(west, south, east, north) -> dict:
    ring = [[west, south], [east, south], [east, north], [west, north], [west, south]]
    return {"type": "Polygon", "coordinates": [ring]}


class HeldEveryWay(AssetsBucketTestCase):
    """A grid held as each kind of asset a session reads: a local COG, a Remote one and a store."""

    def each(self, longitudes):
        half = (longitudes[1] - longitudes[0]) / 2
        body = raster_bytes(longitudes_held(longitudes), (longitudes[0] - half, -90, longitudes[-1] + half, 90))
        both = LocalAndRemote()
        yield "local", both.store_local(self, body)
        yield "remote", both.serve_remote(self, body)
        yield "store", self.store(longitudes, t=lambda _run, _step: longitudes_held(longitudes)).at("t", 0, 0)

    def store(self, longitudes, **fields) -> LocalStore:
        arrays = [StoreArray(name, values=field) for name, field in fields.items()]
        return LocalStore(self, latitudes=list(LATITUDES), longitudes=list(longitudes), arrays=arrays)

    def on_each_grid(self):
        """``(grid, asset, said)`` of each grid held each way, ``said`` for a failure to name them by."""
        for grid, longitudes in GRIDS.items():
            for kind, asset in self.each(longitudes):
                yield grid, asset, f"{grid}, {kind}"


class AGlobalGridFrom0To360Tests(HeldEveryWay):
    def test_a_point_is_read_either_side_of_greenwich(self):
        for _grid, asset, said in self.on_each_grid():
            for place in (-177, -93, -17, -3, 3, 38, 134):
                self.assertLessEqual(abs(values.point(asset, place, 5.0) - place), 5, (place, said))

    def test_a_point_just_west_of_the_180_line_is_still_read(self):
        for _grid, asset, said in self.on_each_grid():
            # Its cell is centred on 180, which is 180 west, or on 175.
            self.assertIn(values.point(asset, 179.0, 5.0), (-180.0, 175.0), said)

    def test_an_area_across_greenwich_counts_both_sides(self):
        for _grid, asset, said in self.on_each_grid():
            area = box(-41, 1, 41, 19)
            self.assertAlmostEqual(values.area(asset, area, "mean"), 0.0, msg=said)
            self.assertLessEqual(values.area(asset, area, "min"), -35, said)
            self.assertGreaterEqual(values.area(asset, area, "max"), 35, said)

    def test_a_window_across_greenwich_is_whole_and_in_place(self):
        for grid, asset, said in self.on_each_grid():
            field = values.window(asset, (-19, 1, 19, 9))
            centres = [-15, -5, 5, 15] if grid == "between degrees" else [-20, -10, 0, 10, 20]
            np.testing.assert_array_equal(field.data, [centres], said)
            self.assertEqual(field.transform, Affine(10, 0, centres[0] - 5, 0, -10, 10), said)

    def test_a_series_reads_each_step_west_of_greenwich(self):
        for grid, asset, said in self.on_each_grid():
            held = -15.0 if grid == "between degrees" else -20.0
            with values.session() as s:
                self.assertEqual(s.point_series([asset, asset], -17.0, 5.0), [held, held], said)
                self.assertEqual(s.area_series([asset, asset], box(-24, 1, -11, 9), "mean"), [held, held], said)

    def test_a_whole_field_runs_from_180_west_with_each_place_once(self):
        for grid, asset, said in self.on_each_grid():
            field = values.field(asset)
            west = -180 if grid == "between degrees" else -185
            self.assertEqual(field.bounds, (west, -90, west + 360, 90), said)
            np.testing.assert_array_equal(field.data[0], np.arange(west + 5, west + 360, 10), said)

    def test_a_vector_is_computed_west_of_greenwich(self):
        for grid, longitudes in GRIDS.items():
            twice = np.where(longitudes_held(longitudes) < 0, 2.0, 1.0)
            store = self.store(longitudes, u=lambda _r, _s, by=twice: 3 * by, v=lambda _r, _s, by=twice: 4 * by)
            speed = VectorComponents("u", "v", Variable.TransformType.VECTOR_MAGNITUDE)
            wind = replace(store.at("", 0, 0), vector=speed)
            self.assertAlmostEqual(values.point(wind, -17, 5), 10.0, msg=grid)
            self.assertAlmostEqual(values.point(wind, 38, 5), 5.0, msg=grid)

    def test_a_packed_cog_keeps_its_scale_and_its_gaps(self):
        stored = (longitudes_held(GRIDS["on the degree"]) * 10).astype("int16")
        stored[:, 34] = -9999  # 20 W
        body = raster_bytes(stored, (-5, -90, 355, 90), nodata=-9999, scale=0.1, offset=1.0)
        asset = LocalAndRemote().serve_remote(self, body)

        self.assertTrue(math.isnan(values.point(asset, -17, 5)))
        self.assertAlmostEqual(values.point(asset, -28, 5), -29.0, places=4)


class AFileThatHidesCellsTests(HeldEveryWay):
    """A cell under a file's mask or its alpha band has no value, as in our own copy of the file (#1077)."""

    def hiding(self, how, *, west=-5) -> bytes:
        """The global grid from ``west``, in a file hiding its column on 20 W by ``how``."""
        data = longitudes_held(np.arange(west + 5.0, west + 360.0, 10.0))
        height, width = data.shape
        shown = np.where(data == -20, 0, 255)
        place = {"crs": "EPSG:4326", "transform": from_bounds(west, -90, west + 360, 90, width, height)}
        with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True), rasterio.MemoryFile() as memory:
            # GDAL itself makes a mask of an alpha band of whole numbers only: 200 is 0 degrees.
            kept = {"count": 2, "dtype": "uint16"} if how == "alpha" else {"count": 1, "dtype": "float32"}
            if how == "alpha of floats":
                kept["count"] = 2
            with memory.open(driver="GTiff", width=width, height=height, **kept, **place) as dst:
                if how == "alpha":
                    dst.write((data + 200).astype("uint16"), 1)
                    dst.write(shown.astype("uint16"), 2)
                    dst.offsets = (-200.0, 0.0)
                    dst.colorinterp = (ColorInterp.gray, ColorInterp.alpha)
                elif how == "alpha of floats":
                    dst.write(data, 1)
                    dst.write(shown.astype("float32"), 2)
                    dst.colorinterp = (ColorInterp.gray, ColorInterp.alpha)
                else:
                    dst.write(data, 1)
                    dst.write_mask(shown.astype("uint8"))
            return memory.read()

    def test_it_has_no_value_there_however_it_is_read(self):
        for how in ("mask", "alpha", "alpha of floats"):
            for west in (-5, -185):  # laid out from 180 west as it is read, and stored so
                with self.subTest(how, west=west):
                    asset = LocalAndRemote().serve_remote(self, self.hiding(how, west=west))

                    self.assertTrue(math.isnan(values.point(asset, -20, 5)))
                    self.assertEqual(values.point(asset, -30, 5), -30)
                    self.assertEqual(int(np.isnan(values.field(asset).data).sum()), len(LATITUDES))
                    window = values.window(asset, (-34, 1, -6, 9)).data
                    np.testing.assert_array_equal(window, [[-30, np.nan, -10]])
                    self.assertEqual(values.area(asset, box(-34, 1, -6, 9), "sum"), -40)


class AGridReadAsItIsTests(HeldEveryWay):
    def test_one_from_180_west(self):
        for kind, asset in self.each(np.arange(-180.0, 180.0, 10.0)):
            field = values.field(asset)
            self.assertEqual(field.bounds, (-185, -90, 175, 90), kind)
            np.testing.assert_array_equal(field.data[0], np.arange(-180, 180, 10), kind)
            self.assertEqual(values.point(asset, -17, 5), -20, kind)
            self.assertTrue(math.isnan(values.point(asset, 178, 5)), kind)

    def test_a_regional_one_across_the_180_line(self):
        for kind, asset in self.each(np.arange(150.0, 211.0, 10.0)):
            field = values.field(asset)
            self.assertEqual(field.bounds, (145, -90, 215, 90), kind)
            np.testing.assert_array_equal(field.data[0], [150, 160, 170, -180, -170, -160, -150], kind)
            self.assertEqual(values.point(asset, 167, 5), 170, kind)

    def test_a_regional_one_wholly_west_of_greenwich_is_moved_there_whole(self):
        for kind, asset in self.each(np.arange(330.0, 351.0, 10.0)):
            self.assertEqual(values.field(asset).bounds, (-35, -90, -5, 90), kind)
            self.assertEqual(values.point(asset, -17, 5), -20, kind)


class APlaceAProjectionDoesNotReachTests(HeldEveryWay):
    """A geostationary satellite sees one side of the Earth."""

    SATELLITE = "+proj=geos +h=35785831 +lon_0=0 +sweep=y +ellps=WGS84"

    def setUp(self):
        super().setUp()
        disc = np.arange(100, dtype="float32").reshape(10, 10)
        body = raster_bytes(disc, (-5e6, -5e6, 5e6, 5e6), crs=self.SATELLITE)
        self.asset = LocalAndRemote().serve_remote(self, body)

    def test_a_point_there_has_no_value(self):
        self.assertTrue(math.isnan(values.point(self.asset, -150, 0)))
        self.assertEqual(values.point(self.asset, 1, -1), 55)

    def test_an_area_there_has_no_value(self):
        self.assertTrue(math.isnan(values.area(self.asset, box(-160, -10, -150, 10), "mean")))

    def test_an_area_reaching_past_the_disc_has_no_value(self):
        self.assertTrue(math.isnan(values.area(self.asset, box(-120, -10, 10, 10), "mean")))

    def test_a_window_there_is_empty(self):
        self.assertEqual(values.window(self.asset, (-160, -10, -150, 10)).data.size, 0)

    def test_a_series_of_places_there_is_answered(self):
        with values.session() as s:
            series = s.point_series([self.asset, self.asset], -150, 0)

        self.assertTrue(all(math.isnan(value) for value in series))
