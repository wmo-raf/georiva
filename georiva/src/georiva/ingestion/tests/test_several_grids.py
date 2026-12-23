"""An Item has one grid: a variable the file holds on another is a loss that says so, and never stored in the
wrong place (#1074).

Each field's cells hold their own place, ``1000 × latitude + longitude``, and what was stored is read from the COG.
"""

from datetime import timedelta

import numpy as np
import rasterio
import xarray as xr

from georiva.core.models import Asset, Unit, Variable
from georiva.core.storage import storage
from georiva.formats.tests.published import place

from .test_partial_ingestion import RUN
from .test_time_steps import FileFixture, t2

LATS, LONS = np.arange(5.0, -5.0, -1), np.arange(30.0, 40.0)


class NetCDFOfSeveralGridsTests(FileFixture):
    FORMAT = "netcdf"
    NAME = "GR--20260101T0000--grids.nc"

    def send_grids(self, **grids):
        """Ingest a file of one step, each variable on its own ``(lats, lons)``."""

        def write(path):
            variables, coords = {}, {"time": [np.datetime64((RUN + timedelta(hours=1)).replace(tzinfo=None), "ns")]}
            for name, (lats, lons) in grids.items():
                y, x = f"lat_{name}", f"lon_{name}"
                coords[y] = (y, lats, {"units": "degrees_north"})
                coords[x] = (x, lons, {"units": "degrees_east"})
                variables[name] = (("time", y, x), place(lats, lons)[None])
            xr.Dataset(variables, coords=coords).to_netcdf(path, engine="netcdf4")

        return self.send(write)

    def assert_only_stored(self, *slugs):
        """COGs of these variables alone, every cell of each in its own place."""
        self.assertEqual({a.variable.slug for a in Asset.objects.select_related("variable")}, set(slugs))
        for asset in Asset.objects.all():
            with storage.assets.open_raster(asset.href) as cog:
                cells, placed = cog.read(1), cog.transform
            rows, columns = np.indices(cells.shape)
            xs, ys = rasterio.transform.xy(placed, rows.ravel(), columns.ravel())
            np.testing.assert_allclose(cells.ravel(), 1000 * np.array(ys) + np.array(xs), atol=0.02)

    def assert_lost(self, *said):
        self.assertEqual(self.row().status, "failed")
        for words in said:
            self.assertIn(words, self.row().error)

    def test_one_grid_under_two_names(self):
        self.make_collection("surface", {"a": "a", "b": "b"})

        self.assertTrue(self.send_grids(a=(LATS, LONS), b=(LATS, LONS)))

        self.assert_only_stored("a", "b")

    def test_a_grid_of_another_place(self):
        self.make_collection("surface", {"a": "a", "b": "b"})

        self.assertFalse(self.send_grids(a=(LATS, LONS), b=(LATS + 20, LONS)))

        self.assert_only_stored("a")
        self.assert_lost("b: its grid", "'a'")

    def test_the_item_takes_the_same_variables_grid_whatever_order_the_rows_are_in(self):
        self.make_collection("surface", {"b": "b", "a": "a"})  # b's row comes first

        self.assertFalse(self.send_grids(a=(LATS, LONS), b=(LATS + 20, LONS)))

        self.assert_only_stored("a")

    def test_a_grid_of_other_cells(self):
        self.make_collection("surface", {"a": "a", "b": "b"})

        self.assertFalse(self.send_grids(a=(LATS, LONS), b=(np.arange(5.0, -5.0, -0.5), np.arange(30.0, 40.0, 0.5))))

        self.assert_only_stored("a")
        self.assert_lost("b: its grid")

    def test_a_vector_whose_components_are_on_two_grids(self):
        # As WRF has them: u and v half a cell apart, and as many cells of each.
        collection = self.make_collection("surface", {"a": "a"})
        unit = Unit.objects.get(symbol="K")
        Variable.objects.create(
            collection=collection,
            slug="speed",
            name="speed",
            source_unit=unit,
            unit=unit,
            transform_type=Variable.TransformType.VECTOR_MAGNITUDE,
            sources=[("u_component", {"source_name": "u"}), ("v_component", {"source_name": "v"})],
        )

        self.assertFalse(self.send_grids(a=(LATS, LONS), u=(LATS, LONS), v=(LATS + 0.5, LONS)))

        self.assert_only_stored("a")
        self.assert_lost("speed: ", "'u'", "'v'")

    def test_each_collection_has_a_grid_of_its_own(self):
        self.make_collection("surface", {"a": "a"})
        self.make_collection("coarse", {"b": "b"})
        self.key = f"test-org/wrf/{self.NAME}"

        self.assertTrue(self.send_grids(a=(LATS, LONS), b=(LATS + 20, LONS)))

        self.assert_only_stored("a", "b")


class AGribFileOfSeveralGridsTests(FileFixture):
    def test_a_message_on_another_grid(self):
        self.make_collection("surface", {"t": "2t", "d": "2d"})
        Variable.objects.filter(slug="t").update(sort_order=0)
        elsewhere = {"longitudeOfFirstGridPointInDegrees": 20.0, "longitudeOfLastGridPointInDegrees": 22.0}

        self.assertFalse(self.send_fields(t2(6), {**t2(6, 9), "shortName": "2d", **elsewhere}))

        self.assertEqual([a.variable.slug for a in Asset.objects.all()], ["t"])
        self.assertIn("d: its grid", self.row().error)
