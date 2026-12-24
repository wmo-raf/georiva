"""A file whose variables are on several grids: each is stored, and described, on its own (#1074). Only one
computed from fields on two grids is refused.

Each field's cells hold their own place, ``1000 × latitude + longitude``, and what was stored is read from the COG.
"""

from datetime import timedelta

import numpy as np
import rasterio
import xarray as xr
from adminboundarymanager.models import AdminBoundary
from django.contrib.gis.geos import MultiPolygon, Polygon

from georiva.core.models import Asset, Catalog, Item, Unit, Variable
from georiva.core.storage import storage
from georiva.formats.tests.published import place

from .test_partial_ingestion import RUN
from .test_time_steps import FileFixture, t2

LATS, LONS = np.arange(5.0, -5.0, -1), np.arange(30.0, 40.0)


class GridsFixture(FileFixture):
    """Files whose variables are each on a grid of their own, and what was stored of them."""

    FORMAT = "netcdf"
    NAME = "GR--20260101T0000--grids.nc"

    def send_grids(self, key=None, **grids):
        """Ingest a file of one step, each variable on its own ``(lats, lons)``."""

        def write(path):
            variables, coords = {}, {"time": [np.datetime64((RUN + timedelta(hours=1)).replace(tzinfo=None), "ns")]}
            for name, (lats, lons) in grids.items():
                y, x = f"lat_{name}", f"lon_{name}"
                coords[y] = (y, lats, {"units": "degrees_north"})
                coords[x] = (x, lons, {"units": "degrees_east"})
                variables[name] = (("time", y, x), place(lats, lons)[None])
            xr.Dataset(variables, coords=coords).to_netcdf(path, engine="netcdf4")

        return self.send(write, key)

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


class NetCDFOfSeveralGridsTests(GridsFixture):
    def test_one_grid_under_two_names(self):
        self.make_collection("surface", {"a": "a", "b": "b"})

        self.assertTrue(self.send_grids(a=(LATS, LONS), b=(LATS, LONS)))

        self.assert_only_stored("a", "b")

    def test_a_grid_of_another_place(self):
        self.make_collection("surface", {"a": "a", "b": "b"})

        self.assertTrue(self.send_grids(a=(LATS, LONS), b=(LATS + 20, LONS)))

        self.assert_only_stored("a", "b")
        self.assertEqual(Item.objects.get().bounds, [29.5, -4.5, 39.5, 25.5])

    def test_in_a_clipped_catalog_each_is_cut_on_its_own_grid(self):
        self.make_collection("surface", {"a": "a", "b": "b"})
        boundary = AdminBoundary.objects.create(
            name_0="Testland", gid_0="TST", level=0, geom=MultiPolygon(Polygon.from_bbox((32.6, -1.9, 35.4, 2.4)))
        )
        Catalog.objects.filter(pk=self.catalog.pk).update(boundary=boundary, clip_mode="bbox")

        self.assertTrue(self.send_grids(a=(LATS, LONS), b=(np.arange(5.0, -5.0, -0.5), np.arange(30.0, 40.0, 0.5))))

        self.assert_only_stored("a", "b")
        sizes = {asset.variable.slug: asset.grid.resolution for asset in Asset.objects.select_related("item")}
        self.assertEqual(sizes, {"a": (1.0, 1.0), "b": (0.5, 0.5)})
        for asset in Asset.objects.all():
            west, south, east, north = asset.extent
            self.assertTrue(31.6 <= west <= 32.6 and -2.9 <= south <= -1.9, asset.extent)
            self.assertTrue(35.4 <= east <= 36.4 and 2.4 <= north <= 3.4, asset.extent)

    def test_a_grid_of_other_cells(self):
        self.make_collection("surface", {"a": "a", "b": "b"})

        self.assertTrue(self.send_grids(a=(LATS, LONS), b=(np.arange(5.0, -5.0, -0.5), np.arange(30.0, 40.0, 0.5))))

        self.assert_only_stored("a", "b")
        self.assertIsNone(Item.objects.get().width)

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

    def test_a_vector_on_another_grid_than_the_rest(self):
        collection = self.make_collection("surface", {"a": "a"})
        unit = Unit.objects.get(symbol="K")
        for slug, transform in (("speed", "vector_magnitude"), ("from", "vector_direction")):
            Variable.objects.create(
                collection=collection,
                slug=slug,
                name=slug,
                source_unit=unit,
                unit=unit,
                transform_type=transform,
                sources=[("u_component", {"source_name": "u"}), ("v_component", {"source_name": "v"})],
            )

        self.assertTrue(self.send_grids(a=(LATS, LONS), u=(LATS + 20, LONS), v=(LATS + 20, LONS)))

        with storage.assets.open_raster(Asset.objects.get(variable__slug="speed").href) as cog:
            self.assertEqual(list(cog.bounds), [29.5, 15.5, 39.5, 25.5])
            np.testing.assert_allclose(cog.read(1), np.hypot(*[place(LATS + 20, LONS)] * 2), rtol=1e-5)
        self.assertEqual(Asset.objects.get(variable__slug="from").extent, [29.5, 15.5, 39.5, 25.5])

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

        self.assertTrue(self.send_fields(t2(6), {**t2(6, 9), "shortName": "2d", **elsewhere}))

        wests = {}
        for asset in Asset.objects.select_related("variable"):
            with storage.assets.open_raster(asset.href) as cog:
                wests[asset.variable.slug] = cog.bounds.left
                self.assertEqual(asset.raster_bounds, list(cog.bounds))
        self.assertEqual(wests["d"], 20.0 - 0.5 * (22.0 - 20.0) / 2)
        self.assertNotEqual(wests["t"], wests["d"])
