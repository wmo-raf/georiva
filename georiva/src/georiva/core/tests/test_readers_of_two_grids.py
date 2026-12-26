"""An Item whose Assets are on two grids: whoever says where an Asset's cells are, says its own (#1074)."""

import json
from datetime import UTC, datetime

from django.contrib.auth import get_user_model
from django.db import connection, transaction
from django.test import TestCase, override_settings
from django.test.utils import CaptureQueriesContext
from django.urls import reverse

from georiva.analysis.zonal_stats.service import _grid_of
from georiva.core import grids
from georiva.core.models import Asset, Item, Variable
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.testing import make_org_tree
from georiva.pages.datasets.models import DatasetsIndexPage
from georiva.processing.products.create import KM_PER_DEGREE, cell_km
from georiva.stac.ids import stac_item_path

WIDE, SMALL = [20.0, -10.0, 40.0, 10.0], [30.0, 0.0, 34.0, 5.0]


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class TwoGridsTests(TestCase):
    def setUp(self):
        self.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"
        self.client.force_login(get_user_model().objects.create_superuser("grids", "g@x.com", "pw"))
        tree = make_org_tree(self.organisation)
        self.catalog, self.collection, self.wide = tree["catalog"], tree["collection"], tree["variable"]
        self.collection.items.all().delete()
        self.small = Variable.objects.create(
            collection=self.collection,
            slug="small",
            name="Small",
            unit=self.wide.unit,
            source_unit=self.wide.source_unit,
            value_min=0,
            value_max=1,
        )
        self.item = Item.objects.create(collection=self.collection, time=datetime(2026, 3, 1, tzinfo=UTC))

    def record(self, variable, bounds, width, height, crs="EPSG:4326", item=None):
        """The Asset of a COG on this grid, as ``record_cog`` records one."""
        with transaction.atomic():
            row = Item.objects.select_for_update().get(pk=(item or self.item).pk)
            asset, added = Asset.objects.update_or_create(
                item=row,
                variable=variable,
                format=Asset.Format.COG,
                defaults={"href": f"kenya/{variable.slug}.tif", **grids.recorded(bounds, crs, width, height)},
            )
            grids.settle(row, asset, added=added)
        self.item.refresh_from_db()
        return asset

    def two(self):
        return self.record(self.wide, WIDE, 20, 20), self.record(self.small, SMALL, 8, 10)

    def stac(self, variable):
        response = self.client.get(stac_item_path(self.item, variable))
        self.assertEqual(response.status_code, 200)
        return response.json()

    def test_stac_puts_the_projection_on_the_asset(self):
        self.two()

        document = self.stac(self.small)

        self.assertFalse([name for name in document["properties"] if name.startswith("proj:")])
        asset = document["assets"]["small_cog"]
        self.assertEqual(asset["proj:shape"], [10, 8])
        self.assertEqual(asset["proj:transform"], [0.5, 0, 30.0, 0, -0.5, 5.0])
        self.assertEqual(asset["proj:epsg"], 4326)
        self.assertIn("proj:wkt2", asset)
        # A STAC Item is of one Variable: the box is where that one is, and its texture is laid over it.
        self.assertEqual(document["bbox"], SMALL)
        self.assertEqual(document["geometry"]["coordinates"][0][0], [30.0, 0.0])
        self.assertEqual(self.stac(self.wide)["bbox"], WIDE)

    def test_stac_of_one_grid_says_it_on_the_item_alone(self):
        self.record(self.wide, SMALL, 8, 10)
        self.record(self.small, SMALL, 8, 10)

        document = self.stac(self.small)

        self.assertEqual(document["properties"]["proj:shape"], [10, 8])
        self.assertEqual(document["properties"]["proj:transform"], [0.5, 0, 30.0, 0, -0.5, 5.0])
        self.assertFalse([name for name in document["assets"]["small_cog"] if name.startswith("proj:")])

    def test_stac_reads_a_page_of_items_in_as_many_queries_as_one(self):
        self.two()
        url = reverse("stac:items", args=[self.catalog.slug, self.collection.slug, "small"])
        self.client.get(url)  # what is cached on a first request is
        with CaptureQueriesContext(connection) as one:
            self.assertEqual(len(self.client.get(url).json()["features"]), 1)
        for day in range(2, 8):
            item = Item.objects.create(collection=self.collection, time=datetime(2026, 3, day, tzinfo=UTC))
            self.record(self.wide, WIDE, 20, 20, item=item)
            self.record(self.small, SMALL, 8, 10, item=item)

        with self.assertNumQueries(len(one)):
            self.assertEqual(len(self.client.get(url).json()["features"]), 7)

    def public_page(self):
        index = DatasetsIndexPage.objects.descendant_of(self.organisation.site.root_page).get()
        response = self.client.get(f"{index.url}{self.catalog.slug}/{self.collection.slug}/items/{self.item.pk}/")
        self.assertEqual(response.status_code, 200)
        return " ".join(response.content.decode().split())

    def test_the_public_page_lays_each_texture_over_its_own_area_and_shows_each_grid(self):
        self.two()

        page = self.public_page()

        config = json.loads(page.split('id="grItemConfig" type="application/json">')[1].split("</script>")[0])
        self.assertEqual(config["textureBounds"], {self.wide.slug: WIDE, "small": SMALL})
        self.assertEqual(config["itemBounds"], WIDE)
        cell = '<td class="gr-mono">20 × 20 px, 1.0000 × 1.0000, EPSG:4326'
        self.assertIn(f"Grid of {self.wide.name}</th> {cell}", page)
        self.assertIn('Grid of Small</th> <td class="gr-mono">8 × 10 px, 0.5000 × 0.5000, EPSG:4326', page)
        self.assertNotIn("Dimensions</th>", page)

    def test_the_admin_preview_does_too(self):
        self.two()

        response = self.client.get(reverse("item_preview", args=[self.item.pk]))

        self.assertContains(response, 'data-asset-bounds="30.0,0.0,34.0,5.0"')
        self.assertContains(response, 'data-asset-bounds="20.0,-10.0,40.0,10.0"')
        self.assertContains(response, "Small: 8×10")

    def test_the_styling_page_does_too(self):
        self.two()

        response = self.client.get(reverse("variable_styling", args=[self.collection.pk, self.small.pk]))

        self.assertEqual(response.context["preview"]["config"]["bounds"], SMALL)

    def test_pages_name_each_crs_where_they_differ(self):
        self.record(self.wide, WIDE, 20, 20)
        self.record(self.small, [200_000, 9_800_000, 320_000, 9_900_000], 6, 5, "EPSG:32737")

        self.assertEqual(self.item.crs, "")
        self.assertIn('CRS</th> <td class="gr-mono">EPSG:4326, EPSG:32737</td>', self.public_page())
        document = self.stac(self.small)
        self.assertEqual(document["assets"]["small_cog"]["proj:epsg"], 32737)
        self.assertEqual(document["assets"]["small_cog"]["proj:transform"], [20_000, 0, 200_000, 0, -20_000, 9_900_000])
        self.assertTrue(36 < document["bbox"][0] < document["bbox"][2] < 38)

    def test_areas_too_small_are_counted_on_the_coarsest(self):
        self.two()

        grid = _grid_of(self.collection)

        self.assertEqual((grid.data.shape, grid.transform.a), ((20, 20), 1.0))

    def test_areas_are_counted_where_the_values_of_a_0_to_360_grid_are_read(self):
        """The recorded grid is the file's own; its values are read from 180 west (#1077)."""
        for case in ("the Item says it", "each Asset says it"):
            with self.subTest(case):
                self.record(self.wide, [-5.0, -90.0, 365.0, 90.0], 37, 18)  # its first column repeated at the end

                grid = _grid_of(self.collection)

                self.assertEqual((grid.transform.c, grid.transform.a, grid.data.shape), (-185.0, 10.0, (18, 36)))
                self.assertEqual(self.wide.assets.get().grid.bounds, (-5.0, -90.0, 365.0, 90.0))
            self.record(self.small, SMALL, 80, 100)

    def test_a_template_sizes_its_cells_by_the_variable_it_reads(self):
        self.two()

        self.assertAlmostEqual(cell_km(self.wide), KM_PER_DEGREE, delta=0.1)
        self.assertAlmostEqual(cell_km(self.small), KM_PER_DEGREE / 2, delta=0.1)
