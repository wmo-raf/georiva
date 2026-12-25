"""A collection says the CRS its rasters are in, as its Items record it (#1074): in STAC's summaries, on the
Collection page and on the public dataset page. ``Collection.crs`` is that of its extent, and EDR's."""

from datetime import UTC, datetime, timedelta

from django.contrib.auth import get_user_model
from django.db import connection
from django.test import TestCase, override_settings
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from rasterio.crs import CRS

from georiva.core.models import Collection, Item, Variable
from georiva.edr.ids import edr_collection_path
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.testing import make_org_tree
from georiva.pages.datasets.models import DatasetsIndexPage

# An Africa-centred Lambert grid of a regional model: it has no EPSG code.
LAMBERT = CRS.from_wkt(
    'PROJCS["WRF Lambert",GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],'
    'PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433]],PROJECTION["Lambert_Conformal_Conic_2SP"],'
    'PARAMETER["latitude_of_origin",5],PARAMETER["central_meridian",20],PARAMETER["standard_parallel_1",-10],'
    'PARAMETER["standard_parallel_2",20],PARAMETER["false_easting",0],PARAMETER["false_northing",0],UNIT["metre",1]]'
).to_wkt()
NAMELESS = CRS.from_proj4("+proj=lcc +lat_1=-10 +lat_2=20 +lat_0=5 +lon_0=20 +datum=WGS84 +units=m").to_wkt()


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class CollectionCrsTests(TestCase):
    def setUp(self):
        organisation = provision_organisation(name="Kenya Met", slug="kenya")
        self.index = DatasetsIndexPage.objects.descendant_of(organisation.site.root_page).get()
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"
        self.client.force_login(get_user_model().objects.create_superuser("crs", "crs@x.com", "pw"))
        tree = make_org_tree(organisation)
        self.catalog, self.collection, self.variable = tree["catalog"], tree["collection"], tree["variable"]
        self.item = tree["item"]

    def items_in(self, *several):
        """One Item in each CRS, and no other."""
        self.collection.items.all().delete()
        for day, crs in enumerate(several):
            Item.objects.create(
                collection=self.collection, time=datetime(2026, 3, 1, tzinfo=UTC) + timedelta(days=day), crs=crs
            )

    def summaries(self):
        response = self.client.get(
            reverse("stac:collection-detail", args=[self.catalog.slug, self.collection.slug, self.variable.slug])
        )
        self.assertEqual(response.status_code, 200)
        return response.json()["summaries"]

    def admin_page(self):
        response = self.client.get(reverse("collection_items_list", args=[self.collection.pk]))
        self.assertEqual(response.status_code, 200)
        return " ".join(response.content.decode().split())

    def public_page(self):
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/")
        self.assertEqual(response.status_code, 200)
        return " ".join(response.content.decode().split())

    def assert_pages_show(self, shown):
        self.assertIn(f'CRS</th> <td class="w-font-mono"> {shown} </td>', self.admin_page())
        self.assertIn(f'CRS</th> <td class="gr-mono">{shown}</td>', self.public_page())

    def test_items_in_degrees(self):
        self.assertEqual(self.summaries()["proj:epsg"], [4326])
        self.assertNotIn("proj:wkt2", self.summaries())
        self.assert_pages_show("EPSG:4326")

    def test_projected_items(self):
        self.items_in("EPSG:32737", "EPSG:32737")

        self.assertEqual(self.summaries()["proj:epsg"], [32737])
        self.assert_pages_show("EPSG:32737")

    def test_items_in_several(self):
        self.items_in("EPSG:32737", "EPSG:4326", "EPSG:32736")

        self.assertEqual(self.summaries()["proj:epsg"], [4326, 32736, 32737])
        self.assert_pages_show("Differs between items: EPSG:4326, EPSG:32736, EPSG:32737")

    def test_a_crs_without_a_code_is_null_beside_its_definition_and_named_on_pages(self):
        self.items_in(LAMBERT)

        self.assertEqual(self.summaries()["proj:epsg"], [None])
        self.assertEqual(self.summaries()["proj:wkt2"], [LAMBERT])
        self.assert_pages_show("WRF Lambert")
        self.assertNotIn("PROJCS", self.public_page() + self.admin_page())

    def test_null_is_said_once_beside_the_codes(self):
        self.items_in(NAMELESS, "EPSG:32737", LAMBERT)

        self.assertEqual(self.summaries()["proj:epsg"], [32737, None])
        self.assertEqual(self.summaries()["proj:wkt2"], sorted([LAMBERT, NAMELESS]))

    def test_a_definition_that_names_nothing_is_called_by_its_projection(self):
        self.items_in(NAMELESS)

        self.assert_pages_show("Lambert Conformal Conic 2SP (no name given)")

    def test_a_collection_with_no_items_has_none(self):
        self.collection.items.all().delete()

        self.assertNotIn("proj:epsg", self.summaries())
        self.assertIn("No items yet", self.admin_page().split("CRS</th>")[1].split("</td>")[0])
        self.assertNotIn("CRS</th>", self.public_page())

    def test_a_crs_nobody_stated_is_not_claimed(self):
        """A Remote Item whose Upstream states none."""
        self.items_in("")

        self.assertNotIn("proj:epsg", self.summaries())
        self.assertIn("Not stated", self.admin_page().split("CRS</th>")[1].split("</td>")[0])
        self.assertNotIn("CRS</th>", self.public_page())

        item = self.collection.items.get()
        page = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{item.pk}/")
        self.assertContains(page, '<td class="gr-mono">Not stated</td>', html=True)

    def test_beside_items_that_state_one_it_is_told_apart(self):
        self.items_in("EPSG:32737", "")

        self.assertEqual(self.summaries()["proj:epsg"], [32737])
        self.assert_pages_show("Differs between items: EPSG:32737, Not stated")

    def test_a_catalogs_list_asks_once_for_every_collection(self):
        self.items_in("EPSG:32737")
        other = Collection.objects.create(catalog=self.catalog, name="Other", slug="other")
        for slug in ("a", "b"):
            Variable.objects.create(
                collection=other, name=slug, slug=slug, unit=self.variable.unit, source_unit=self.variable.unit
            )
        Item.objects.create(collection=other, time=datetime(2026, 3, 1, tzinfo=UTC))

        with CaptureQueriesContext(connection) as queries:
            response = self.client.get(reverse("stac:collection-list", args=[self.catalog.slug]))

        self.assertEqual(
            {c["id"]: c["summaries"]["proj:epsg"] for c in response.json()["collections"]},
            {
                "forecast/forecast/forecast": [32737],
                "forecast/other/a": [4326],
                "forecast/other/b": [4326],
            },
        )
        asked = [q for q in queries if 'DISTINCT "georivacore_item"' in q["sql"] and '"crs"' in q["sql"]]
        self.assertEqual(len(asked), 1)

    def test_edr_still_gives_the_crs_of_the_extent(self):
        self.items_in("EPSG:32737")

        document = self.client.get(edr_collection_path(self.collection)).json()

        self.assertEqual(document["extent"]["spatial"]["crs"], "EPSG:4326")
