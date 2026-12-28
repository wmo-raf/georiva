"""Shapes on the dataset pages (ADR 0067).

A product's areas are a GeoJSON asset no tile server draws. The dataset pages,
the generic browser for outputs, show them: the collection page lists their
items with what each holds, and the item page draws them, fetched from their
display address, and offers the file to download.
"""

import json
import uuid
from datetime import UTC, datetime

from django.test import TestCase, override_settings

from georiva.core.models import Asset, Catalog, Collection, DownloadAccess, Item, Unit, Variable
from georiva.downloads.access import display_path, download_gate_path
from georiva.organisations.provisioning import provision_organisation
from georiva.processing.models import DerivedProduct, ProductOutputPublished

RUN = datetime(2026, 12, 20, tzinfo=UTC)
VALID = datetime(2026, 12, 21, tzinfo=UTC)
SUMMARY = {
    "direction": "above",
    "units": "mm",
    "levels": [
        {"level": 10, "polygons": 67, "area_km2": 49856977.0, "max": 226.25, "empty": False},
        {"level": 50, "polygons": 0, "area_km2": 0, "empty": True},
    ],
}


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class ShapesPagesTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        from georiva.pages.datasets.models import DatasetsIndexPage

        cls.index = DatasetsIndexPage.objects.descendant_of(cls.organisation.site.root_page).get()
        cls.catalog = Catalog.objects.create(
            organisation=cls.organisation, name="AIFS", slug="aifs", file_format=Catalog.FileFormat.GEOTIFF
        )
        cls.collection = Collection.objects.create(
            catalog=cls.catalog,
            name="Rain areas",
            slug="rain-areas",
            visibility=Collection.Visibility.PUBLIC,
            is_forecast=True,
        )
        unit, _ = Unit.objects.get_or_create(name="Millimetre", symbol="mm")
        cls.variable = Variable.objects.create(
            collection=cls.collection, name="Daily rain areas", slug="tp", source_unit=unit, unit=unit
        )
        cls.item = Item.objects.create(collection=cls.collection, time=VALID, reference_time=RUN)
        cls.shapes = Asset.objects.create(
            item=cls.item,
            variable=cls.variable,
            href="kenya/aifs/rain-areas/tp/2026/12/21/tp.geojson",
            format=Asset.Format.GEOJSON,
            media_type="application/geo+json",
        )
        ProductOutputPublished.objects.create(
            organisation=cls.organisation,
            correlation_id=uuid.uuid4(),
            actor="test",
            product_slug="rain-areas",
            product_name="Rain areas",
            unit_hash="u",
            collection=cls.collection,
            collection_slug=cls.collection.slug,
            catalog_slug=cls.catalog.slug,
            produced_item_id=cls.item.pk,
            item_time=VALID,
            output_summary=SUMMARY,
        )

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def _get(self, path, **params):
        response = self.client.get(f"{self.index.url}{path}", params)
        self.assertEqual(response.status_code, 200, path)
        return response.content.decode()

    def _collection_page(self, **params):
        return self._get(f"{self.catalog.slug}/{self.collection.slug}/", **params)

    def _item_page(self):
        return self._get(f"{self.catalog.slug}/{self.collection.slug}/items/{self.item.pk}/")

    def _item_config(self, body):
        start = body.index('<script id="grItemConfig" type="application/json">') + len(
            '<script id="grItemConfig" type="application/json">'
        )
        return json.loads(body[start : body.index("</script>", start)])

    # -- The collection page ---------------------------------------------------

    def test_the_collection_page_lists_an_item_of_shapes(self):
        body = self._collection_page()
        self.assertIn(f"/items/{self.item.pk}/", body)
        self.assertNotIn("No items found", body)

    def test_its_card_says_what_it_holds_and_asks_titiler_for_no_thumbnail(self):
        body = self._collection_page()
        card = body[body.index('class="gr-item-card"') :]
        card = card[: card.index("</a>")]
        self.assertIn("Above 10 mm", card)
        self.assertIn("67 areas", card)
        self.assertIn("no area", card)
        # A card is short: how many, not how large.
        self.assertNotIn("km²", card)
        self.assertNotIn("/titiler/", card)

    def test_the_time_navigation_offers_its_years(self):
        response = self.client.get(
            f"/api/datasets/collections/{self.catalog.slug}/{self.collection.slug}/dates/",
            {"level": "years", "variable": self.variable.slug},
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["values"], [2026])

    def test_the_connect_panel_offers_stac_and_no_tiles(self):
        body = self._collection_page()
        panel = body[body.index('<div class="gr-connect">') :]
        panel = panel[: panel.index('<div class="gr-sidepanel-backdrop"')]
        self.assertIn("/api/stac/collections/aifs/rain-areas/tp/", panel)
        self.assertNotIn("XYZ tiles", panel)
        self.assertNotIn("WMTS", panel)

    # -- The item page -----------------------------------------------------------

    def test_the_item_page_draws_the_shapes_from_their_display_address(self):
        config = self._item_config(self._item_page())
        self.assertEqual(config["shapesUrls"], {"tp": display_path(self.shapes)})
        self.assertEqual(config["textureUrls"], {})

    def test_the_levels_are_drawn_and_named_as_their_product_says(self):
        product = DerivedProduct.objects.create(
            organisation=self.organisation,
            name="Rain areas",
            slug="rain-areas",
            graph={},
            output_variable="areas",
            level_styles={"10": {"color": "#00ff00", "name": "</script><script>alert(1)"}},
        )
        Collection.objects.filter(pk=self.collection.pk).update(derived_by=product.engine_type)
        html = self._item_page()
        written = html.split('<script id="shapesLevels" type="application/json">')[1].split("</script>")[0]
        self.assertEqual(
            json.loads(written), [{"level": 10.0, "color": "#00ff00", "name": "</script><script>alert(1)"}]
        )

    def test_no_area_map_is_offered_for_shapes(self):
        config = self._item_config(self._item_page())
        self.assertEqual(config["boundaryAssetsByVariable"], {})

    def test_the_file_is_offered_to_download(self):
        body = self._item_page()
        downloads = body[body.index('class="gr-section gr-downloads"') :]
        self.assertIn("GeoJSON", downloads)
        self.assertIn("geopandas", downloads)

    def test_a_restricted_file_is_downloaded_through_the_gate(self):
        Catalog.objects.filter(pk=self.catalog.pk).update(download_access=DownloadAccess.RESTRICTED)
        body = self._item_page()
        downloads = body[body.index('class="gr-section gr-downloads"') :]
        self.assertIn(download_gate_path(self.shapes), downloads)
