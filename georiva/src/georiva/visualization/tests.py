"""The item preview page draws what Titiler can draw."""

from datetime import UTC, datetime, timedelta

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Asset, Item
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation

STORE = "https://data.upstream.example/gfs/v0.1.0.icechunk"


class ItemPreviewTests(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.tree = make_org_tree(make_organisation())
        self.client.force_login(get_user_model().objects.create_superuser("root", "r@x.org", "pw"))

    def _preview(self, href, fmt):
        item = Item.objects.create(
            collection=self.tree["collection"],
            time=datetime(2026, 11, 16, 12, tzinfo=UTC),
            reference_time=datetime(2026, 11, 16, tzinfo=UTC),
        )
        Asset.objects.create(item=item, variable=self.tree["variable"], href=href, format=fmt)
        return self.client.get(reverse("item_preview", args=[item.pk]))

    def test_a_store_asset_is_drawn(self):
        # Titiler draws a Store asset's map from the store (ADR 0044 §9) — the preview asks it to.
        response = self._preview(STORE, Asset.Format.ZARR)
        self.assertContains(response, 'data-visualizable="true"')
        self.assertContains(response, "encoded-preview.png")

    def test_the_header_says_the_exact_lead_time(self):
        run = datetime(2026, 11, 16, tzinfo=UTC)
        for lead, said in ((0, "+0h"), (30, "+30min"), (90, "+1h30min"), (360, "+6h")):
            with self.subTest(said):
                item = Item.objects.create(
                    collection=self.tree["collection"], time=run + timedelta(minutes=lead), reference_time=run
                )
                response = self.client.get(reverse("item_preview", args=[item.pk]))
                self.assertContains(response, f"Forecast {said}")

    def test_a_zarr_kept_here_is_not_drawn(self):
        # A Zarr that is no Upstream store has no tile route to ask.
        response = self._preview("kenya/gfs/t2m/2026/11/16/t2m.zarr", Asset.Format.ZARR)
        self.assertContains(response, 'data-visualizable="false"')

    def test_a_switched_off_variable_is_not_drawn(self):
        # The tile server draws nothing for it (#1080).
        self.tree["variable"].is_active = False
        self.tree["variable"].save()
        response = self._preview("kenya/gfs/t2m/2026/11/16/t2m_120000.tif", Asset.Format.COG)
        self.assertContains(response, 'data-visualizable="false"')
        self.assertNotContains(response, "encoded-preview.png?")

    def test_an_assets_statistics_are_shown_in_the_served_unit_it_names(self):
        """Statistics are stored in the source unit and shown served (ADR 0046 §15):
        a spread by the scale alone."""
        from georiva.core.models import Unit

        variable = self.tree["variable"]
        variable.unit = Unit.objects.get_or_create(symbol="degF", defaults={"name": "test °F"})[0]
        variable.correct_source_unit(Unit.objects.get_or_create(symbol="K", defaults={"name": "test K"})[0])
        variable.save()
        item = Item.objects.create(collection=self.tree["collection"], time=datetime(2026, 11, 16, 12, tzinfo=UTC))
        Asset.objects.create(
            item=item,
            variable=variable,
            href="kenya/t.tif",
            format=Asset.Format.COG,
            stats_min=273.15,
            stats_max=373.15,
            stats_mean=323.15,
            stats_std=10.0,
        )

        response = self.client.get(reverse("item_preview", args=[item.pk]))

        [asset] = response.context["assets"]
        self.assertEqual(asset.served_stats, {"min": 32.0, "max": 212.0, "mean": 122.0, "std": 18.0})
        self.assertContains(response, 'data-asset-units="degF"')
        self.assertContains(response, ">212.00<")

    def test_a_quantity_with_no_unit_prints_none(self):
        """An SPI's legend said "≤ -1.5 dimensionless"."""
        from georiva.core.models import Unit

        variable = self.tree["variable"]
        none = Unit.objects.get_or_create(symbol="dimensionless", defaults={"name": "Dimensionless"})[0]
        variable.unit = none
        variable.correct_source_unit(none)
        variable.save()
        response = self._preview("kenya/spi.tif", Asset.Format.COG)
        self.assertContains(response, 'data-asset-units=""')
        # The areas' legend is drawn by the module the dataset pages share (ADR 0067).
        self.assertContains(response, "js/shapes.js")
        from django.contrib.staticfiles import finders

        with open(finders.find("js/shapes.js")) as module:
            source = module.read()
        self.assertIn("function shownUnit(", source)
        self.assertNotIn("${p.units || ''}", source)

    def test_its_time_is_in_the_one_date_format(self):
        response = self._preview(STORE, Asset.Format.ZARR)
        self.assertContains(response, "2026-11-16 12:00 UTC")
        self.assertNotContains(response, "Nov 16, 2026")

    def test_a_store_assets_grid_is_not_said_to_be_none(self):
        # A Store asset's grid is the store's; the row has no width or height of its own (#685).
        response = self._preview(STORE, Asset.Format.ZARR)
        self.assertNotContains(response, "None×None")

    def test_bounds_past_the_poles_are_drawn_within_them(self):
        """An Item recorded half a cell past the poles (a global grid's cell edges) still places the map:
        MapLibre refuses a latitude beyond 90."""
        item = Item.objects.create(
            collection=self.tree["collection"],
            time=datetime(2026, 11, 16, 12, tzinfo=UTC),
            bounds=[-180.125, -90.125, 179.875, 90.125],
        )
        Asset.objects.create(item=item, variable=self.tree["variable"], href="kenya/t.tif", format=Asset.Format.COG)

        response = self.client.get(reverse("item_preview", args=[item.pk]))

        self.assertEqual(response.context["map_bounds"], [-180.0, -90.0, 179.875, 90.0])
        self.assertContains(response, 'data-asset-bounds="-180.0,-90.0,179.875,90.0"')
        self.assertContains(response, 'data-bounds="[-180.0, -90.0, 179.875, 90.0]"')
        self.assertNotContains(response, "90.125")


class GeoJSONPreviewTests(TestCase):
    """Areas a product drew are drawn with MapLibre from the document itself (ADR 0066 §18)."""

    DOCUMENT = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "geometry": {"type": "MultiPolygon", "coordinates": [[[[30, 0], [31, 0], [31, 1], [30, 0]]]]},
                "properties": {"level": 50, "direction": "above", "units": "mm", "polygons": 1, "empty": False},
            }
        ],
    }

    def setUp(self):
        import json
        from unittest import mock

        from georiva.core.storage import storage
        from georiva.core.storage.manager import Bucket

        dial_org(self.client)
        self.tree = make_org_tree(make_organisation())
        self.client.force_login(get_user_model().objects.create_superuser("root", "r@x.org", "pw"))
        bucket = mock.Mock(spec=Bucket)
        bucket.open.return_value.__enter__ = lambda s: s
        bucket.open.return_value.__exit__ = lambda s, *a: None
        bucket.open.return_value.read.return_value = json.dumps(self.DOCUMENT).encode()
        patch = mock.patch.object(type(storage), "assets", new_callable=mock.PropertyMock, return_value=bucket)
        patch.start()
        self.addCleanup(patch.stop)
        self.bucket = bucket
        self.item = Item.objects.create(
            collection=self.tree["collection"],
            time=datetime(2026, 3, 2, tzinfo=UTC),
            reference_time=datetime(2026, 3, 1, tzinfo=UTC),
        )
        self.asset = Asset.objects.create(
            item=self.item,
            variable=self.tree["variable"],
            href="kenya/ecmwf/areas/tp/2026/03/02/tp_000000.geojson",
            format=Asset.Format.GEOJSON,
            media_type="application/geo+json",
        )

    def test_a_geojson_asset_is_drawn_from_its_document(self):
        response = self.client.get(reverse("item_preview", args=[self.item.pk]))
        url = reverse("item_preview_geojson", args=[self.item.pk, self.asset.pk])
        self.assertContains(response, 'data-visualizable="true"')
        self.assertContains(response, f'data-asset-geojson-url="{url}"')

    def test_the_document_is_served_to_the_page(self):
        response = self.client.get(reverse("item_preview_geojson", args=[self.item.pk, self.asset.pk]))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response["Content-Type"], "application/geo+json")
        self.assertEqual(response.json(), self.DOCUMENT)
        self.bucket.open.assert_called_with(self.asset.href)

    def test_only_a_geojson_asset_of_that_item(self):
        cog = Asset.objects.create(item=self.item, variable=self.tree["variable"], href="k/t.tif", format="cog")
        response = self.client.get(reverse("item_preview_geojson", args=[self.item.pk, cog.pk]))
        self.assertEqual(response.status_code, 404)
