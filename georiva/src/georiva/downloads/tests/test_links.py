"""Where every link to a restricted file points: the Download gate (ADR 0057 §5).

The STAC asset ``href``, the dataset page's download table and Python snippet, and
the admin item preview all take an asset's URL from one place, so a restricted
asset is linked through the gate everywhere and an Open one keeps its direct URL.
"""

from django.contrib.auth import get_user_model
from django.urls import reverse

from georiva.core.models import Asset, Collection
from georiva.downloads.access import download_gate_path

from .test_gate import OPEN, RESTRICTED, GateTestCase, build_asset, build_collection

AUTH_EXTENSION = "https://stac-extensions.github.io/authentication/v1.1.0/schema.json"


class StacLinksTests(GateTestCase):
    def stac_item(self, asset):
        variable = asset.variable
        collection = variable.collection
        response = self.client.get(
            reverse(
                "stac:item-detail",
                args=[collection.catalog.slug, collection.slug, variable.slug, "20260301T120000Z"],
            )
        )
        self.assertEqual(response.status_code, 200)
        return response.json()

    def test_a_restricted_assets_href_is_the_gate(self):
        body = self.stac_item(self.restricted_asset)
        stac_asset = body["assets"]["rainfall_cog"]
        self.assertEqual(stac_asset["href"], f"http://kenya.georiva.test{download_gate_path(self.restricted_asset)}")

    def test_a_restricted_asset_names_the_schemes_that_open_it(self):
        body = self.stac_item(self.restricted_asset)

        self.assertIn(AUTH_EXTENSION, body["stac_extensions"])
        schemes = body["properties"]["auth:schemes"]
        refs = body["assets"]["rainfall_cog"]["auth:refs"]
        self.assertTrue(refs)
        self.assertEqual(set(refs), set(schemes))
        self.assertIn("bearer", {scheme.get("scheme") for scheme in schemes.values()})
        self.assertIn("cookie", {scheme.get("in") for scheme in schemes.values()})

    def test_the_x_api_key_header_is_the_first_scheme_and_bearer_says_where_it_fails(self):
        body = self.stac_item(self.restricted_asset)
        schemes = body["properties"]["auth:schemes"]
        first = schemes[body["assets"]["rainfall_cog"]["auth:refs"][0]]

        self.assertEqual((first["type"], first["in"], first["name"]), ("apiKey", "header", "X-API-Key"))
        (bearer,) = (scheme for scheme in schemes.values() if scheme.get("scheme") == "bearer")
        self.assertIn("GDAL", bearer["description"])

    def test_our_stac_browser_config_recognises_a_restricted_asset(self):
        # deploy/stac-browser/config.custom.mjs holds copies of both values. Change
        # them there too, or STAC Browser's download button goes dead again (#999).
        stac_asset = self.stac_item(self.restricted_asset)["assets"]["rainfall_cog"]

        self.assertIn("georiva_session", stac_asset["auth:refs"])
        self.assertTrue(stac_asset["href"].startswith("http://kenya.georiva.test/api/downloads/"))

    def test_an_open_assets_href_is_unchanged(self):
        body = self.stac_item(self.open_asset)
        stac_asset = body["assets"]["temperature_cog"]

        self.assertEqual(stac_asset["href"], f"http://kenya.georiva.test/storage/georiva-assets/{self.open_asset.href}")
        self.assertNotIn("auth:refs", stac_asset)
        self.assertNotIn("auth:schemes", body["properties"])
        self.assertNotIn(AUTH_EXTENSION, body["stac_extensions"])

    def test_an_open_variable_in_a_restricted_collection_is_linked_through_the_gate(self):
        # Its key is under the collection's denied prefix, so a direct URL would be dead.
        teaser = build_asset(self.restricted, "teaser", access=OPEN)

        body = self.stac_item(teaser)

        self.assertEqual(body["assets"]["teaser_cog"]["href"], f"http://kenya.georiva.test{download_gate_path(teaser)}")

    def test_a_remote_asset_under_a_restricted_collection_keeps_its_upstream_href(self):
        remote = build_asset(self.restricted, "upstream")
        Asset.objects.filter(pk=remote.pk).update(href="https://upstream.example/data/t.tif")

        body = self.stac_item(Asset.objects.get(pk=remote.pk))
        self.assertEqual(body["assets"]["upstream_cog"]["href"], "https://upstream.example/data/t.tif")

    def test_an_open_asset_of_a_private_collection_is_linked_through_the_gate(self):
        # Its collection's prefix is denied, so a direct URL would be dead (#1038).
        private = build_collection(self.catalog, "members-only", visibility=Collection.Visibility.PRIVATE)
        asset = build_asset(private, "draft")
        self.client.force_login(self.member)

        body = self.stac_item(asset)

        self.assertEqual(body["assets"]["draft_cog"]["href"], f"http://kenya.georiva.test{download_gate_path(asset)}")
        self.assertTrue(body["assets"]["draft_cog"]["auth:refs"])

    def test_the_stac_collection_of_a_private_collection_declares_the_schemes(self):
        private = build_collection(self.catalog, "members-only", visibility=Collection.Visibility.PRIVATE)
        variable = build_asset(private, "draft").variable
        self.client.force_login(self.member)

        response = self.client.get(reverse("stac:collection-detail", args=["forecast", private.slug, variable.slug]))

        body = response.json()
        self.assertIn(AUTH_EXTENSION, body["stac_extensions"])
        self.assertIn("auth:schemes", body)

    def test_the_stac_collection_of_a_restricted_variable_declares_the_schemes(self):
        variable = self.restricted_asset.variable
        response = self.client.get(
            reverse("stac:collection-detail", args=["forecast", variable.collection.slug, variable.slug])
        )
        body = response.json()
        self.assertIn(AUTH_EXTENSION, body["stac_extensions"])
        self.assertIn("auth:schemes", body)


class DatasetPageLinksTests(GateTestCase):
    def downloads_section(self, asset):
        from georiva.pages.datasets.models import DatasetsIndexPage

        index = DatasetsIndexPage.objects.descendant_of(self.kenya.site.root_page).get()
        collection = asset.variable.collection
        response = self.client.get(f"{index.url}{collection.catalog.slug}/{collection.slug}/items/{asset.item.pk}/")
        self.assertEqual(response.status_code, 200)
        body = response.content.decode()
        at = body.index('class="gr-section gr-downloads"')
        return body[at : body.index("</section>", at)]

    def test_a_restricted_row_links_to_the_gate_with_a_lock(self):
        section = self.downloads_section(self.restricted_asset)
        gate = f"http://kenya.georiva.test{download_gate_path(self.restricted_asset)}"

        self.assertIn(f'href="{gate}"', section)
        self.assertIn(f'data-copy="{gate}"', section)
        self.assertIn("bi-lock", section)

    def test_a_restricted_rows_snippet_reads_through_the_gate_with_a_key(self):
        section = self.downloads_section(self.restricted_asset)
        gate = f"http://kenya.georiva.test{download_gate_path(self.restricted_asset)}"

        self.assertIn(f"url = &quot;{gate}&quot;", section)
        self.assertIn("Authorization", section)

    def test_an_open_variable_in_a_restricted_collection_links_to_the_gate(self):
        teaser = build_asset(self.restricted, "teaser", access=OPEN)

        section = self.downloads_section(teaser)

        self.assertIn(f'href="http://kenya.georiva.test{download_gate_path(teaser)}"', section)
        self.assertNotIn("/storage/georiva-assets/", section)

    def test_an_open_row_has_no_lock(self):
        section = self.downloads_section(self.open_asset)
        self.assertIn(f'href="{self.open_asset.url}"', section)
        self.assertNotIn("bi-lock", section)


class AdminPreviewLinksTests(GateTestCase):
    def test_the_item_preview_downloads_a_restricted_asset_through_the_gate(self):
        self.client.force_login(get_user_model().objects.create_superuser("root", "root@x.org", "pw"))
        response = self.client.get(reverse("item_preview", args=[self.restricted_asset.item.pk]))
        self.assertContains(response, f'href="{download_gate_path(self.restricted_asset)}"')

    def test_a_restricted_variable_in_an_open_collection_is_gated_in_the_preview_too(self):
        asset = build_asset(self.open, "sensitive", access=RESTRICTED)
        self.client.force_login(get_user_model().objects.create_superuser("root", "root@x.org", "pw"))
        response = self.client.get(reverse("item_preview", args=[asset.item.pk]))
        self.assertContains(response, f'href="{download_gate_path(asset)}"')
        self.assertContains(response, f'href="{self.open_asset.url}"')


class InactiveCollectionLinksTests(GateTestCase):
    def test_an_inactive_collections_file_is_linked_through_the_gate_which_finds_it_only_once_active(self):
        collection = self.open_asset.variable.collection
        gate = download_gate_path(self.open_asset)
        self.client.force_login(self.member)
        Collection.objects.filter(pk=collection.pk).update(is_active=False)

        self.assertEqual(Asset.objects.get(pk=self.open_asset.pk).url, gate)
        self.assertEqual(self.client.get(gate).status_code, 404)

        Collection.objects.filter(pk=collection.pk).update(is_active=True)
        self.assertNotEqual(Asset.objects.get(pk=self.open_asset.pk).url, gate)
        self.assertNotEqual(self.client.get(gate).status_code, 404)
