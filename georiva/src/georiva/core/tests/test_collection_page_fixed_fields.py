"""The Collection page shows what cannot be changed (#922).

A Collection's slug, catalog, CRS, bounds, time resolution and forecast flag
have no form, so its page is where they are read. It also says the Collection's
download access and where that is set.
"""

import re
from html import unescape

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Permission
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Catalog, Collection, DownloadAccess
from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import PushFeed
from georiva.organisations.testing import dial_org, join_org, make_org_tree, make_organisation
from georiva.sources.models import DataFeed, DataFeedCollectionLink, DerivedProduct, DerivedProductOutput

User = get_user_model()


def details_rows(response) -> dict[str, str]:
    """The details table as its reader sees it: each row's label and its text."""
    html = response.content.decode()
    table = html[html.index('class="listing ci-table ci-details-table"') :]
    table = table[: table.index("</table>")]
    rows = re.findall(r'<th scope="row">(.*?)</th>\s*<td[^>]*>(.*?)</td>', table, flags=re.DOTALL)
    return {label.strip(): " ".join(unescape(re.sub(r"<[^>]+>", " ", cell)).split()) for label, cell in rows}


class FieldsWithNoFormTests(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("noform", "n@x.com", "pw"))
        tree = make_org_tree(make_organisation())
        self.catalog, self.collection = tree["catalog"], tree["collection"]
        self.url = reverse("collection_items_list", args=[self.collection.pk])

    def test_the_six_fields_are_shown(self):
        Collection.objects.filter(pk=self.collection.pk).update(
            crs="EPSG:32736", bounds=[33.5, -4.75, 41.9, 5.5], time_resolution="daily", is_forecast=True
        )

        rows = details_rows(self.client.get(self.url))

        self.assertEqual(rows["Slug"], "forecast")
        self.assertIn(self.catalog.name, rows["Catalog"])
        self.assertEqual(rows["CRS"], "EPSG:32736")
        self.assertEqual(rows["Bounds (W S E N)"], "[ 33.500, -4.750, 41.900, 5.500 ]")
        self.assertEqual(rows["Time resolution"], "Daily")
        self.assertEqual(rows["Forecast"], "Yes")

    def test_a_field_with_no_value_is_still_shown(self):
        Collection.objects.filter(pk=self.collection.pk).update(bounds=None, time_resolution="", is_forecast=False)

        rows = details_rows(self.client.get(self.url))

        self.assertEqual(rows["Bounds (W S E N)"], "Not set")
        self.assertEqual(rows["Time resolution"], "Not set")
        self.assertEqual(rows["Forecast"], "No")


class DownloadAccessRowTests(TestCase):
    """The row says the effective setting, which may come from the Catalog above."""

    def setUp(self):
        dial_org(self.client)
        tree = make_org_tree(make_organisation())
        self.catalog, self.collection = tree["catalog"], tree["collection"]
        self.url = reverse("collection_items_list", args=[self.collection.pk])
        self.data_access_url = f"{reverse('data_access')}?node=collection%3A{self.collection.pk}"

    def login_view_only_member(self):
        member = User.objects.create_user("viewer", "v@x.com", "pw")
        member.user_permissions.add(Permission.objects.get(codename="access_admin"))
        join_org(member)
        self.client.force_login(member)

    def test_nothing_set_anywhere_is_open(self):
        self.client.force_login(User.objects.create_superuser("root", "r@x.com", "pw"))

        rows = details_rows(self.client.get(self.url))

        self.assertTrue(rows["Download access"].startswith("Open"), rows["Download access"])

    def test_a_restricted_catalog_restricts_the_collection_and_is_named(self):
        self.client.force_login(User.objects.create_superuser("root", "r@x.com", "pw"))
        Catalog.objects.filter(pk=self.catalog.pk).update(download_access=DownloadAccess.RESTRICTED)

        rows = details_rows(self.client.get(self.url))

        self.assertIn("Restricted", rows["Download access"])
        self.assertIn(f"inherited from {self.catalog.name}", rows["Download access"])

    def test_the_collections_own_setting_wins_over_its_catalogs(self):
        self.client.force_login(User.objects.create_superuser("root", "r@x.com", "pw"))
        Catalog.objects.filter(pk=self.catalog.pk).update(download_access=DownloadAccess.RESTRICTED)
        Collection.objects.filter(pk=self.collection.pk).update(download_access=DownloadAccess.OPEN)

        rows = details_rows(self.client.get(self.url))

        self.assertTrue(rows["Download access"].startswith("Open"), rows["Download access"])
        self.assertNotIn("inherited", rows["Download access"])

    def test_a_view_only_member_reads_the_fields_and_is_linked_to_the_data_access_page(self):
        self.login_view_only_member()

        response = self.client.get(self.url)

        self.assertEqual(details_rows(response)["Slug"], "forecast")
        self.assertContains(response, self.data_access_url)
        self.assertEqual(self.client.get(self.data_access_url).status_code, 200)

    def test_nobody_outside_the_organisation_opens_the_page_to_be_shown_the_link(self):
        """The Download access page admits every member, and only a member reaches this page."""
        stranger = User.objects.create_user("stranger", "s@x.com", "pw")
        stranger.user_permissions.add(Permission.objects.get(codename="access_admin"))
        self.client.force_login(stranger)

        self.assertEqual(self.client.get(self.url).status_code, 403)


class EveryOriginTests(TestCase):
    """Pulled, pushed, harvested and derived Collections share the one panel."""

    SHARED_ROWS = {
        "Slug",
        "Catalog",
        "CRS",
        "Bounds (W S E N)",
        "Time resolution",
        "Forecast",
        "Download access",
    }

    def setUp(self):
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("origins", "o@x.com", "pw"))
        tree = make_org_tree(make_organisation())
        self.catalog, self.collection = tree["catalog"], tree["collection"]
        self.url = reverse("collection_items_list", args=[self.collection.pk])

    def assert_panel(self, filled_by):
        rows = details_rows(self.client.get(self.url))

        self.assertIn(filled_by, rows["Filled by"])
        self.assertLessEqual(self.SHARED_ROWS, set(rows))
        self.assertEqual(rows["Slug"], "forecast")
        self.assertTrue(rows["Download access"].startswith("Open"), rows["Download access"])

    def test_pulled(self):
        feed = DataFeed.objects.create(name="CHIRPS", catalog=self.catalog)
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=self.collection, definition_key="daily")

        self.assert_panel("Pull feed")

    def test_pushed(self):
        PushFeed.objects.create(catalog=self.catalog, name="WRF push", valid_time_format="YYYYMMDD")

        self.assert_panel("Push feed")

    def test_harvested(self):
        feed = HarvestFeed.objects.create(
            name="Upstream",
            catalog=self.catalog,
            upstream_url="https://stac.upstream.example/catalog.json",
            upstream_collection_id="rain",
        )
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=self.collection, definition_key="harvest")

        self.assert_panel("Harvest feed")

    def test_derived(self):
        source = Catalog.objects.create(
            organisation=self.catalog.organisation, name="Src", slug="src", file_format="geotiff"
        )
        feed = DataFeed.objects.create(name="CHIRPS", catalog=source)
        product = DerivedProduct.objects.create(data_feed=feed, definition_key="anomaly", recipe_type="climatology")
        DerivedProductOutput.objects.create(product=product, role="out", output_key="anom", collection=self.collection)

        self.assert_panel("Derived product")
