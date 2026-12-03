"""The Access tab on the Catalog and Collection edit pages, over HTTP (ADR 0057 §9).

A read-only summary of a node's download access, on the page its editor already
has open: the effective setting and where it comes from, how many of its
variables are restricted, the grants in play grouped by where they are set, the
ones about to end, its recent downloads, and a link to the node on the Data
access page.
"""

from datetime import timedelta

from django.urls import reverse
from django.utils import timezone

from georiva.downloads.models import DownloadGrant
from georiva.organisations.tests.factories import grant_everything, make_user

from .test_data_access_page import OPEN, RESTRICTED, DataAccessTestCase
from .test_download_log import log_download
from .test_gate import build_asset, build_catalog, build_collection


class AccessTabTestCase(DataAccessTestCase):
    """Kenya's "archive" catalog is Restricted; its "station-obs" collection inherits it.

    One of station-obs's two variables is opened again. The partner holds a grant
    on the catalog and one, ending soon, on a variable; an expired grant on the
    collection no longer counts.
    """

    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        grant_everything(cls.admin)
        cls.partner = make_user("partner")
        cls.analyst = make_user("analyst")

        cls.archive = build_catalog(cls.kenya, "archive", access=RESTRICTED)
        cls.station_obs = build_collection(cls.archive, "station-obs")
        cls.pressure = build_asset(cls.station_obs, "pressure").variable
        cls.wind = build_asset(cls.station_obs, "wind", access=OPEN).variable

        now = timezone.now()
        cls.catalog_grant = DownloadGrant.objects.create(catalog=cls.archive, user=cls.partner)
        cls.ending_grant = DownloadGrant.objects.create(
            variable=cls.pressure, user=cls.analyst, ends_at=now + timedelta(days=10)
        )
        cls.expired_grant = DownloadGrant.objects.create(
            collection=cls.station_obs, user=cls.analyst, ends_at=now - timedelta(days=1)
        )
        cls.uganda_grant = DownloadGrant.objects.create(catalog=cls.uganda_catalog, user=cls.partner)

        log_download(cls.pressure.assets.get(), cls.partner, days_ago=3)
        log_download(cls.pressure.assets.get(), cls.partner, days_ago=45)

    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def summary(self, url_name, node):
        response = self.client.get(reverse(url_name, args=[node.pk]))
        self.assertEqual(response.status_code, 200)
        return response.context["access_summary"], response


class InheritedCollectionTests(AccessTabTestCase):
    def test_it_says_the_setting_comes_from_the_catalog(self):
        summary, response = self.summary("collection:edit", self.station_obs)

        self.assertTrue(summary.effective.is_restricted)
        self.assertEqual(summary.effective.source, self.archive)
        self.assertContains(response, "inherited from catalog")

    def test_it_counts_restricted_variables_out_of_the_total(self):
        summary, response = self.summary("collection:edit", self.station_obs)

        self.assertEqual((summary.restricted_variables, summary.total_variables), (1, 2))
        self.assertContains(response, 'data-restricted-variables="1"')

    def test_it_groups_live_grants_by_where_they_are_set(self):
        summary, _response = self.summary("collection:edit", self.station_obs)

        self.assertEqual(
            {level: list(grants) for level, grants in summary.grants_by_level.items()},
            {"catalog": [self.catalog_grant], "collection": [], "variable": [self.ending_grant]},
        )

    def test_it_lists_the_grants_ending_within_30_days(self):
        summary, response = self.summary("collection:edit", self.station_obs)

        self.assertEqual(list(summary.expiring_soon), [self.ending_grant])
        self.assertContains(response, "analyst")

    def test_it_counts_downloads_from_the_last_30_days(self):
        summary, _response = self.summary("collection:edit", self.station_obs)

        self.assertEqual(summary.recent_downloads, 1)

    def test_its_link_selects_the_collection_on_the_data_access_page(self):
        summary, response = self.summary("collection:edit", self.station_obs)
        self.assertContains(response, summary.manage_url)

        page = self.client.get(summary.manage_url)

        initial = page.context["data_access_config"]["initialNode"]
        self.assertEqual(initial["ref"], f"collection:{self.station_obs.pk}")
        self.assertEqual(initial["path"], [f"catalog:{self.archive.pk}"])
        self.assertEqual(self.client.get(initial["detailUrl"]).context["node"], self.station_obs)


class OverriddenCollectionTests(AccessTabTestCase):
    def test_it_says_the_setting_is_set_here(self):
        summary, response = self.summary("collection:edit", self.licensed)

        self.assertTrue(summary.effective.is_restricted)
        self.assertEqual(summary.effective.source, self.licensed)
        self.assertContains(response, "set here")

    def test_with_no_grants_it_says_so(self):
        summary, response = self.summary("collection:edit", self.licensed)

        self.assertEqual(sum(len(grants) for grants in summary.grants_by_level.values()), 0)
        self.assertEqual((summary.restricted_variables, summary.total_variables), (1, 1))
        self.assertContains(response, "No grants")


class CatalogAccessTabTests(AccessTabTestCase):
    def test_a_catalog_summarises_everything_beneath_it(self):
        summary, response = self.summary("catalog:edit", self.archive)

        self.assertEqual(summary.effective.source, self.archive)
        self.assertEqual((summary.restricted_variables, summary.total_variables), (1, 2))
        self.assertEqual(
            {level: list(grants) for level, grants in summary.grants_by_level.items()},
            {"catalog": [self.catalog_grant], "collection": [], "variable": [self.ending_grant]},
        )
        self.assertEqual(summary.recent_downloads, 1)
        self.assertContains(response, f"?node=catalog%3A{self.archive.pk}")

    def test_the_catalog_link_selects_the_catalog(self):
        summary, _response = self.summary("catalog:edit", self.archive)

        initial = self.client.get(summary.manage_url).context["data_access_config"]["initialNode"]

        self.assertEqual((initial["ref"], initial["path"]), (f"catalog:{self.archive.pk}", []))


class DataAccessPageInitialNodeTests(AccessTabTestCase):
    def test_another_organisations_node_selects_nothing(self):
        page = self.client.get(reverse("data_access"), {"node": f"catalog:{self.uganda_catalog.pk}"})

        self.assertIsNone(page.context["data_access_config"]["initialNode"])

    def test_no_node_selects_nothing(self):
        page = self.client.get(reverse("data_access"))

        self.assertIsNone(page.context["data_access_config"]["initialNode"])


class AddPageTests(AccessTabTestCase):
    def test_a_new_collection_has_no_access_tab(self):
        response = self.client.get(reverse("collection:add"))

        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, "Manage access")
