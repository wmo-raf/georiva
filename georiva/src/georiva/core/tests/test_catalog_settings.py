"""A Catalog is changed one Settings tab at a time (ADR 0059).

A Catalog has no page of its own: its Settings are reached from its row's menu
on the Catalogs index, and a save returns there, at that row. Driven as a data
manager drives it — through the admin over HTTP.
"""

from datetime import UTC, datetime
from unittest import mock
from urllib.parse import urlencode

from adminboundarymanager.models import AdminBoundary
from django.contrib.auth import get_user_model
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.exceptions import ValidationError
from django.test import TestCase
from django.urls import reverse
from wagtail.log_actions import registry as log_registry

from georiva.core.models import Catalog, Topic
from georiva.core.testing import sign_in_member
from georiva.harvest.models import HarvestFeed, UpstreamShape
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation
from georiva.sources.models import DataFeed

User = get_user_model()

TABS = ("describe", "clipping", "source-files")

DESCRIBE = {"name": "Renamed", "description": "", "provider": "", "provider_url": "", "license": "", "is_active": "on"}

#: The tabs about files that reach our storage, each with a post that would change something.
LOCAL_FILE_TABS = {
    "clipping": {"boundary": "", "clip_mode": "none"},
    "source-files": {"archive_source_files": "on"},
}

#: A post that would change something on whichever tab accepted it.
EVERYTHING = {**DESCRIBE, "clip_mode": "none", "archive_source_files": "on"}


def make_boundary():
    return AdminBoundary.objects.create(
        name_0="Testland", gid_0="TST", level=0, geom=MultiPolygon(Polygon.from_bbox((33.0, -5.0, 42.0, 5.0)))
    )


class _Settings(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.user = User.objects.create_superuser("manager", "m@x.com", "pw")
        self.client.force_login(self.user)
        self.catalog = make_org_tree(make_organisation())["catalog"]
        self.index_url = reverse("catalog:index")
        # A Catalog has no page of its own: a save returns to the index, opened at its row (#933).
        self.back_url = f"{self.index_url}?{urlencode({'node': f'catalog:{self.catalog.pk}'})}"
        self.settings_url = reverse("catalog_settings_home", args=[self.catalog.pk])

    def tab_url(self, tab, catalog=None):
        return reverse("catalog_settings", args=[(catalog or self.catalog).pk, tab])

    def saved(self):
        self.catalog.refresh_from_db()
        return self.catalog


class SettingsEntryTests(_Settings):
    def test_the_catalogs_row_on_the_index_leads_to_the_settings(self):
        response = self.client.get(self.index_url)

        self.assertContains(response, f'href="{self.settings_url}"')

    def test_settings_open_on_the_first_tab(self):
        response = self.client.get(self.settings_url)

        self.assertRedirects(response, self.tab_url("describe"))

    def test_a_member_who_may_change_catalogs_is_offered_it(self):
        sign_in_member(self.client, "change_catalog")

        response = self.client.get(self.index_url)

        self.assertContains(response, f'href="{self.settings_url}"')

    def test_a_member_who_may_not_change_catalogs_is_not_offered_it(self):
        sign_in_member(self.client, "view_catalog", "delete_catalog")

        response = self.client.get(self.index_url)

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, self.catalog.name)
        self.assertNotContains(response, self.settings_url)


class TabStripTests(_Settings):
    def test_each_tab_links_the_others(self):
        response = self.client.get(self.tab_url("describe"))

        for tab in TABS:
            self.assertContains(response, f'href="{self.tab_url(tab)}"')

    def test_the_strip_marks_the_tab_being_shown(self):
        response = self.client.get(self.tab_url("clipping"))

        self.assertContains(response, f'href="{self.tab_url("clipping")}" aria-current="page"')
        self.assertNotContains(response, f'href="{self.tab_url("describe")}" aria-current="page"')

    def test_a_tab_names_the_catalog_it_changes(self):
        response = self.client.get(self.tab_url("source-files"))

        self.assertContains(response, self.catalog.name)


class DescribeTabTests(_Settings):
    def test_it_saves_how_the_catalog_is_described(self):
        rain, wind = Topic.objects.create(name="Test rainfall"), Topic.objects.create(name="Test wind")

        response = self.client.post(
            self.tab_url("describe"),
            {
                "name": "CHIRPS",
                "description": "Rainfall estimates.",
                "provider": "UCSB",
                "provider_url": "https://chc.ucsb.edu/",
                "license": "CC BY 4.0",
                "topics": [rain.pk],
                # An unticked checkbox is not posted: the catalog is switched off.
            },
        )

        self.assertRedirects(response, self.back_url)
        saved = self.saved()
        self.assertEqual(
            (saved.name, saved.description, saved.provider, saved.provider_url, saved.license),
            ("CHIRPS", "Rainfall estimates.", "UCSB", "https://chc.ucsb.edu/", "CC BY 4.0"),
        )
        self.assertEqual(list(saved.topics.all()), [rain])
        self.assertNotIn(wind, saved.topics.all())
        self.assertFalse(saved.is_active)

    def test_it_says_what_was_saved_on_the_catalogs_index(self):
        response = self.client.post(self.tab_url("describe"), DESCRIBE, follow=True)

        self.assertEqual(response.request["PATH_INFO"], self.index_url)
        self.assertContains(response, "Describe settings of Renamed saved.")

    def test_it_changes_nothing_but_its_own_fields(self):
        boundary = make_boundary()
        Catalog.objects.filter(pk=self.catalog.pk).update(boundary=boundary, clip_mode="bbox")
        download_access = self.saved().download_access

        self.client.post(
            self.tab_url("describe"),
            {
                **DESCRIBE,
                # Other tabs' fields, and the fields with no form at all.
                "boundary": "",
                "clip_mode": "none",
                "archive_source_files": "on",
                "slug": "moved",
                "file_format": "grib2",
                "download_access": "restricted",
            },
        )

        saved = self.saved()
        self.assertEqual(saved.name, "Renamed")
        self.assertEqual((saved.boundary, saved.clip_mode), (boundary, "bbox"))
        self.assertFalse(saved.archive_source_files)
        self.assertEqual((saved.slug, saved.file_format), ("forecast", "geotiff"))
        self.assertEqual(saved.download_access, download_access)

    def test_a_missing_name_is_refused_and_nothing_is_saved(self):
        name = self.catalog.name

        response = self.client.post(self.tab_url("describe"), {**DESCRIBE, "name": "", "provider": "UCSB"})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "This field is required.")
        self.assertEqual((self.saved().name, self.saved().provider), (name, ""))

    def test_it_returns_to_where_it_was_launched_from(self):
        launched_from = self.index_url + "?p=2"

        response = self.client.post(self.tab_url("describe") + "?" + urlencode({"next": launched_from}), DESCRIBE)

        self.assertRedirects(response, launched_from)


class ClippingTabTests(_Settings):
    def test_it_saves_the_boundary_and_the_clip_mode(self):
        boundary = make_boundary()

        response = self.client.post(self.tab_url("clipping"), {"boundary": boundary.pk, "clip_mode": "display"})

        self.assertRedirects(response, self.back_url)
        saved = self.saved()
        self.assertEqual((saved.boundary, saved.clip_mode), (boundary, "display"))

    def test_the_boundary_chooser_comes_with_its_script(self):
        """Without it "Choose a boundary" does nothing: `Chooser is not defined`."""
        self.assertContains(self.client.get(self.tab_url("clipping")), "wagtailadmin/js/chooser-widget.js")

    def test_it_says_what_each_clip_mode_does(self):
        response = self.client.get(self.tab_url("clipping"))

        self.assertContains(response, "Data is stored as it arrives, over its whole extent.")
        self.assertContains(response, "Data is cut to the rectangle around the boundary.")
        self.assertContains(response, "everything outside the boundary's outline is blanked in the stored data")
        self.assertContains(response, "only the map is cut to the boundary's outline")

    def test_it_changes_nothing_but_its_own_fields(self):
        name = self.catalog.name

        self.client.post(
            self.tab_url("clipping"),
            {
                "boundary": "",
                "clip_mode": "none",
                "name": "Renamed",
                "is_active": "",
                "archive_source_files": "on",
                "slug": "moved",
                "file_format": "grib2",
            },
        )

        saved = self.saved()
        self.assertEqual(saved.clip_mode, "none")
        self.assertEqual((saved.name, saved.is_active, saved.archive_source_files), (name, True, False))
        self.assertEqual((saved.slug, saved.file_format), ("forecast", "geotiff"))

    def test_a_clip_mode_that_does_not_exist_is_refused(self):
        response = self.client.post(self.tab_url("clipping"), {"boundary": "", "clip_mode": "circle"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.saved().clip_mode, "mask")


class SourceFilesTabTests(_Settings):
    def test_it_saves_whether_source_files_are_archived(self):
        response = self.client.post(self.tab_url("source-files"), {"archive_source_files": "on"})

        self.assertRedirects(response, self.back_url)
        self.assertTrue(self.saved().archive_source_files)

    def test_it_changes_nothing_but_its_own_field(self):
        name = self.catalog.name

        self.client.post(
            self.tab_url("source-files"),
            {
                "archive_source_files": "on",
                "name": "Renamed",
                "clip_mode": "none",
                "slug": "moved",
                "file_format": "grib2",
            },
        )

        saved = self.saved()
        self.assertTrue(saved.archive_source_files)
        self.assertEqual((saved.name, saved.clip_mode), (name, "mask"))
        self.assertEqual((saved.slug, saved.file_format), ("forecast", "geotiff"))


class AssetsStayUpstreamTests(_Settings):
    """Clipping and archiving act on files that reach our storage. A harvested
    Catalog that keeps nothing local has none."""

    def harvest(self, **fields):
        return HarvestFeed.objects.create(
            name="Upstream",
            catalog=self.catalog,
            upstream_url="https://stac.upstream.example/catalog.json",
            upstream_collection_id="rain",
            **fields,
        )

    def assertLocalFileTabsAbsent(self):
        strip = self.client.get(self.tab_url("describe"))
        self.assertEqual(strip.status_code, 200)
        for tab, post in LOCAL_FILE_TABS.items():
            with self.subTest(tab=tab):
                self.assertNotContains(strip, self.tab_url(tab))
                self.assertEqual(self.client.get(self.tab_url(tab)).status_code, 404)
                self.assertEqual(self.client.post(self.tab_url(tab), post).status_code, 404)
        saved = self.saved()
        self.assertEqual((saved.clip_mode, saved.archive_source_files), ("mask", False))

    def assertLocalFileTabsPresent(self):
        strip = self.client.get(self.tab_url("describe"))
        for tab in LOCAL_FILE_TABS:
            with self.subTest(tab=tab):
                self.assertContains(strip, f'href="{self.tab_url(tab)}"')
                self.assertEqual(self.client.get(self.tab_url(tab)).status_code, 200)

    def test_a_harvested_catalog_that_materializes_nothing_has_neither_tab(self):
        self.harvest()

        self.assertLocalFileTabsAbsent()

    def test_a_harvested_catalog_over_an_upstream_store_has_neither_tab(self):
        # A store's assets are slices of the store, never files of ours, whatever window is written on the feed.
        self.harvest(upstream_shape=UpstreamShape.STORE, materialize_start=datetime(2026, 1, 1, tzinfo=UTC))

        self.assertLocalFileTabsAbsent()

    def test_a_harvested_catalog_with_a_materialization_window_has_both(self):
        self.harvest(materialize_start=datetime(2026, 1, 1, tzinfo=UTC))

        self.assertLocalFileTabsPresent()

    def test_a_window_with_only_an_end_is_a_window(self):
        self.harvest(materialize_end=datetime(2026, 1, 1, tzinfo=UTC))

        self.assertLocalFileTabsPresent()

    def test_a_pulled_catalog_has_both(self):
        DataFeed.objects.create(name="CHIRPS", catalog=self.catalog)

        self.assertLocalFileTabsPresent()

    def test_its_describe_tab_still_saves(self):
        self.harvest()

        self.client.post(self.tab_url("describe"), DESCRIBE)

        self.assertEqual(self.saved().name, "Renamed")


class ModelCleaningTests(_Settings):
    def test_a_tab_refuses_what_the_models_own_cleaning_refuses(self):
        with mock.patch.object(Catalog, "clean", side_effect=ValidationError("The model says no.")):
            response = self.client.post(self.tab_url("source-files"), {"archive_source_files": "on"})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "The model says no.")
        self.assertFalse(self.saved().archive_source_files)


class PermissionTests(_Settings):
    def assertRefused(self, response):
        # Wagtail's admin answers a PermissionDenied with a redirect home and a message.
        self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)

    def test_a_member_who_may_not_change_catalogs_is_refused_at_each_tab(self):
        # Changing collections is another permission: it does not open a Catalog's settings.
        sign_in_member(self.client, "view_catalog", "delete_catalog", "change_collection")
        name = self.catalog.name

        for tab in TABS:
            with self.subTest(tab=tab):
                self.assertRefused(self.client.get(self.tab_url(tab)))
                self.assertRefused(self.client.post(self.tab_url(tab), EVERYTHING))
        self.assertRefused(self.client.get(self.settings_url))
        saved = self.saved()
        self.assertEqual((saved.name, saved.clip_mode, saved.archive_source_files), (name, "mask", False))

    def test_a_member_who_may_change_catalogs_saves(self):
        sign_in_member(self.client, "change_catalog")

        self.client.post(self.tab_url("source-files"), {"archive_source_files": "on"})

        self.assertTrue(self.saved().archive_source_files)


class TenancyTests(_Settings):
    def test_a_member_of_another_organisation_does_not_find_it(self):
        dial_org(self.client, "other-org")
        sign_in_member(self.client, "change_catalog", slug="other-org")
        name = self.catalog.name

        for tab in TABS:
            with self.subTest(tab=tab):
                self.assertEqual(self.client.get(self.tab_url(tab)).status_code, 404)
                self.assertEqual(self.client.post(self.tab_url(tab), EVERYTHING).status_code, 404)
        self.assertEqual(self.client.get(self.settings_url).status_code, 404)
        saved = self.saved()
        self.assertEqual((saved.name, saved.clip_mode, saved.archive_source_files), (name, "mask", False))

    def test_the_instance_admin_does_not_find_another_organisations_catalog_here(self):
        theirs = make_org_tree(make_organisation("other-org"))["catalog"]

        for tab in TABS:
            with self.subTest(tab=tab):
                self.assertEqual(self.client.get(self.tab_url(tab, theirs)).status_code, 404)


class AdminLogTests(_Settings):
    def test_a_save_is_in_the_catalogs_admin_log_with_who_made_it(self):
        amina = sign_in_member(self.client, "change_catalog", username="amina")

        self.client.post(self.tab_url("source-files"), {"archive_source_files": "on"})

        entries = list(log_registry.get_logs_for_instance(self.catalog))
        self.assertEqual([(entry.action, entry.user) for entry in entries], [("wagtail.edit", amina)])
        # The tab is kept by its slug: its label is read when History renders, in the reader's language.
        self.assertEqual(entries[0].data["settings_tab"], "source-files")

    def test_a_refused_save_is_not(self):
        self.client.post(self.tab_url("clipping"), {"boundary": "", "clip_mode": "circle"})

        self.assertFalse(log_registry.get_logs_for_instance(self.catalog).exists())

    def test_another_catalogs_saves_are_not_in_it(self):
        other = make_org_tree(make_organisation(), slug="other")["catalog"]

        self.client.post(self.tab_url("describe", other), DESCRIBE)

        self.assertFalse(log_registry.get_logs_for_instance(self.catalog).exists())


class DeleteTests(_Settings):
    def test_deleting_a_catalog_still_asks_first(self):
        delete_url = reverse("catalog:delete", args=[self.catalog.pk])

        index = self.client.get(self.index_url)
        asked = self.client.get(delete_url)

        self.assertContains(index, f'href="{delete_url}"')
        self.assertEqual(asked.status_code, 200)
        self.assertTrue(Catalog.objects.filter(pk=self.catalog.pk).exists())
