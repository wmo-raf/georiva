"""A Collection is changed one Settings tab at a time (ADR 0059).

The Collection page has one "Settings" button. Behind it, a strip of tabs, each
a page of its own: one concern, one short form, one Save. Driven as a data
manager drives it — through the admin over HTTP.
"""

from unittest import mock

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Collection
from georiva.core.testing import sign_in_member
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation

User = get_user_model()

DESCRIBE = {"name": "Renamed", "description": "", "sort_order": "0"}


class _Settings(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.user = User.objects.create_superuser("manager", "m@x.com", "pw")
        self.client.force_login(self.user)
        tree = make_org_tree(make_organisation())
        self.collection, self.variable = tree["collection"], tree["variable"]
        self.page_url = reverse("collection_items_list", args=[self.collection.pk])
        self.settings_url = reverse("collection_settings_home", args=[self.collection.pk])

    def tab_url(self, tab, collection=None):
        return reverse("collection_settings", args=[(collection or self.collection).pk, tab])

    def saved(self):
        self.collection.refresh_from_db()
        return self.collection


class SettingsButtonTests(_Settings):
    def test_the_collection_page_leads_to_the_settings(self):
        response = self.client.get(self.page_url)

        self.assertContains(response, f'href="{self.settings_url}"')

    def test_settings_open_on_the_first_tab(self):
        response = self.client.get(self.settings_url)

        self.assertRedirects(response, self.tab_url("describe"))

    def test_a_member_who_may_not_change_collections_is_not_offered_it(self):
        sign_in_member(self.client, "view_collection", "view_catalog")

        response = self.client.get(self.page_url)

        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, self.settings_url)

    def test_a_member_who_may_change_collections_is_offered_it(self):
        sign_in_member(self.client, "change_collection")

        response = self.client.get(self.page_url)

        self.assertContains(response, f'href="{self.settings_url}"')


class TabStripTests(_Settings):
    def test_each_tab_links_the_others(self):
        response = self.client.get(self.tab_url("describe"))

        self.assertContains(response, f'href="{self.tab_url("describe")}"')
        self.assertContains(response, f'href="{self.tab_url("publishing")}"')

    def test_the_strip_marks_the_tab_being_shown(self):
        response = self.client.get(self.tab_url("publishing"))

        self.assertContains(response, f'href="{self.tab_url("publishing")}" aria-current="page"')
        self.assertNotContains(response, f'href="{self.tab_url("describe")}" aria-current="page"')

    def test_an_unknown_tab_is_not_found(self):
        response = self.client.get(self.tab_url("no-such-tab"))

        self.assertEqual(response.status_code, 404)

    def test_a_tab_that_does_not_apply_is_off_the_strip_and_not_found(self):
        from georiva.core.views.collection_settings import PublishingTab

        with mock.patch.object(PublishingTab, "applies_to", return_value=False):
            strip = self.client.get(self.tab_url("describe"))
            tab = self.client.post(self.tab_url("publishing"), {"is_active": "on", "visibility": "private"})

        self.assertNotContains(strip, self.tab_url("publishing"))
        self.assertEqual(tab.status_code, 404)
        self.assertEqual(self.saved().visibility, "public")


class DescribeTabTests(_Settings):
    def test_it_saves_name_description_and_sort_order(self):
        response = self.client.post(
            self.tab_url("describe"),
            {"name": "Rainfall, daily", "description": "Daily totals.", "sort_order": "7"},
        )

        self.assertRedirects(response, self.page_url)
        saved = self.saved()
        self.assertEqual((saved.name, saved.description, saved.sort_order), ("Rainfall, daily", "Daily totals.", 7))

    def test_it_says_what_was_saved(self):
        response = self.client.post(self.tab_url("describe"), DESCRIBE, follow=True)

        self.assertContains(response, "Describe settings of Renamed saved.")

    def test_it_changes_nothing_but_its_own_fields(self):
        before = Collection.objects.get(pk=self.collection.pk)

        self.client.post(
            self.tab_url("describe"),
            {
                **DESCRIBE,
                # Another tab's fields, and fields with no form at all.
                "is_active": "",
                "visibility": "internal",
                "slug": "moved",
                "crs": "EPSG:3857",
                "is_forecast": "on",
                "time_resolution": "daily",
                "retain_latest_run_only": "on",
            },
        )

        saved = self.saved()
        self.assertEqual(saved.name, "Renamed")
        for field in ("is_active", "visibility", "slug", "crs", "is_forecast", "time_resolution"):
            self.assertEqual(getattr(saved, field), getattr(before, field), field)
        self.assertFalse(saved.retain_latest_run_only)

    def test_a_missing_name_is_refused_and_nothing_is_saved(self):
        name = self.collection.name

        response = self.client.post(self.tab_url("describe"), {"name": "", "description": "x", "sort_order": "0"})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "This field is required.")
        self.assertEqual(self.saved().name, name)
        self.assertEqual(self.saved().description, "")

    def test_it_returns_to_where_it_was_launched_from(self):
        launched_from = reverse("catalog:index")

        response = self.client.post(self.tab_url("describe") + f"?next={launched_from}", DESCRIBE)

        self.assertRedirects(response, launched_from)

    def test_the_strip_carries_where_it_was_launched_from(self):
        launched_from = reverse("catalog:index")

        response = self.client.get(self.tab_url("describe") + f"?next={launched_from}")

        self.assertContains(response, f'href="{self.tab_url("publishing")}?next={launched_from}"')

    def test_it_does_not_return_to_another_site(self):
        response = self.client.post(self.tab_url("describe") + "?next=https://elsewhere.example/", DESCRIBE)

        self.assertRedirects(response, self.page_url)


class PublishingTabTests(_Settings):
    def test_it_saves_active_and_visibility(self):
        # An unticked checkbox is not posted.
        response = self.client.post(self.tab_url("publishing"), {"visibility": "private"})

        self.assertRedirects(response, self.page_url)
        saved = self.saved()
        self.assertFalse(saved.is_active)
        self.assertEqual(saved.visibility, "private")

    def test_it_changes_nothing_but_its_own_fields(self):
        name = self.collection.name

        self.client.post(
            self.tab_url("publishing"),
            {"is_active": "on", "visibility": "internal", "name": "Renamed", "sort_order": "9", "slug": "moved"},
        )

        saved = self.saved()
        self.assertEqual(saved.visibility, "internal")
        self.assertEqual((saved.name, saved.sort_order, saved.slug), (name, 0, "forecast"))

    def test_it_explains_each_visibility(self):
        response = self.client.get(self.tab_url("publishing"))

        self.assertContains(response, "Anyone can find it and use it")
        self.assertContains(response, "Only signed-in members of your organisation")
        self.assertContains(response, "Nobody is served it")

    def test_a_visibility_that_does_not_exist_is_refused(self):
        response = self.client.post(self.tab_url("publishing"), {"is_active": "on", "visibility": "secret"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.saved().visibility, "public")


class ModelCleaningTests(_Settings):
    def test_a_tab_refuses_what_the_models_own_cleaning_refuses(self):
        with mock.patch.object(Collection, "clean", side_effect=ValidationError("The model says no.")):
            response = self.client.post(self.tab_url("publishing"), {"is_active": "on", "visibility": "private"})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "The model says no.")
        self.assertEqual(self.saved().visibility, "public")


class AnotherTabsFaultTests(_Settings):
    """A change on one tab is not blocked by a fault in what another tab holds."""

    def setUp(self):
        super().setUp()
        # A chunk override the Timeseries tab would refuse: a tile needs both its sides (#915).
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=True, timeseries_tile_height=64)

    def test_each_other_tab_still_saves(self):
        posts = {
            "describe": DESCRIBE,
            "publishing": {"is_active": "on", "visibility": "private"},
            "forecast-retention": {"forecast_horizon_hours": "240"},
            "area-statistics": {
                "boundary_stats_timing": "on_arrival",
                "boundary_stats_levels": ["1"],
                "area_map_variables": [self.variable.pk],
            },
        }
        for tab, data in posts.items():
            with self.subTest(tab=tab):
                response = self.client.post(self.tab_url(tab), data)

                self.assertRedirects(response, self.page_url, fetch_redirect_response=False)

        saved = self.saved()
        self.assertEqual(saved.name, "Renamed")
        self.assertEqual(saved.visibility, "private")
        self.assertEqual(saved.forecast_horizon_hours, 240)
        self.assertEqual(saved.boundary_stats_levels, [1])
        self.assertEqual(saved.timeseries_tile_height, 64)

    def test_the_tab_that_holds_the_fault_still_reports_it(self):
        response = self.client.post(
            self.tab_url("timeseries"), {"timeseries_route": "full_zarr", "timeseries_tile_height": "64"}
        )

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Give both the tile")


class PermissionTests(_Settings):
    def assertRefused(self, response):
        # Wagtail's admin answers a PermissionDenied with a redirect home and a message.
        self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)

    def test_a_member_who_may_not_change_collections_is_refused_at_each_tab(self):
        sign_in_member(self.client, "view_collection")

        for tab in ("describe", "publishing"):
            with self.subTest(tab=tab):
                self.assertRefused(self.client.get(self.tab_url(tab)))
                self.assertRefused(self.client.post(self.tab_url(tab), {**DESCRIBE, "visibility": "internal"}))
        self.assertRefused(self.client.get(self.settings_url))
        self.assertEqual(self.saved().visibility, "public")
        self.assertNotEqual(self.saved().name, "Renamed")

    def test_a_member_who_may_change_collections_saves(self):
        sign_in_member(self.client, "change_collection")

        self.client.post(self.tab_url("publishing"), {"is_active": "on", "visibility": "private"})

        self.assertEqual(self.saved().visibility, "private")


class TenancyTests(_Settings):
    def test_a_member_of_another_organisation_does_not_find_it(self):
        dial_org(self.client, "other-org")
        sign_in_member(self.client, "change_collection", slug="other-org")

        for tab in ("describe", "publishing"):
            with self.subTest(tab=tab):
                self.assertEqual(self.client.get(self.tab_url(tab)).status_code, 404)
                response = self.client.post(self.tab_url(tab), {**DESCRIBE, "visibility": "internal"})
                self.assertEqual(response.status_code, 404)
        self.assertEqual(self.client.get(self.settings_url).status_code, 404)
        self.assertEqual(self.saved().visibility, "public")
        self.assertNotEqual(self.saved().name, "Renamed")

    def test_the_instance_admin_does_not_find_another_organisations_collection_here(self):
        theirs = make_org_tree(make_organisation("other-org"))["collection"]

        for tab in ("describe", "publishing"):
            with self.subTest(tab=tab):
                self.assertEqual(self.client.get(self.tab_url(tab, theirs)).status_code, 404)


class HistoryTests(_Settings):
    def test_a_save_appears_in_the_collection_pages_history_with_who_made_it(self):
        sign_in_member(self.client, "change_collection", username="amina")
        self.client.post(self.tab_url("publishing"), {"is_active": "on", "visibility": "private"})

        response = self.client.get(self.page_url)

        rows = response.context["history"].rows
        self.assertEqual([(row.actor, row.summary) for row in rows], [("amina", "Publishing settings saved")])
        self.assertContains(response, "Publishing settings saved")
        self.assertContains(response, "amina")

    def test_the_tab_is_named_as_it_is_called_when_history_is_read_not_when_it_was_saved(self):
        from georiva.core.views.collection_settings import PublishingTab

        self.client.post(self.tab_url("publishing"), {"is_active": "on", "visibility": "private"})

        # Read by someone whose language calls the tab something else.
        with mock.patch.object(PublishingTab, "label", "Diffusion"):
            response = self.client.get(self.page_url)

        self.assertEqual([row.summary for row in response.context["history"].rows], ["Diffusion settings saved"])

    def test_a_save_logged_under_the_tabs_label_is_still_read(self):
        from wagtail.log_actions import log

        log(self.collection, "wagtail.edit", user=self.user, data={"settings_tab": "Describe"})

        response = self.client.get(self.page_url)

        self.assertEqual([row.summary for row in response.context["history"].rows], ["Describe settings saved"])

    def test_it_is_in_the_full_history_too(self):
        self.client.post(self.tab_url("describe"), DESCRIBE)

        response = self.client.get(reverse("collection_history", args=[self.collection.pk]))

        self.assertContains(response, "Describe settings saved")
        self.assertContains(response, "manager")

    def test_another_collections_saves_are_not_in_it(self):
        other = make_org_tree(make_organisation(), slug="other")["collection"]
        self.client.post(self.tab_url("describe", other), DESCRIBE)

        response = self.client.get(self.page_url)

        self.assertEqual(response.context["history"].rows, [])

    def test_a_long_history_pages_through_its_saves(self):
        from wagtail.log_actions import log

        from georiva.events.history import PAGE_SIZE

        self.client.post(self.tab_url("publishing"), {"is_active": "on", "visibility": "private"})
        for _ in range(PAGE_SIZE):
            log(self.collection, "wagtail.edit", user=self.user, data={"settings_tab": "Describe"})

        newest = self.client.get(reverse("collection_history", args=[self.collection.pk]))
        older = self.client.get(
            reverse("collection_history", args=[self.collection.pk]), {"before": newest.context["page"].older}
        )

        self.assertEqual(len(newest.context["page"].rows), PAGE_SIZE)
        self.assertNotContains(newest, "Publishing settings saved")
        self.assertEqual([row.summary for row in older.context["page"].rows], ["Publishing settings saved"])
        self.assertIsNone(older.context["page"].older)
