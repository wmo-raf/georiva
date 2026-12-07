"""A forecast Collection's Forecast retention tab (ADR 0059): how much forecast history is held.

Whether a Collection is a forecast is not decided here, or anywhere in the
admin: a Collection that is not one has no such tab.
"""

from django.urls import reverse

from georiva.core.models import Collection
from georiva.core.testing import sign_in_member
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation

from .test_collection_settings import _Settings

RETENTION = {"forecast_horizon_hours": "240", "retain_past_forecasts": "on", "retain_latest_run_only": "on"}


def retention(collection):
    return (collection.forecast_horizon_hours, collection.retain_past_forecasts, collection.retain_latest_run_only)


class _Forecast(_Settings):
    def setUp(self):
        super().setUp()
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=True)
        self.url = self.tab_url("forecast-retention")


class ForecastRetentionTabTests(_Forecast):
    def test_the_strip_of_a_forecast_collection_offers_it(self):
        response = self.client.get(self.tab_url("describe"))

        self.assertContains(response, f'href="{self.url}"')
        self.assertContains(response, "Forecast retention")

    def test_it_saves_the_horizon_and_what_is_kept(self):
        response = self.client.post(self.url, RETENTION)

        self.assertRedirects(response, self.page_url)
        self.assertEqual(retention(self.saved()), (240, True, True))

    def test_it_clears_them_again(self):
        self.client.post(self.url, RETENTION)

        # An empty horizon and two unticked boxes.
        self.client.post(self.url, {"forecast_horizon_hours": ""})

        self.assertEqual(retention(self.saved()), (None, False, False))

    def test_a_horizon_that_is_not_a_number_of_hours_is_refused(self):
        response = self.client.post(self.url, {**RETENTION, "forecast_horizon_hours": "-6"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(retention(self.saved()), (None, False, False))

    def test_it_says_what_was_saved(self):
        response = self.client.post(self.url, RETENTION, follow=True)

        self.assertContains(response, f"Forecast retention settings of {self.collection.name} saved.")

    def test_it_returns_to_where_it_was_launched_from(self):
        launched_from = reverse("catalog:index")

        response = self.client.post(self.url + f"?next={launched_from}", RETENTION)

        self.assertRedirects(response, launched_from)

    def test_it_changes_nothing_but_its_own_fields(self):
        before = Collection.objects.get(pk=self.collection.pk)

        self.client.post(
            self.url,
            {
                **RETENTION,
                # Other tabs' fields, and fields with no form at all.
                "name": "Renamed",
                "visibility": "internal",
                "boundary_stats_levels": ["3"],
                "slug": "moved",
                "crs": "EPSG:3857",
                "time_resolution": "daily",
            },
        )

        saved = self.saved()
        self.assertEqual(retention(saved), (240, True, True))
        for field in ("name", "visibility", "is_active", "boundary_stats_levels", "slug", "crs", "time_resolution"):
            self.assertEqual(getattr(saved, field), getattr(before, field), field)

    def test_it_cannot_make_the_collection_stop_being_a_forecast(self):
        # The forecast flag left out, as an unticked box would be, and posted false outright.
        self.client.post(self.url, RETENTION)
        self.client.post(self.url, {**RETENTION, "is_forecast": "false"})

        self.assertTrue(self.saved().is_forecast)


class NotAForecastTests(_Settings):
    def setUp(self):
        super().setUp()
        self.url = self.tab_url("forecast-retention")

    def test_the_strip_does_not_offer_it(self):
        response = self.client.get(self.tab_url("describe"))

        self.assertNotContains(response, self.url)
        self.assertNotContains(response, "Forecast retention")

    def test_its_address_is_not_found(self):
        self.assertEqual(self.client.get(self.url).status_code, 404)

    def test_posting_the_forecast_flag_to_it_does_not_make_a_forecast(self):
        response = self.client.post(self.url, {**RETENTION, "is_forecast": "on"})

        self.assertEqual(response.status_code, 404)
        saved = self.saved()
        self.assertFalse(saved.is_forecast)
        self.assertEqual(retention(saved), (None, False, False))

    def test_the_other_tabs_are_still_offered(self):
        response = self.client.get(self.tab_url("describe"))

        self.assertContains(response, f'href="{self.tab_url("publishing")}"')
        self.assertContains(response, f'href="{self.tab_url("area-statistics")}"')


class ForecastRetentionAccessTests(_Forecast):
    def test_a_member_who_may_not_change_collections_is_refused(self):
        sign_in_member(self.client, "view_collection")

        for response in (self.client.get(self.url), self.client.post(self.url, RETENTION)):
            self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)
        self.assertEqual(retention(self.saved()), (None, False, False))

    def test_a_member_who_may_change_collections_saves(self):
        sign_in_member(self.client, "change_collection")

        self.client.post(self.url, RETENTION)

        self.assertEqual(retention(self.saved()), (240, True, True))

    def test_a_member_of_another_organisation_does_not_find_it(self):
        dial_org(self.client, "other-org")
        sign_in_member(self.client, "change_collection", slug="other-org")

        self.assertEqual(self.client.get(self.url).status_code, 404)
        self.assertEqual(self.client.post(self.url, RETENTION).status_code, 404)
        self.assertEqual(retention(self.saved()), (None, False, False))

    def test_the_instance_admin_does_not_find_another_organisations_collection_here(self):
        theirs = make_org_tree(make_organisation("other-org"))["collection"]
        Collection.objects.filter(pk=theirs.pk).update(is_forecast=True)

        self.assertEqual(self.client.get(self.tab_url("forecast-retention", theirs)).status_code, 404)

    def test_a_save_appears_in_the_collection_pages_history_with_who_made_it(self):
        sign_in_member(self.client, "change_collection", username="amina")
        self.client.post(self.url, RETENTION)

        rows = self.client.get(self.page_url).context["history"].rows

        self.assertEqual([(row.actor, row.summary) for row in rows], [("amina", "Forecast retention settings saved")])
