"""A Collection's Area statistics tab (ADR 0059, ADR 0065): when they are computed, and at which boundary levels."""

from django.urls import reverse

from georiva.core.models import Collection
from georiva.core.testing import sign_in_member
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation

from .test_collection_settings import _Settings

ARRIVAL = {"boundary_stats_timing": "on_arrival"}
OFF = {"boundary_stats_timing": "off"}
ON_VIEW = {"boundary_stats_timing": "on_view"}


class AreaStatisticsTabTests(_Settings):
    def setUp(self):
        super().setUp()
        self.url = self.tab_url("area-statistics")

    def test_the_strip_offers_it(self):
        response = self.client.get(self.tab_url("describe"))

        self.assertContains(response, f'href="{self.url}"')
        self.assertContains(response, "Area statistics")

    def test_it_shows_the_levels_now_chosen(self):
        response = self.client.get(self.url)

        self.assertEqual(response.context["form"]["boundary_stats_levels"].value(), [1, 2])

    def test_it_saves_the_levels(self):
        response = self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["2", "3"]})

        self.assertRedirects(response, self.page_url)
        self.assertEqual(self.saved().boundary_stats_levels, [2, 3])

    def test_a_new_collection_is_off(self):
        response = self.client.get(self.url)

        self.assertEqual(response.context["form"]["boundary_stats_timing"].value(), "off")

    def test_it_saves_when_they_are_computed(self):
        self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["1"]})
        self.assertEqual(self.saved().boundary_stats_timing, "on_arrival")

        self.client.post(self.url, {**OFF, "boundary_stats_levels": ["1"]})
        self.assertEqual(self.saved().boundary_stats_timing, "off")

    def test_on_view_is_offered_and_needs_a_level_too(self):
        self.assertContains(self.client.get(self.url), "<dt>When someone views it</dt>", html=True)

        refused = self.client.post(self.url, ON_VIEW)
        self.assertContains(refused, "Tick at least one boundary level")

        self.client.post(self.url, {**ON_VIEW, "boundary_stats_levels": ["2"]})
        self.assertEqual(self.saved().boundary_stats_timing, "on_view")

    def test_switching_to_as_data_arrives_records_when_and_saving_again_does_not_move_it(self):
        self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["1"]})
        since = self.saved().boundary_stats_on_arrival_since
        self.assertIsNotNone(since)

        self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["1", "2"]})
        self.assertEqual(self.saved().boundary_stats_on_arrival_since, since)

        self.client.post(self.url, {**OFF, "boundary_stats_levels": ["1"]})
        self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["1"]})
        self.assertGreater(self.saved().boundary_stats_on_arrival_since, since)

    def test_as_data_arrives_with_no_level_is_refused_with_a_message(self):
        response = self.client.post(self.url, ARRIVAL)

        self.assertContains(response, "Tick at least one boundary level")
        self.assertEqual(self.saved().boundary_stats_timing, "off")
        self.assertEqual(self.saved().boundary_stats_levels, [1, 2])

    def test_off_needs_no_level(self):
        response = self.client.post(self.url, OFF)

        self.assertRedirects(response, self.page_url)
        self.assertEqual(self.saved().boundary_stats_levels, [])

    def test_a_post_that_does_not_say_when_is_refused(self):
        response = self.client.post(self.url, {"boundary_stats_levels": ["3"]})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.saved().boundary_stats_levels, [1, 2])

    def test_each_choice_is_explained(self):
        response = self.client.get(self.url)

        self.assertContains(response, "<dt>Off</dt>", html=True)
        self.assertContains(response, "<dt>As data arrives</dt>", html=True)

    def test_a_level_that_does_not_exist_is_refused(self):
        response = self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["1", "9"]})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.saved().boundary_stats_levels, [1, 2])

    def test_it_says_what_was_saved(self):
        response = self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["1"]}, follow=True)

        self.assertContains(response, f"Area statistics settings of {self.collection.name} saved.")

    def test_it_returns_to_where_it_was_launched_from(self):
        launched_from = reverse("catalog:index")

        response = self.client.post(self.url + f"?next={launched_from}", {**ARRIVAL, "boundary_stats_levels": ["1"]})

        self.assertRedirects(response, launched_from)

    def test_it_changes_nothing_but_its_own_field(self):
        before = Collection.objects.get(pk=self.collection.pk)

        self.client.post(
            self.url,
            {
                **ARRIVAL,
                "boundary_stats_levels": ["3"],
                # Other tabs' fields, and fields with no form at all.
                "name": "Renamed",
                "visibility": "internal",
                "slug": "moved",
                "is_forecast": "on",
                "forecast_horizon_hours": "240",
                "retain_past_forecasts": "on",
                "retain_latest_run_only": "on",
            },
        )

        saved = self.saved()
        self.assertEqual(saved.boundary_stats_levels, [3])
        for field in (
            "name",
            "visibility",
            "is_active",
            "slug",
            "is_forecast",
            "forecast_horizon_hours",
            "retain_past_forecasts",
            "retain_latest_run_only",
        ):
            self.assertEqual(getattr(saved, field), getattr(before, field), field)
        self.assertFalse(saved.is_forecast)

    def test_a_member_who_may_not_change_collections_is_refused(self):
        sign_in_member(self.client, "view_collection")

        for response in (
            self.client.get(self.url),
            self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["3"]}),
        ):
            self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)
        self.assertEqual(self.saved().boundary_stats_levels, [1, 2])

    def test_a_member_who_may_change_collections_saves(self):
        sign_in_member(self.client, "change_collection")

        self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["3"]})

        self.assertEqual(self.saved().boundary_stats_levels, [3])

    def test_a_member_of_another_organisation_does_not_find_it(self):
        dial_org(self.client, "other-org")
        sign_in_member(self.client, "change_collection", slug="other-org")

        self.assertEqual(self.client.get(self.url).status_code, 404)
        self.assertEqual(self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["3"]}).status_code, 404)
        self.assertEqual(self.saved().boundary_stats_levels, [1, 2])

    def test_the_instance_admin_does_not_find_another_organisations_collection_here(self):
        theirs = make_org_tree(make_organisation("other-org"))["collection"]

        self.assertEqual(self.client.get(self.tab_url("area-statistics", theirs)).status_code, 404)

    def test_a_save_appears_in_the_collection_pages_history_with_who_made_it(self):
        sign_in_member(self.client, "change_collection", username="amina")
        self.client.post(self.url, {**ARRIVAL, "boundary_stats_levels": ["3"]})

        rows = self.client.get(self.page_url).context["history"].rows

        self.assertEqual([(row.actor, row.summary) for row in rows], [("amina", "Area statistics settings saved")])
