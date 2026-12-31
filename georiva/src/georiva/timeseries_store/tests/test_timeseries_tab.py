"""A Collection's timeseries route is chosen on its Timeseries settings tab (ADR 0059, ADR 0058).

Driven through the admin as a data manager would: the tab's own address, its
own short form, its own Save. The store holds one closed run over the tests'
10 × 10 grid, so the grid is known.
"""

import re
from datetime import UTC, datetime
from unittest import mock

from django.contrib.auth import get_user_model
from django.contrib.messages import get_messages
from django.test import TestCase
from django.urls import reverse

from georiva.analysis.timeseries.tests import ORG, at
from georiva.core.models import Collection
from georiva.core.testing import sign_in_member
from georiva.core.views.collection_settings import TimeseriesTab
from georiva.core.views.feed_settings import collection_url
from georiva.ingestion.models import PushFeed
from georiva.organisations.testing import dial_org
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import sweep_timeseries_stores

from .support import FullZarrCollectionMixin

User = get_user_model()

RUN = at(1, 0)
DIRECT, FULL_ZARR = Collection.TimeseriesRoute.DIRECT, Collection.TimeseriesRoute.FULL_ZARR


class _TimeseriesTab(FullZarrCollectionMixin, TestCase):
    """A forecast Collection on Full Zarr whose store holds one closed run."""

    def setUp(self):
        super().setUp()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0, at(1, 12): 30.0})
        self.close_run(RUN)
        self.dispatched.clear()
        self.user = User.objects.create_superuser("manager", "m@x.com", "pw")
        self.client.force_login(self.user)
        self.tab_url = reverse("collection_settings", args=[self.collection.pk, "timeseries"])
        self.page_url = reverse("collection_items_list", args=[self.collection.pk])

    def post(self, *, route=FULL_ZARR, tile_height="", tile_width="", period="", **other):
        with self.captureOnCommitCallbacks(execute=True):
            return self.client.post(
                self.tab_url,
                {
                    "timeseries_route": route,
                    "timeseries_tile_height": tile_height,
                    "timeseries_tile_width": tile_width,
                    "timeseries_chunk_period": period,
                    **other,
                },
            )

    def saved(self):
        self.collection.refresh_from_db()
        return self.collection


class TheTabTests(_TimeseriesTab):
    def test_it_is_on_the_collections_strip(self):
        response = self.client.get(reverse("collection_settings", args=[self.collection.pk, "describe"]))

        self.assertContains(response, f'href="{self.tab_url}"')

    def test_it_saves_the_route_and_the_chunk_overrides(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_route=DIRECT)

        response = self.post(route=FULL_ZARR, tile_height=10, tile_width=10)

        self.assertRedirects(response, self.page_url, fetch_redirect_response=False)
        saved = self.saved()
        self.assertEqual(saved.timeseries_route, FULL_ZARR)
        self.assertEqual((saved.timeseries_tile_height, saved.timeseries_tile_width), (10, 10))

    def test_it_says_what_was_saved(self):
        with self.captureOnCommitCallbacks(execute=True):
            response = self.client.post(self.tab_url, {"timeseries_route": FULL_ZARR}, follow=True)

        self.assertContains(response, "Timeseries settings of Surface saved.")

    def test_it_changes_nothing_but_its_own_fields(self):
        Collection.objects.filter(pk=self.collection.pk).update(time_resolution="hourly")
        before = Collection.objects.get(pk=self.collection.pk)

        self.post(
            tile_height=10,
            tile_width=10,
            # Another tab's fields, and fields with no form at all.
            name="Renamed",
            visibility="internal",
            is_active="",
            slug="moved",
            crs="EPSG:3857",
            is_forecast="",
            time_resolution="daily",
        )

        saved = self.saved()
        self.assertEqual(saved.timeseries_tile_height, 10)
        for field in ("name", "visibility", "is_active", "slug", "crs", "is_forecast", "time_resolution"):
            self.assertEqual(getattr(saved, field), getattr(before, field), field)

    def test_it_explains_each_route(self):
        response = self.client.get(self.tab_url)

        self.assertContains(response, "read from each file in the requested window")
        self.assertContains(response, "also keeps a timeseries store")


class ChunkOverrideTests(_TimeseriesTab):
    def disclosure(self):
        """The opening tag of the disclosure the chunk overrides sit behind, and what it holds."""
        html = self.client.get(self.tab_url).content.decode()
        opening = re.search(r"<details[^>]*>", html)
        self.assertIsNotNone(opening, "The tab has no disclosure.")
        return opening.group(0), html[opening.end() : html.index("</details>")]

    def errors(self, response) -> dict:
        self.assertEqual(response.status_code, 200)
        return {name: " ".join(messages) for name, messages in response.context["form"].errors.items()}

    def test_the_overrides_are_collapsed_until_asked_for(self):
        opening, held = self.disclosure()

        self.assertNotIn("open", opening.rstrip(">").split())
        for name in ("timeseries_tile_height", "timeseries_tile_width"):
            self.assertIn(f'name="{name}"', held)
        # One of forecast runs has no period to choose: its chunk spans a run.
        self.assertNotIn('name="timeseries_chunk_period"', held)
        self.assertNotIn('name="timeseries_route"', held)

    def test_an_override_in_force_is_not_hidden(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_tile_height=10, timeseries_tile_width=10)

        opening, _ = self.disclosure()

        self.assertIn("open", opening.rstrip(">").split())

    def test_a_refused_override_is_shown_with_its_reason(self):
        response = self.post(tile_height=11, tile_width=5)

        self.assertIn("larger than the grid (10 × 10)", self.errors(response)["timeseries_tile_height"])
        self.assertContains(response, "larger than the grid (10 × 10)")
        self.assertRegex(response.content.decode(), r"<details[^>]*\bopen\b[^>]*>")
        self.assertIsNone(self.saved().timeseries_tile_height)

    def test_the_overrides_are_blank_and_optional_by_default(self):
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=False)
        form = self.client.get(self.tab_url).context["form"]

        for name in ("timeseries_tile_height", "timeseries_tile_width", "timeseries_chunk_period"):
            with self.subTest(name=name):
                self.assertFalse(form.fields[name].required)
                self.assertIn(form[name].value(), (None, ""))

    def test_an_empty_tile_is_refused(self):
        errors = self.errors(self.post(tile_height=0, tile_width=5))

        self.assertIn("at least one cell", errors["timeseries_tile_height"])

    def test_a_tile_needs_both_its_sides(self):
        errors = self.errors(self.post(tile_height=5))

        self.assertIn("both", errors["timeseries_tile_width"])

    def test_a_period_the_cadence_cannot_be_stored_by_is_refused(self):
        Collection.objects.filter(pk=self.collection.pk).update(
            is_forecast=False, time_resolution=Collection.TimeResolution.MONTHLY
        )

        errors = self.errors(self.post(period="day"))

        self.assertIn("cannot be stored by day", errors["timeseries_chunk_period"])

    def test_a_forecast_collection_has_no_period_to_override(self):
        self.assertNotIn("timeseries_chunk_period", self.client.get(self.tab_url).context["form"].fields)

        self.post(period="month")

        self.assertEqual(self.saved().timeseries_chunk_period, "")

    def test_the_overrides_are_shown_for_full_zarr_alone(self):
        opening, _ = self.disclosure()

        self.assertIn('data-w-rules-target="show"', opening)
        self.assertIn("&quot;timeseries_route&quot;: [&quot;full_zarr&quot;]", opening)

    def test_a_faulty_override_does_not_stop_a_switch_to_direct(self):
        """Hidden then, it could not be mended."""
        response = self.post(route=DIRECT, tile_height=11, tile_width="wide")

        self.assertEqual(response.status_code, 302)
        self.assertEqual(self.saved().timeseries_route, DIRECT)

    def test_a_switch_to_direct_keeps_the_overrides(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_tile_height=10, timeseries_tile_width=10)

        self.post(route=DIRECT, tile_height=10, tile_width=10)

        self.assertEqual((self.saved().timeseries_tile_height, self.saved().timeseries_tile_width), (10, 10))

    def test_an_accepted_override_far_from_the_target_saves_with_a_warning(self):
        response = self.post(tile_height=5, tile_width=4)

        self.assertRedirects(response, self.page_url, fetch_redirect_response=False)
        saved = self.saved()
        self.assertEqual((saved.timeseries_tile_height, saved.timeseries_tile_width), (5, 4))
        warnings = [str(m) for m in get_messages(response.wsgi_request) if m.level_tag == "warning"]
        self.assertEqual(len(warnings), 1, warnings)
        self.assertIn("far from the 4–8 MB", warnings[0])

    def test_the_warning_is_shown_where_the_save_returns_to(self):
        with self.captureOnCommitCallbacks(execute=True):
            response = self.client.post(
                self.tab_url,
                {"timeseries_route": FULL_ZARR, "timeseries_tile_height": 5, "timeseries_tile_width": 4},
                follow=True,
            )

        self.assertContains(response, "far from the 4–8 MB")

    def test_a_save_without_an_override_warns_of_nothing(self):
        response = self.post()

        self.assertEqual([m for m in get_messages(response.wsgi_request) if m.level_tag == "warning"], [])


class TimeResolutionTests(FullZarrCollectionMixin, TestCase):
    """A blank time resolution is set once here; one set already is shown, never changed (#1081, ADR 0059 §4)."""

    def setUp(self):
        super().setUp()
        Collection.objects.filter(pk=self.collection.pk).update(
            is_forecast=False, time_resolution="", timeseries_route=FULL_ZARR
        )
        self.add_step(at(1, 0), 10.0)
        self.client.force_login(User.objects.create_superuser("manager", "m@x.com", "pw"))
        self.tab_url = reverse("collection_settings", args=[self.collection.pk, "timeseries"])

    def post(self, resolution, *, url=None):
        with self.captureOnCommitCallbacks(execute=True):
            return self.client.post(url or self.tab_url, {"timeseries_route": FULL_ZARR, "time_resolution": resolution})

    def resolution(self):
        self.collection.refresh_from_db()
        return self.collection.time_resolution

    def sweep(self, now):
        with mock.patch("django.utils.timezone.now", return_value=now):
            sweep_timeseries_stores.apply(throw=True)
        return TimeseriesStore.objects.get(collection=self.collection)

    def test_a_blank_one_is_set_and_the_store_blocked_for_it_is_built(self):
        after = datetime(2027, 2, 1, tzinfo=UTC)
        blocked = self.sweep(after)
        self.assertEqual(blocked.status, TimeseriesStore.Status.BLOCKED)
        self.assertIn("Timeseries tab", blocked.blocked_because)

        self.post("daily")

        self.assertEqual(self.resolution(), "daily")
        store = self.sweep(after)
        self.assertEqual((store.status, store.period), (TimeseriesStore.Status.READY, "year"))
        self.assertEqual(len(store.committed_periods), 1)

    def test_a_blank_one_is_said_to_block_the_store_before_there_is_one(self):
        blocked = "This collection has no time resolution"

        self.assertContains(self.client.get(self.tab_url), blocked)
        dial_org(self.client, ORG)
        page = self.client.get(reverse("collection_items_list", args=[self.collection.pk]))
        self.assertContains(page, blocked)
        self.assertNotContains(page, "No period has been written yet")

        self.post("daily")
        self.assertNotContains(self.client.get(self.tab_url), blocked)

    def test_it_may_be_left_blank(self):
        self.post("")

        self.assertEqual(self.resolution(), "")
        self.assertContains(self.client.get(self.tab_url), 'name="time_resolution"')

    def test_one_that_is_not_a_choice_is_refused(self):
        response = self.post("fortnightly")

        self.assertIn("time_resolution", response.context["form"].errors)
        self.assertEqual(self.resolution(), "")

    def test_one_set_already_is_shown_and_never_changed(self):
        self.post("daily")

        page = self.client.get(self.tab_url)
        self.assertNotContains(page, 'name="time_resolution"')
        self.assertContains(page, "Daily")
        self.post("monthly")

        self.assertEqual(self.resolution(), "daily")

    def test_one_set_since_the_page_was_opened_is_kept(self):
        """Two managers save at once: both saves found it blank, and the first is kept."""
        save = TimeseriesTab.save

        def beaten(tab, request, form):
            Collection.objects.filter(pk=self.collection.pk).update(time_resolution="daily")
            return save(tab, request, form)

        with mock.patch.object(TimeseriesTab, "save", beaten):
            self.post("monthly")

        self.assertEqual(self.resolution(), "daily")

    def test_it_is_set_from_the_feeds_settings_too(self):
        feed = PushFeed.objects.create(catalog=self.collection.catalog, name="Gauges", valid_time_format="CONTENT")
        url = collection_url(feed, self.collection, "timeseries")

        self.assertContains(self.client.get(url), 'name="time_resolution"')
        self.post("daily", url=url)

        self.assertEqual(self.resolution(), "daily")


class SwitchingRouteTests(_TimeseriesTab):
    def confirm_url(self):
        return reverse("timeseries_store_discard", args=[self.collection.pk])

    def test_switching_to_direct_with_a_kept_store_asks_to_delete_it(self):
        response = self.post(route=DIRECT)

        self.assertRedirects(response, self.confirm_url(), fetch_redirect_response=False)
        self.assertEqual(self.saved().timeseries_route, DIRECT)
        self.assertTrue(TimeseriesStore.objects.filter(collection=self.collection).exists())

    def test_the_question_it_lands_on_names_the_store(self):
        with self.captureOnCommitCallbacks(execute=True):
            response = self.client.post(self.tab_url, {"timeseries_route": DIRECT}, follow=True)

        self.assertContains(response, "Delete the timeseries store of Surface?")

    def test_switching_to_direct_with_no_store_returns_normally(self):
        TimeseriesStore.objects.filter(collection=self.collection).delete()

        response = self.post(route=DIRECT)

        self.assertRedirects(response, self.page_url, fetch_redirect_response=False)
        self.assertEqual(self.saved().timeseries_route, DIRECT)

    def test_saving_direct_again_does_not_ask(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_route=DIRECT)

        response = self.post(route=DIRECT)

        self.assertRedirects(response, self.page_url, fetch_redirect_response=False)

    def test_saving_without_switching_returns_normally_and_starts_nothing(self):
        response = self.post(route=FULL_ZARR)

        self.assertRedirects(response, self.page_url, fetch_redirect_response=False)
        self.assertEqual(self.dispatched, [])

    def test_switching_to_full_zarr_starts_the_backfill(self):
        TimeseriesStore.objects.filter(collection=self.collection).delete()
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_route=DIRECT)

        response = self.post(route=FULL_ZARR)

        self.assertRedirects(response, self.page_url, fetch_redirect_response=False)
        store = TimeseriesStore.objects.get(collection=self.collection)
        store_pk, claim = self.dispatched[0]
        self.assertEqual(store_pk, store.pk)
        self.assertTrue(claim.startswith("backfill"), claim)

    def test_it_returns_to_where_it_was_launched_from(self):
        launched_from = reverse("catalog:index")

        with self.captureOnCommitCallbacks(execute=True):
            response = self.client.post(f"{self.tab_url}?next={launched_from}", {"timeseries_route": FULL_ZARR})

        self.assertRedirects(response, launched_from, fetch_redirect_response=False)


class AccessTests(_TimeseriesTab):
    def test_a_member_who_may_not_change_collections_is_refused(self):
        sign_in_member(self.client, "view_collection", slug=ORG)

        home = reverse("wagtailadmin_home")
        self.assertRedirects(self.client.get(self.tab_url), home, fetch_redirect_response=False)
        self.assertRedirects(self.post(route=DIRECT), home, fetch_redirect_response=False)
        self.assertEqual(self.saved().timeseries_route, FULL_ZARR)

    def test_a_member_who_may_change_collections_saves(self):
        sign_in_member(self.client, "change_collection", slug=ORG)

        self.post(tile_height=10, tile_width=10)

        self.assertEqual(self.saved().timeseries_tile_height, 10)

    def test_a_member_of_another_organisation_does_not_find_it(self):
        dial_org(self.client, "other-org")
        sign_in_member(self.client, "change_collection", slug="other-org")

        self.assertEqual(self.client.get(self.tab_url).status_code, 404)
        self.assertEqual(self.post(route=DIRECT).status_code, 404)
        self.assertEqual(self.saved().timeseries_route, FULL_ZARR)


class HistoryTests(_TimeseriesTab):
    def test_a_save_appears_in_the_collection_pages_history_with_who_made_it(self):
        sign_in_member(self.client, "change_collection", username="amina", slug=ORG)
        self.post(tile_height=10, tile_width=10)

        response = self.client.get(self.page_url)

        saves = [(row.actor, row.summary) for row in response.context["history"].rows if "settings" in row.summary]
        self.assertEqual(saves, [("amina", "Timeseries settings saved")])
