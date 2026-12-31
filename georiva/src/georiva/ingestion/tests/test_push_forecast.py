"""
A push feed says whether its data is a forecast, and its collections hold that
answer. Whether forecasts are kept once their time has passed is asked in the
wizard; afterwards each collection's Forecast retention tab changes it (ADR 0059).
The wizard proposes "forecast" from the sample (#851).
"""

import json
from io import BytesIO
from unittest.mock import MagicMock, patch

import numpy as np
import xarray as xr
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.core.testing import sign_in_member
from georiva.ingestion.models import PushFeed
from georiva.organisations.testing import dial_org, make_organisation, org_host

from .test_upload_wizard import (
    PROVISION_URL,
    SESSION_KEY,
    STEP3_URL,
    STEP5_URL,
    UPLOAD_SAMPLE_URL,
    _full_session,
    _seed_session,
)

User = get_user_model()


class SignedIn(TestCase):
    def setUp(self):
        self.client.force_login(User.objects.create_superuser("op", "op@test.com", "pw"))
        dial_org(self.client)


class TheSampleProposesForecastTests(SignedIn):
    def sample(self, name="20250115.grib2", evidence=""):
        plugin = MagicMock()
        plugin.list_variables.return_value = [{"name": "2t", "long_name": "2m temp", "units": "K"}]
        plugin.open_variable.return_value.__enter__.return_value.data = xr.DataArray(
            np.array([[1.0, 2.0]]), dims=("y", "x")
        )
        plugin.forecast_evidence.return_value = evidence
        upload = BytesIO(b"fake")
        upload.name = name
        with patch("georiva.ingestion.upload_wizard_views.format_registry") as registry:
            registry.get_for_file.return_value = plugin
            return self.client.post(UPLOAD_SAMPLE_URL, {"sample_file": upload}).json()["forecast"]

    def test_a_sample_with_nothing_to_say_proposes_nothing(self):
        self.assertEqual(self.sample(), {"reasons": [], "run_in_filename": False})

    def test_a_run_time_in_the_file_name_proposes_a_forecast(self):
        forecast = self.sample(name="GR--20250115T0600--gfs.grib2")

        self.assertTrue(forecast["run_in_filename"])
        self.assertEqual(len(forecast["reasons"]), 1)
        self.assertIn("2025-01-15 06:00", forecast["reasons"][0])

    def test_what_the_file_holds_proposes_a_forecast_whatever_its_name(self):
        forecast = self.sample(evidence="Its fields are 6 h ahead of their model run.")

        self.assertEqual(forecast["reasons"], ["Its fields are 6 h ahead of their model run."])
        self.assertFalse(forecast["run_in_filename"])

    def test_both_are_said(self):
        forecast = self.sample(name="GR--20250115T0600--gfs.grib2", evidence="Its fields are 6 h ahead.")

        self.assertEqual(len(forecast["reasons"]), 2)


class Step3AsksWhetherForecastsAreKeptTests(SignedIn):
    def setUp(self):
        super().setUp()
        _seed_session(
            self.client,
            {
                "catalog_mode": "create",
                "new_catalog_name": "WM",
                "new_catalog_slug": "wm",
                "new_catalog_format": "grib2",
                "feed_name": "Surface",
            },
        )

    def post(self, **fields):
        return self.client.post(
            STEP3_URL,
            {
                "sample_filename": "20250115.grib2",
                "variables_json": json.dumps([{"name": "2t", "long_name": "", "units": ""}]),
                "selected_variables_json": json.dumps(["2t"]),
                **fields,
            },
        )

    def test_forecasts_are_kept_unless_the_operator_says_otherwise(self):
        page = self.client.get(STEP3_URL)

        self.assertTrue(page.context["prefill_retain_past_forecasts"])
        self.assertContains(page, 'name="retain_past_forecasts"')

    def test_kept_is_saved(self):
        self.post(is_forecast="1", retain_past_forecasts="1")

        self.assertTrue(self.client.session[SESSION_KEY]["retain_past_forecasts"])

    def test_not_kept_is_saved(self):
        self.post(is_forecast="1")

        self.assertFalse(self.client.session[SESSION_KEY]["retain_past_forecasts"])

    def test_a_forecasts_files_per_run_are_saved(self):
        self.post(is_forecast="1", files_per_run="4")

        self.assertEqual(self.client.session[SESSION_KEY]["files_per_run"], 4)
        self.assertContains(self.client.get(STEP3_URL), 'name="files_per_run"')

    def test_a_forecasts_files_per_run_must_be_a_count(self):
        for count in ("0", "some"):
            with self.subTest(count):
                self.assertContains(self.post(is_forecast="1", files_per_run=count), "Files per run must be")

    def test_what_is_no_forecast_has_no_runs_to_count_the_files_of(self):
        for count in ("4", "0", "some"):
            with self.subTest(count):
                self.assertEqual(self.post(files_per_run=count).status_code, 302)
                self.assertEqual(self.client.session[SESSION_KEY]["files_per_run"], 1)

    def test_the_review_says_both(self):
        _seed_session(self.client, {**_full_session(), "is_forecast": True, "retain_past_forecasts": False})

        page = self.client.get(STEP5_URL)

        self.assertContains(page, "Past forecasts")
        self.assertContains(page, "Deleted once their time has passed")


class ProvisionMarksTheCollectionsTests(TestCase):
    def setUp(self):
        self.client.force_login(User.objects.create_superuser("op", "op@test.com", "pw"))
        dial_org(self.client)
        make_organisation()
        self.client.defaults["HTTP_HOST"] = org_host()

    def provision(self, **answers):
        _seed_session(self.client, {**_full_session(), **answers})
        self.client.post(PROVISION_URL)
        return Collection.objects.get(slug="weather-models-collection-1")

    def test_a_forecast_feeds_collections_are_forecasts_kept(self):
        collection = self.provision(is_forecast=True, retain_past_forecasts=True)

        self.assertTrue(PushFeed.objects.get().is_forecast)
        self.assertEqual((collection.is_forecast, collection.retain_past_forecasts), (True, True))

    def test_not_kept_is_what_the_operator_said(self):
        collection = self.provision(is_forecast=True, retain_past_forecasts=False)

        self.assertEqual((collection.is_forecast, collection.retain_past_forecasts), (True, False))

    def test_an_observation_feeds_collections_are_not_forecasts(self):
        self.assertFalse(self.provision(is_forecast=False).is_forecast)

    def test_a_session_from_before_the_question_keeps_forecasts(self):
        session = {**_full_session(), "is_forecast": True}
        session.pop("retain_past_forecasts", None)

        self.assertTrue(self.provision(**session).retain_past_forecasts)


class _FeedOfTwoCollections(SignedIn):
    def setUp(self):
        super().setUp()
        kelvin = Unit.objects.get_or_create(symbol="K", defaults={"name": "Kelvin"})[0]
        catalog = Catalog.objects.create(organisation=make_organisation(), name="Cat", slug="cat", file_format="grib2")
        self.surface = Collection.objects.create(catalog=catalog, name="Surface", slug="surface")
        self.upper = Collection.objects.create(catalog=catalog, name="Upper", slug="upper")
        self.feed = PushFeed.objects.create(catalog=catalog, name="Models", valid_time_format="YYYYMMDD")
        self.variable = Variable.objects.create(
            collection=self.surface,
            name="2m temperature",
            slug="2t",
            source_unit=kelvin,
            unit=kelvin,
            value_min=250,
            value_max=320,
        )
        self.url = f"/admin/push-feeds/{self.feed.pk}/edit/"

    def post(self, **fields):
        row = {
            "key": str(self.variable.pk),
            "long_name": "2m temperature",
            "unit_id": self.variable.unit_id,
            "value_min": 250,
            "value_max": 320,
        }
        data = {
            "name": "Models",
            "valid_time_format": "YYYYMMDD",
            "files_per_run": 1,
            "variables_json": json.dumps([row]),
        }
        return self.client.post(self.url, {**data, **fields})

    def flags(self):
        return sorted(
            Collection.objects.filter(pk__in=[self.surface.pk, self.upper.pk]).values_list(
                "slug", "is_forecast", "retain_past_forecasts"
            )
        )


class TheForecastFlagIsFixedOnceTheFeedExistsTests(_FeedOfTwoCollections):
    """Whether a feed is a forecast is said when it is made, by the New Push
    Feed Wizard, and read on its page: the edit form does not hold it (ADR 0059)."""

    def make_forecast(self):
        self.feed.is_forecast = True
        self.feed.save()
        Collection.objects.filter(pk=self.upper.pk).update(retain_past_forecasts=False)

    def test_the_form_does_not_ask(self):
        response = self.client.get(self.url)

        self.assertNotIn("is_forecast", response.context["form"].fields)
        self.assertNotContains(response, 'name="is_forecast"')

    def test_the_page_says_which_it_is(self):
        # On its File format step, fixed (ADR 0061 §5).
        url = reverse("push_feed_file_format", args=[self.feed.pk])
        self.assertContains(self.client.get(url), '<span id="feed-is-forecast">No</span>', html=True)

        self.make_forecast()

        self.assertContains(self.client.get(url), '<span id="feed-is-forecast">Yes</span>', html=True)

    def test_posted_ticked_it_makes_nothing_a_forecast(self):
        self.assertEqual(self.post(is_forecast="on", name="Renamed").status_code, 302)

        self.feed.refresh_from_db()
        self.assertEqual((self.feed.name, self.feed.is_forecast), ("Renamed", False))
        self.assertEqual(self.flags(), [("surface", False, False), ("upper", False, False)])

    def test_posted_unticked_a_forecast_stays_one(self):
        self.make_forecast()

        self.assertEqual(self.post(name="Renamed").status_code, 302)

        self.feed.refresh_from_db()
        self.assertEqual((self.feed.name, self.feed.is_forecast), ("Renamed", True))
        self.assertEqual(self.flags(), [("surface", True, True), ("upper", True, False)])


class KeepingPastForecastsIsTheCollectionsTests(_FeedOfTwoCollections):
    """Whether past forecasts are kept is set per Collection, on its Forecast
    retention tab (ADR 0059): the push feed form neither asks nor answers."""

    def setUp(self):
        super().setUp()
        self.feed.is_forecast = True
        self.feed.save()
        Collection.objects.filter(pk=self.upper.pk).update(retain_past_forecasts=False)

    def kept(self):
        return dict(
            Collection.objects.filter(pk__in=[self.surface.pk, self.upper.pk]).values_list(
                "slug", "retain_past_forecasts"
            )
        )

    def retention_tab(self, collection):
        """Its Forecast retention tab, under the feed (ADR 0061 §2)."""
        return reverse(
            "feed_settings_collection_tab",
            kwargs={
                "kind": "push",
                "feed_pk": self.feed.pk,
                "collection_pk": collection.pk,
                "tab": "forecast-retention",
            },
        )

    def test_the_form_does_not_ask(self):
        response = self.client.get(self.url)

        self.assertNotIn("retain_past_forecasts", response.context["form"].fields)
        self.assertNotContains(response, 'name="retain_past_forecasts"')

    def test_posted_ticked_it_changes_no_collection(self):
        self.assertEqual(self.post(is_forecast="on", retain_past_forecasts="on").status_code, 302)

        self.assertEqual(self.kept(), {"surface": True, "upper": False})

    def test_posted_unticked_it_changes_no_collection(self):
        self.assertEqual(self.post(is_forecast="on").status_code, 302)

        self.assertEqual(self.kept(), {"surface": True, "upper": False})

    def test_each_collection_has_its_retention_tab_under_the_feed(self):
        for collection, kept in ((self.surface, True), (self.upper, False)):
            response = self.client.get(self.retention_tab(collection))
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.context["form"]["retain_past_forecasts"].value(), kept)

    def test_the_tab_is_where_it_is_changed(self):
        response = self.client.post(self.retention_tab(self.upper), {"retain_past_forecasts": "on"})

        self.assertRedirects(response, self.retention_tab(self.upper), fetch_redirect_response=False)
        self.assertEqual(self.kept(), {"surface": True, "upper": True})

    def test_a_collection_that_is_not_a_forecast_has_no_such_tab(self):
        Collection.objects.filter(pk=self.upper.pk).update(is_forecast=False)

        self.assertEqual(self.client.get(self.retention_tab(self.upper)).status_code, 404)

    def test_a_member_who_may_not_change_collections_reads_it(self):
        sign_in_member(self.client, "view_collection")

        response = self.client.get(self.retention_tab(self.surface))

        self.assertContains(response, "You can read these settings but not change them.")


class ASaveNobodyAskedNeverStartsDeletingTests(TestCase):
    """A feed saved outside the wizard and the edit form — a sender's delivery,
    the overdue clock — says nothing of keeping past forecasts (#851)."""

    def setUp(self):
        catalog = Catalog.objects.create(organisation=make_organisation(), name="Cat", slug="cat", file_format="grib2")
        self.collection = Collection.objects.create(catalog=catalog, name="Surface", slug="surface")
        self.feed = PushFeed.objects.create(catalog=catalog, name="Models", valid_time_format="YYYYMMDD")

    def flags(self):
        self.collection.refresh_from_db()
        return self.collection.is_forecast, self.collection.retain_past_forecasts

    def test_a_collection_made_a_forecast_by_a_plain_save_keeps_its_past(self):
        self.feed.is_forecast = True
        self.feed.save()

        self.assertEqual(self.flags(), (True, True))

    def test_an_answer_given_is_what_it_gets(self):
        self.feed.is_forecast = True
        self.feed.save()
        self.feed.mark_collections(retain_past_forecasts=False)

        self.assertEqual(self.flags(), (True, False))

    def test_a_collection_already_a_forecast_keeps_its_own_choice(self):
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=True, retain_past_forecasts=False)
        self.feed.is_forecast = True

        self.feed.save()

        self.assertEqual(self.flags(), (True, False))


class ADerivedProductsOutputIsNotTheFeedsTests(TestCase):
    """A product's output goes in the catalog of its first input (ADR 0066 §14), which may be a push
    feed's. Whether it is a forecast is the product's run mode's to say, not the feed's."""

    def output(self, *, feed_is_forecast, **fields):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Models", slug="models", file_format="grib2"
        )
        self.feed = PushFeed.objects.create(
            catalog=catalog, name="Models", valid_time_format="YYYYMMDD", is_forecast=feed_is_forecast
        )
        return Collection.objects.create(
            catalog=catalog, name="Output", slug="output", derived_by="product:1", **fields
        )

    def flags(self, collection):
        collection.refresh_from_db()
        return collection.is_forecast, collection.retain_past_forecasts

    def test_a_climatology_in_a_forecast_feeds_catalog_stays_no_forecast(self):
        output = self.output(feed_is_forecast=True)
        self.feed.save()
        self.assertEqual(self.flags(output), (False, False))

    def test_a_forecast_product_in_another_feeds_catalog_stays_a_forecast(self):
        output = self.output(feed_is_forecast=False, is_forecast=True)
        self.feed.save()
        self.assertEqual(self.flags(output), (True, False))

    def test_the_feeds_answer_on_its_past_forecasts_is_not_the_outputs(self):
        output = self.output(feed_is_forecast=True, is_forecast=True, retain_past_forecasts=True)
        self.feed.mark_collections(retain_past_forecasts=False)
        self.assertEqual(self.flags(output), (True, True))

    def test_a_new_collection_does_not_take_its_retention_from_an_output(self):
        from georiva.ingestion.add_from_sample import _new_collection_fields

        self.output(feed_is_forecast=True)  # Keeps no past forecasts, as every output starts.
        self.assertTrue(_new_collection_fields(self.feed)["retain_past_forecasts"])
