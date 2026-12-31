"""
The Harvest Feed Wizard, from an accepting verdict on a map-shaped Upstream
store to a saved Harvest feed (ADR 0044 §1, §7, §8, §11, §12).

Driven through the wizard's own pages, as an operator signed in to an
organisation's admin. The only fake is the Upstream — here one that is a store.
"""

from datetime import timedelta
from unittest import mock
from urllib.parse import urlsplit

from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Asset, Catalog, Collection, Unit, Variable
from georiva.core.time_statistic import Declared
from georiva.harvest import wizard_views
from georiva.harvest.models import HarvestFeed, UpstreamShape, VariableMapping
from georiva.harvest.testing import FakeUpstream
from georiva.harvest.upstream import StoreField, UpstreamCollection
from georiva.organisations.testing import make_organisation
from georiva.sources.models import FetchRun

from .test_harvest_wizard import WizardMixin, step, wizard_copy

STATIC = "https://stac.upstream.example/catalog.json"
STORE = "https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast-virtual/v0.1.0.icechunk"
STORE_HOST = "dynamical-noaa-gfs.s3.us-west-2.amazonaws.com"
GFS = "s3://noaa-gfs-bdp-pds/"
ECMWF_S3 = "s3://ecmwf-forecasts/"
ECMWF_GS = "gs://ecmwf-open-data/"
WEATHERNEXT = "https://wn.dynamical.org/chunks/"
FORECAST = {"init_time": None, "lead_time": 209, "latitude": 721, "longitude": 1440, "pressure_level": 13}
RUN_STEP_GRID = ("init_time", "lead_time", "latitude", "longitude")
WHOLE_FIELD = (1, 1, 721, 1440)
ABOUT = "Temperature of the air near the ground."
#: The words that are a store's makers' or a cloud's, never an operator's.
JARGON = ("Zarr", "zarr", "Icechunk", "icechunk", "chunk", "codec", "STAC", "S3", "s3://", "gs://", "bucket")


class StoreWizardMixin(WizardMixin):
    """An Upstream like stac.dynamical.org's GFS: plain files, no API, one
    virtual forecast store whose data is the producer's own files."""

    places = (GFS,)

    def setUp(self):
        super().setUp()
        self.upstream = FakeUpstream("noaa-gfs-forecast-virtual", title="NOAA GFS forecast")
        self.upstream.is_api = False
        self.upstream.regions.update({"noaa-gfs-bdp-pds": "us-east-1", "ecmwf-forecasts": "eu-central-1"})
        # Seeded with core, as every unit an operator is offered is.
        self.celsius = Unit.objects.get(symbol="°C")
        self.arrays = {
            "temperature_2m": (
                RUN_STEP_GRID,
                WHOLE_FIELD,
                {"title": "2 metre temperature", "unit": "°C", "description": ABOUT},
            ),
            "wind_u_10m": (RUN_STEP_GRID, WHOLE_FIELD),
            "pressure_level/temperature": (
                ("init_time", "lead_time", "pressure_level", "latitude", "longitude"),
                (1, 1, 1, 721, 1440),
                {"title": "Temperature aloft"},
            ),
            "init_time": (("init_time",), (1024,)),
        }
        self.upstream.field_ranges["temperature_2m"] = (-38.2, 41.7)
        self.store()

    def store(self, href=STORE, dimensions=FORECAST, **kwargs):
        self.upstream.become_store(href, dimensions, self.arrays, chunk_locations=self.places, **kwargs)
        self.upstream.field_places = {path: self.places[0] for path in self.arrays} if self.places else {}

    # The steps, each as an operator takes it.

    def reach_fields(self):
        self.assertRedirects(self.give_address(STATIC), step(2))
        self.assertRedirects(self.pick_collection("noaa-gfs-forecast-virtual"), step(3))
        return self.client.get(step(4))

    def tick(self, *indexes, places=(0,), store=True, **typed):
        """Tick the fields at `indexes` and allow the places at `places`."""
        data = {f"use_{index}": "on" for index in indexes}
        data.update({f"allow_{index}": "on" for index in places})
        if store:
            data["allow_store"] = "on"
        data.update(typed)
        return self.post_page(4, data)

    def choose_temperature(self, places=(0,), **changes):
        """Both halves of step 4: tick the field, then accept what was read of it."""
        typed = {"name_0": "Temperature", "unit_0": self.celsius.pk, "low_0": "-40", "high_0": "50", "about_0": ""}
        typed.update(changes)
        self.tick(0, places=places)
        return self.tick(0, places=places, **typed)

    def save_store(self, **changes):
        data = {"window_start": "", "rolling_window_days": "3", "feed_name": "GFS from dynamical.org"}
        data.update(changes)
        return self.save(new_catalog_name="GFS (remote)", new_catalog_slug="gfs", **data)

    def assert_nothing_saved(self):
        self.assertFalse(HarvestFeed.objects.exists())
        self.assertFalse(Catalog.objects.exists())
        self.assertFalse(Collection.objects.exists())
        self.assertFalse(Variable.objects.exists())


class WizardSetsUpAStoreFeedTests(StoreWizardMixin, TestCase):
    def test_an_operator_with_only_an_address_reaches_a_saved_feed_for_a_store(self):
        self.assertRedirects(self.give_address(STATIC), step(2))
        self.assertRedirects(self.pick_collection("noaa-gfs-forecast-virtual"), step(3))
        verdict = self.client.get(step(3))
        self.assertContains(verdict, "GeoRiva can draw maps from “NOAA GFS forecast”")
        self.assertContains(verdict, "It holds 3 kinds of map.")
        self.assertContains(verdict, "GeoRiva can show 2 of them for now.")
        self.assertContains(verdict, step(4))

        self.assertContains(self.client.get(step(4)), "2 metre temperature")
        self.assertEqual(self.tick(0).status_code, 200)
        self.assertRedirects(self.choose_temperature(), step(5))
        self.assertContains(self.client.get(step(5)), "Temperature")
        response = self.save_store()

        feed = HarvestFeed.objects.get()
        self.assertRedirects(response, f"/admin/data-feeds/{feed.pk}/", fetch_redirect_response=False)
        self.assertEqual(feed.upstream_url, STATIC)
        self.assertEqual(feed.upstream_collection_id, "noaa-gfs-forecast-virtual")
        self.assertEqual((feed.upstream_shape, feed.is_store), (UpstreamShape.STORE, True))
        self.assertEqual(feed.store_href, STORE)
        self.assertEqual(feed.catalog.organisation, self.organisation)
        self.assertEqual(feed.catalog.file_format, Catalog.FileFormat.ZARR)
        collection = feed.collection
        variable = Variable.objects.get(collection=collection)
        self.assertEqual((variable.name, variable.unit, variable.slug), ("Temperature", self.celsius, "temperature_2m"))
        self.assertEqual((variable.value_min, variable.value_max), (-40.0, 50.0))
        self.assertEqual(feed.mapped_variables(collection), {"temperature_2m": variable})

    def test_the_mapping_key_is_the_arrays_full_path_in_the_store(self):
        self.arrays = {"surface/temperature_2m": self.arrays["temperature_2m"]}
        self.store()
        self.upstream.field_places = {}
        self.reach_fields()
        self.choose_temperature()

        self.save_store()

        self.assertEqual(VariableMapping.objects.get().asset_key, "surface/temperature_2m")

    def test_a_forecast_stores_feed_keeps_three_days_of_runs_unless_told_otherwise(self):
        self.reach_fields()
        self.choose_temperature()

        page = self.client.get(step(5))
        self.save_store()

        self.assertEqual(page.context["form"]["rolling_window_days"], "3")
        self.assertContains(page, 'name="rolling_window_days"')
        self.assertNotContains(page, 'name="window_start"')
        feed = HarvestFeed.objects.get()
        self.assertEqual((feed.rolling_window_days, feed.window_start, feed.window_end), (3, None, None))
        start, end = feed.window
        self.assertIsNone(end)
        self.assertAlmostEqual(start, timezone.now() - timedelta(days=3), delta=timedelta(minutes=1))

    def test_a_forecast_stores_collection_is_a_forecast(self):
        self.reach_fields()
        self.choose_temperature()

        self.save_store()

        self.assertTrue(HarvestFeed.objects.get().collection.is_forecast)

    def test_how_many_days_to_keep_is_the_operators_to_say_within_reason(self):
        self.reach_fields()
        self.choose_temperature()

        for days in ("0", "-1", "a week", "", "5000"):
            with self.subTest(days=days):
                self.assertIn("how many days", self.errors(self.save_store(rolling_window_days=days)))
                self.assert_nothing_saved()

        self.save_store(rolling_window_days="10")
        self.assertEqual(HarvestFeed.objects.get().rolling_window_days, 10)

    def test_an_analysis_stores_feed_is_saved_with_the_fixed_window(self):
        self.arrays = {"precipitation": (("time", "latitude", "longitude"), (1, 721, 1440), {"unit": "°C"})}
        self.store(dimensions={"time": None, "latitude": 721, "longitude": 1440})
        self.reach_fields()
        self.choose_temperature()

        page = self.client.get(step(5))
        self.save_store(window_start="2024-01-01", rolling_window_days="9")

        self.assertContains(page, 'name="window_start"')
        self.assertNotContains(page, 'name="rolling_window_days"')
        feed = HarvestFeed.objects.get()
        self.assertTrue(feed.is_store)
        self.assertIsNone(feed.rolling_window_days)
        self.assertEqual(feed.window_start.isoformat(), "2024-01-01T00:00:00+00:00")
        self.assertEqual(feed.window, (feed.window_start, None))

    def test_an_analysis_stores_collection_is_not_a_forecast(self):
        self.arrays = {"precipitation": (("time", "latitude", "longitude"), (1, 721, 1440), {"unit": "°C"})}
        self.store(dimensions={"time": None, "latitude": 721, "longitude": 1440})
        self.reach_fields()
        self.choose_temperature()

        self.save_store(window_start="2024-01-01")

        self.assertFalse(HarvestFeed.objects.get().collection.is_forecast)

    def test_the_first_harvest_starts_as_the_feed_is_saved_and_the_operator_is_told(self):
        self.reach_fields()
        self.choose_temperature()

        response = self.save_store()

        self.run_now.assert_called_once_with()
        page = self.client.get(response.url)
        self.assertContains(page, "is now listing what the data store holds")
        # Titiler draws a Store asset (ADR 0044 §9): nothing is "still being built" (#685).
        self.assertContains(page, "Its maps can be shown as soon as their steps are listed")
        self.assertNotContains(page, "cannot be drawn")

    def test_a_store_feed_looks_for_new_steps_every_hour_unless_told_otherwise(self):
        # A forecast's steps arrive over hours, four runs a day (#685).
        self.reach_fields()
        self.choose_temperature()

        page = self.client.get(step(5))

        self.assertEqual(page.context["form"]["interval_minutes"], 60)
        self.assertIn(60, dict(page.context["cadences"]))
        self.assertLess(min(dict(page.context["cadences"])), 60)
        self.assertContains(page, '<option value="60" selected>')

    def test_a_store_feed_may_look_more_often_than_a_catalog_feed(self):
        self.reach_fields()
        self.choose_temperature()

        self.save_store(interval_minutes="15")

        self.assertEqual(HarvestFeed.objects.get().interval_minutes, 15)

    def test_the_feed_it_saves_harvests(self):
        self.reach_fields()
        self.choose_temperature()
        self.save_store()
        feed = HarvestFeed.objects.get()
        run = timezone.now().replace(minute=0, second=0, microsecond=0) - timedelta(hours=6)
        self.upstream.hold("temperature_2m", run + timedelta(hours=3), run=run)
        self.upstream.hold("wind_u_10m", run, run=run)  # offered, and not chosen

        from georiva.harvest.harvester import harvest

        result = harvest(feed, upstream=self.upstream)

        self.assertEqual((result.indexed, result.rejected), (1, 0))
        self.assertEqual(FetchRun.objects.get().status, FetchRun.Status.COMPLETED)
        asset = Asset.objects.get()
        self.assertEqual((asset.href, asset.store_array), (STORE, "temperature_2m"))
        self.assertEqual((asset.item.reference_time, asset.item.time), (run, run + timedelta(hours=3)))

    def test_the_feed_remembers_the_arrays_the_survey_offered(self):
        self.reach_fields()
        self.choose_temperature()

        self.save_store()

        self.assertEqual(
            HarvestFeed.objects.get().surveyed_assets,
            [{"key": "temperature_2m", "title": "2 metre temperature"}, {"key": "wind_u_10m", "title": ""}],
        )

    def test_no_page_uses_a_word_an_operator_must_look_up(self):
        self.places = (ECMWF_S3, ECMWF_GS)
        self.store()
        # Its data is in the Google place, asked about first; the Amazon one is declined, so the review speaks of it.
        self.upstream.field_places = {"temperature_2m": ECMWF_GS}
        pages = [self.reach_fields(), self.tick(0, places=(0,))]
        self.choose_temperature(places=(0,))
        pages.append(self.client.get(step(5)))

        for number, page in enumerate(pages):
            body = wizard_copy(page)
            for jargon in JARGON:
                self.assertNotIn(jargon, body, f"page {number}")


class WizardOffersAStoresFieldsTests(StoreWizardMixin, TestCase):
    def test_plain_fields_are_offered_and_the_rest_listed_with_why_not(self):
        page = self.reach_fields()

        self.assertEqual([row["path"] for row in page.context["rows"]], ["temperature_2m", "wind_u_10m"])
        self.assertEqual([array["path"] for array in page.context["unoffered"]], ["pressure_level/temperature"])
        self.assertContains(page, "Temperature aloft")
        self.assertContains(page, "It has levels.")
        self.assertNotContains(page, 'name="use_2"')

    def test_a_field_that_is_not_offered_cannot_be_chosen_by_posting_it(self):
        self.reach_fields()

        response = self.tick(2)

        self.assertIn("at least one", self.errors(response))
        self.assertEqual(self.upstream.samples_asked, [])
        self.assertRedirects(self.client.get(step(5)), step(4))

    def test_nothing_is_ticked_until_the_operator_ticks_it(self):
        page = self.reach_fields()

        self.assertFalse(any(row["use"] for row in page.context["rows"]))

    def test_a_store_with_hundreds_of_fields_is_a_list_to_search_not_one_long_form(self):
        self.arrays = {f"field_{n:03d}": (RUN_STEP_GRID, WHOLE_FIELD) for n in range(274)}
        self.store()

        page = self.reach_fields()

        self.assertContains(page, 'id="hwiz-search"')
        self.assertEqual(len(page.context["rows"]), 274)
        self.assertNotContains(page, 'name="unit_')
        self.assertNotContains(page, 'name="low_')

        chosen = self.tick(7, 200)
        self.assertEqual([row["path"] for row in chosen.context["details"]], ["field_007", "field_200"])

    def test_a_chosen_fields_name_unit_description_and_range_are_prefilled(self):
        self.reach_fields()

        page = self.tick(0)

        (row,) = page.context["details"]
        self.assertEqual((row["name"], row["unit_id"]), ("2 metre temperature", self.celsius.pk))
        self.assertEqual(row["about"], ABOUT)
        self.assertEqual((row["low"], row["high"]), (-40.0, 50.0), "from one map that was read, rounded outward")
        self.assertIn("read one map", self.errors(page))
        self.assertRedirects(self.client.get(step(5)), step(4), msg_prefix="shown before it is taken")

    def test_fields_sharing_a_name_are_told_apart_by_more_than_their_key(self):
        # A store with levels names dozens of fields "Temperature" (#685).
        self.arrays = {
            "temperature_2m": (RUN_STEP_GRID, WHOLE_FIELD, {"title": "Temperature"}),
            "temperature_max_2m": (RUN_STEP_GRID, WHOLE_FIELD, {"title": "Temperature"}),
            "wind_u_10m": (RUN_STEP_GRID, WHOLE_FIELD, {"title": "U component of wind"}),
        }
        self.store()

        page = self.reach_fields()

        self.assertEqual(
            [row["label"] for row in page.context["rows"]],
            ["Temperature 2m", "Temperature max 2m", "U component of wind"],
        )
        chosen = self.tick(0, 1)
        self.assertEqual([row["name"] for row in chosen.context["details"]], ["Temperature 2m", "Temperature max 2m"])

    def test_a_wind_components_range_is_the_same_either_side_of_zero(self):
        # Read from one map, U and V would each lean one way: −10…20 and −20…10 (#685).
        self.upstream.field_ranges["wind_u_10m"] = (-8.3, 17.9)
        self.reach_fields()

        (row,) = self.tick(1).context["details"]

        self.assertEqual((row["low"], row["high"]), (-20.0, 20.0))

    def test_the_operator_is_told_reading_a_map_takes_a_while_as_it_starts(self):
        page = self.reach_fields()

        self.assertContains(page, "data-hwiz-reading")
        self.assertContains(page, "can take a minute")

    def test_the_map_read_is_one_of_each_chosen_field_with_which_axis_is_which(self):
        self.reach_fields()

        self.tick(0, 1)

        ((href, fields, places),) = self.upstream.samples_asked
        run_step_grid = ("run", "step", "y", "x")
        self.assertEqual(href, STORE)
        self.assertEqual(fields, [StoreField("temperature_2m", run_step_grid), StoreField("wind_u_10m", run_step_grid)])
        self.assertEqual(places, {GFS: "us-east-1"})

    def test_what_the_operator_types_is_what_is_saved(self):
        self.reach_fields()
        self.choose_temperature(name_0="Air temperature", low_0="-60", high_0="60", about_0="Two metres up.")

        self.save_store()

        variable = Variable.objects.get()
        self.assertEqual((variable.name, variable.description), ("Air temperature", "Two metres up."))
        self.assertEqual((variable.value_min, variable.value_max), (-60.0, 60.0))

    def test_a_chosen_field_needs_a_unit_and_a_range_the_right_way_round(self):
        self.reach_fields()

        for changes, said in (({"unit_0": ""}, "Choose a unit"), ({"low_0": "50", "high_0": "-40"}, "lowest first")):
            with self.subTest(changes=changes):
                response = self.choose_temperature(**changes)

                self.assertIn(said, self.errors(response))
                self.assertRedirects(self.client.get(step(5)), step(4))

    def test_a_field_is_read_once_however_many_times_the_step_is_posted(self):
        self.reach_fields()

        self.choose_temperature()
        self.choose_temperature(unit_0="")

        self.assertEqual(len(self.upstream.samples_asked), 1)

    def test_coming_back_to_the_step_shows_what_was_chosen(self):
        self.reach_fields()
        self.choose_temperature(name_0="Air temperature")

        page = self.client.get(step(4))

        self.assertEqual([row["name"] for row in page.context["details"]], ["Air temperature"])
        self.assertTrue(page.context["places"][0]["allowed"])
        self.assertTrue(page.context["own"]["allowed"])


class WizardStopsAtAReadThatFailsTests(StoreWizardMixin, TestCase):
    def test_a_failed_read_stops_the_step_with_a_message_and_creates_nothing(self):
        self.upstream.field_problems["temperature_2m"] = "it did not answer within 60 seconds"
        self.reach_fields()

        response = self.choose_temperature()

        self.assertEqual(response.status_code, 200)
        self.assertIn("“2 metre temperature” could not be read", self.errors(response))
        self.assertIn("did not answer within 60 seconds", self.errors(response))
        self.assertEqual(response.context["details"], [])
        self.assertRedirects(self.client.get(step(5)), step(4))
        self.assertRedirects(self.save_store(), step(4), fetch_redirect_response=False)
        self.assert_nothing_saved()

    def test_a_store_with_no_closed_run_in_reach_says_so(self):
        self.upstream.field_problems["temperature_2m"] = "none of its newest 8 forecasts has arrived in full yet"
        self.reach_fields()

        response = self.tick(0)

        self.assertIn("none of its newest 8 forecasts has arrived in full yet", self.errors(response))

    def test_a_read_that_failed_is_tried_again_the_next_time(self):
        self.upstream.field_problems["temperature_2m"] = "it did not answer within 60 seconds"
        self.reach_fields()
        self.tick(0)
        del self.upstream.field_problems["temperature_2m"]

        self.assertRedirects(self.choose_temperature(), step(5))


class WizardConfirmsWhereAStoresDataIsTests(StoreWizardMixin, TestCase):
    """ECMWF AIFS Single as it was found: two places declared, and every field
    sampled kept in the Google one (ADR 0044 §11)."""

    places = (ECMWF_S3, ECMWF_GS)
    #: Declared places are put in order: the Google one is asked about first.
    GOOGLE, AMAZON = 0, 1

    def setUp(self):
        super().setUp()
        self.upstream.field_places = {path: ECMWF_GS for path in self.arrays}

    def test_the_stores_own_place_and_each_place_its_data_lives_are_asked_one_by_one(self):
        page = self.reach_fields()

        self.assertContains(page, f"This collection is kept at <strong>{STORE_HOST}</strong>")
        self.assertContains(page, "<strong>ecmwf-open-data</strong>, on Google&#x27;s cloud storage")
        self.assertContains(page, "<strong>ecmwf-forecasts</strong>, on Amazon&#x27;s cloud storage")
        self.assertContains(page, "Allow this feed to read from there?", count=3)
        self.assertFalse(any(place["allowed"] for place in page.context["places"]), "nothing is allowed unasked")

    def test_each_confirmed_place_is_saved_as_a_pinned_location(self):
        self.reach_fields()
        self.choose_temperature(places=(self.GOOGLE, self.AMAZON))

        self.save_store()

        feed = HarvestFeed.objects.get()
        self.assertEqual(feed.pinned_chunk_locations, {ECMWF_GS: "", ECMWF_S3: "eu-central-1"})
        self.assertEqual(feed.asset_hosts, [STORE_HOST])
        self.assertEqual(feed.pinned_buckets, {})

    def test_a_google_place_is_saved_as_declared_untranslated(self):
        self.reach_fields()
        self.choose_temperature(places=(self.GOOGLE,))

        self.save_store()

        feed = HarvestFeed.objects.get()
        self.assertEqual(feed.pinned_chunk_locations, {ECMWF_GS: ""})
        self.assertNotIn("storage.googleapis.com", " ".join(feed.allowed_asset_hosts))

    def test_declining_the_stores_own_place_does_not_go_on_and_nothing_is_read(self):
        self.reach_fields()

        response = self.tick(0, places=(self.GOOGLE,), store=False)

        self.assertEqual(response.status_code, 200)
        self.assertIn(STORE_HOST, self.errors(response))
        self.assertEqual(self.upstream.samples_asked, [])
        self.assertRedirects(self.client.get(step(5)), step(4))
        self.assertRedirects(self.save_store(), step(4), fetch_redirect_response=False)
        self.assert_nothing_saved()

    def test_a_store_on_the_catalogs_own_host_needs_no_confirmation_of_its_own(self):
        own = "https://stac.upstream.example/stores/aifs.icechunk"
        self.store(href=own)
        self.upstream.field_places = {path: ECMWF_GS for path in self.arrays}
        page = self.reach_fields()

        self.assertNotContains(page, 'name="allow_store"')
        self.assertRedirects(self.choose_temperature(places=(self.GOOGLE,), store=False), step(5))
        self.save_store()

        feed = HarvestFeed.objects.get()
        self.assertEqual((feed.store_href, feed.asset_hosts), (own, []))

    def test_the_read_follows_the_confirmed_places_only(self):
        self.reach_fields()

        self.tick(0, places=(self.GOOGLE,))

        ((_href, _fields, places),) = self.upstream.samples_asked
        self.assertEqual(places, {ECMWF_GS: ""})

    def test_a_declined_place_no_read_needed_is_allowed_and_the_review_says_what_it_costs(self):
        self.reach_fields()

        self.assertRedirects(self.choose_temperature(places=(self.GOOGLE,)), step(5))
        review = self.client.get(step(5))
        self.save_store()

        self.assertContains(review, "This feed will not read from <strong>ecmwf-forecasts</strong>")
        self.assertContains(review, "will not draw")
        self.assertContains(review, "<strong>ecmwf-open-data</strong>")
        self.assertEqual(HarvestFeed.objects.get().pinned_chunk_locations, {ECMWF_GS: ""})

    def test_the_review_says_nothing_of_declined_places_when_every_place_was_allowed(self):
        self.reach_fields()
        self.choose_temperature(places=(self.GOOGLE, self.AMAZON))

        self.assertNotContains(self.client.get(step(5)), "will not draw")

    def test_declining_the_place_a_chosen_field_needs_stops_the_step_naming_it_and_saves_nothing(self):
        self.reach_fields()

        response = self.choose_temperature(places=(self.AMAZON,))

        self.assertEqual(response.status_code, 200)
        said = self.errors(response)
        self.assertIn("“2 metre temperature”", said)
        self.assertIn("“ecmwf-open-data”", said)
        self.assertIn("have not allowed", said)
        self.assertNotIn("gs://", said)
        self.assertRedirects(self.client.get(step(5)), step(4))
        self.assertRedirects(self.save_store(), step(4), fetch_redirect_response=False)
        self.assert_nothing_saved()

        both = self.choose_temperature(places=(self.GOOGLE, self.AMAZON))
        self.assertRedirects(both, step(5), msg_prefix="confirmed")

    def test_a_field_left_out_takes_its_place_with_it(self):
        self.upstream.field_places["wind_u_10m"] = ECMWF_S3
        self.reach_fields()

        self.tick(0, 1, places=(self.GOOGLE,))
        response = self.choose_temperature(places=(self.GOOGLE,))

        self.assertRedirects(response, step(5), msg_prefix="the field that needed the other place was dropped")

    def test_taking_a_place_away_reads_again_without_it(self):
        self.reach_fields()
        self.choose_temperature(places=(self.GOOGLE, self.AMAZON))

        self.assertRedirects(self.choose_temperature(places=(self.GOOGLE,)), step(5))
        response = self.choose_temperature(places=(self.AMAZON,))

        self.assertIn("“ecmwf-open-data”", self.errors(response))
        _href, _fields, places = self.upstream.samples_asked[-1]
        self.assertEqual(places, {ECMWF_S3: "eu-central-1"})

    def test_data_kept_somewhere_the_collection_never_mentioned_is_not_read_and_says_so(self):
        self.upstream.field_places["temperature_2m"] = "s3://somewhere-else/"
        self.reach_fields()

        response = self.tick(0, places=(self.GOOGLE, self.AMAZON))

        self.assertIn("somewhere this collection does not mention", self.errors(response))

    def test_a_place_that_cannot_be_found_is_shown_and_cannot_be_allowed(self):
        del self.upstream.regions["ecmwf-forecasts"]
        self.upstream.field_places["temperature_2m"] = ECMWF_S3
        page = self.reach_fields()

        self.assertContains(page, "which GeoRiva could not find")
        self.assertNotContains(page, f'name="allow_{self.AMAZON}"')

        response = self.tick(0, places=(self.GOOGLE, self.AMAZON))
        ((_href, _fields, places),) = self.upstream.samples_asked
        self.assertEqual(places, {ECMWF_GS: ""}, "posting its box does not allow it")
        self.assertIn("could not find", self.errors(response))

    def test_a_store_declaring_a_kind_of_place_georiva_does_not_read_ends_at_the_verdict(self):
        self.places = (GFS, "az://forecasts/")
        self.store()
        self.give_address(STATIC)
        self.pick_collection("noaa-gfs-forecast-virtual")

        verdict = self.client.get(step(3))

        self.assertContains(verdict, "GeoRiva cannot show “NOAA GFS forecast”")
        self.assertContains(verdict, "Microsoft Azure storage")
        self.assertNotContains(verdict, step(4))
        self.assertRedirects(self.client.get(step(4)), step(3))
        self.assertEqual(self.upstream.samples_asked, [], "its own description was read, and none of its data")


class WizardConfirmsAWebPlaceTests(StoreWizardMixin, TestCase):
    """dynamical.org's WeatherNext stores: their data is kept on a web host of
    the provider's own, and is read there once confirmed (#828)."""

    places = (WEATHERNEXT,)

    def test_the_web_place_is_asked_about_in_plain_words(self):
        page = self.reach_fields()

        self.assertContains(page, "<strong>wn.dynamical.org/chunks</strong>, on the provider&#x27;s own web server")
        self.assertTrue(page.context["places"][0]["usable"], "nothing needs finding before it is asked about")

    def test_a_confirmed_web_place_is_saved_as_declared_with_no_region(self):
        self.reach_fields()
        self.choose_temperature(places=(0,))

        self.save_store()

        feed = HarvestFeed.objects.get()
        self.assertEqual(feed.pinned_chunk_locations, {WEATHERNEXT: ""})
        self.assertNotIn("wn.dynamical.org", feed.allowed_asset_hosts, "a place is pinned, never an asset host")


class WizardJudgesTheStoresAddressTests(StoreWizardMixin, TestCase):
    """The store's own address is judged as an asset href is, before anything
    opens it; with no feed yet, plain http is never allowed (ADR 0042 §9)."""

    def verdict(self):
        self.give_address(STATIC)
        self.pick_collection("noaa-gfs-forecast-virtual")
        return self.client.get(step(3))

    def assert_refused_unopened(self, verdict, why):
        self.assertContains(verdict, "GeoRiva cannot show “NOAA GFS forecast”")
        self.assertContains(verdict, why)
        self.assertNotContains(verdict, step(4))
        self.assertRedirects(self.client.get(step(4)), step(3))
        self.assertEqual(self.upstream.stores_opened, [])
        self.assertEqual(self.upstream.samples_asked, [])

    def test_a_store_at_a_plain_http_address_is_refused_with_why_and_never_opened(self):
        self.store(STORE.replace("https://", "http://"))

        self.assert_refused_unopened(self.verdict(), "scheme &#x27;http&#x27; is not allowed")

    def test_a_store_on_a_host_resolving_to_a_private_address_is_refused_with_why_and_never_opened(self):
        self.upstream.addresses[urlsplit(STORE).hostname] = ["169.254.169.254"]

        self.assert_refused_unopened(self.verdict(), "resolves to a private, loopback or link-local address")


class WizardSavesAStoreFeedTogetherOrNotAtAllTests(StoreWizardMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.upstream.collections.append(UpstreamCollection(id="noaa-gfs-forecast-ensemble", title="GEFS"))
        self.reach_fields()
        self.choose_temperature()

    def test_a_failure_part_way_leaves_nothing_behind(self):
        with mock.patch.object(VariableMapping.objects, "create", side_effect=RuntimeError("disk full")):
            with self.assertRaises(RuntimeError):
                self.save_store()

        self.assert_nothing_saved()

    def test_a_catalog_short_name_already_taken_saves_nothing(self):
        Catalog.objects.create(
            organisation=self.organisation, name="Taken", slug="gfs", file_format=Catalog.FileFormat.GEOTIFF
        )

        response = self.save_store()

        self.assertIn("already exists", self.errors(response))
        self.assertFalse(HarvestFeed.objects.exists())
        self.assertFalse(Variable.objects.exists())

    def test_a_variable_curated_beforehand_is_never_overwritten(self):
        catalog = Catalog.objects.create(
            organisation=self.organisation, name="GFS", slug="mine", file_format=Catalog.FileFormat.ZARR
        )
        collection = Collection.objects.create(catalog=catalog, name="GFS", slug="noaa-gfs-forecast-virtual")
        tuned = Variable.objects.create(
            collection=collection,
            slug="temperature_2m",
            name="Hand-tuned",
            source_unit=self.celsius,
            unit=self.celsius,
            value_min=-5,
            value_max=5,
        )

        self.save_store(catalog_mode="select", catalog_id=str(catalog.pk))

        tuned.refresh_from_db()
        self.assertEqual((tuned.name, tuned.value_min, tuned.value_max), ("Hand-tuned", -5.0, 5.0))
        self.assertEqual(HarvestFeed.objects.get().mapped_variables(collection), {"temperature_2m": tuned})

    def test_another_organisations_catalog_is_neither_offered_nor_taken(self):
        theirs = Catalog.objects.create(
            organisation=make_organisation("elsewhere"),
            name="Theirs",
            slug="theirs",
            file_format=Catalog.FileFormat.ZARR,
        )

        offered = self.client.get(step(5))
        response = self.save_store(catalog_mode="select", catalog_id=str(theirs.pk))

        self.assertNotContains(offered, "Theirs")
        self.assertIn("choose a catalog", self.errors(response))
        self.assertFalse(HarvestFeed.objects.exists())

    def test_the_feed_and_everything_made_with_it_is_the_active_organisations(self):
        self.save_store()

        feed = HarvestFeed.objects.get()
        self.assertEqual(feed.catalog.organisation, self.organisation)
        self.assertEqual(Variable.objects.get().collection.catalog, feed.catalog)

    def test_choosing_another_collection_forgets_what_was_read_and_confirmed(self):
        self.pick_collection("noaa-gfs-forecast-ensemble")
        self.client.get(step(3))
        self.pick_collection("noaa-gfs-forecast-virtual")
        self.client.get(step(3))

        page = self.client.get(step(4))

        self.assertEqual(page.context["details"], [])
        self.assertFalse(page.context["places"][0]["allowed"])
        self.assertRedirects(self.client.get(step(5)), step(4))

    def test_going_back_to_the_same_collection_keeps_what_was_read_and_confirmed(self):
        opened = len(self.upstream.stores_opened)

        self.pick_collection("noaa-gfs-forecast-virtual")
        self.client.get(step(3))

        self.assertEqual(len(self.upstream.stores_opened), opened, "not opened again")
        page = self.client.get(step(4))
        self.assertNotEqual(page.context["details"], [])
        self.assertEqual(self.client.get(step(5)).status_code, 200)


class WizardTakesTheSourceUnitFromTheStoreTests(StoreWizardMixin, TestCase):
    """A harvested Variable's source unit is the Upstream's (ADR 0046 §9): the
    wizard asks the operator only which unit to show it in."""

    def setUp(self):
        super().setUp()
        self.kelvin = Unit.objects.get(symbol="K")

    def declare(self, path, unit, title="", value_range=(233.4, 310.2)):
        self.arrays[path] = (RUN_STEP_GRID, WHOLE_FIELD, {"title": title, "unit": unit} if unit else {"title": title})
        self.upstream.field_ranges[path] = value_range
        self.store()

    def test_a_unit_the_store_declares_is_the_source_unit_shown_and_not_asked(self):
        self.declare("temperature_2m", "K", title="2 metre temperature")
        self.reach_fields()

        page = self.tick(0)

        (row,) = page.context["details"]
        self.assertEqual(row["source_unit"], self.kelvin)
        self.assertNotContains(page, 'name="source_unit_0"')
        self.assertEqual(row["unit_id"], self.kelvin.pk, "shown as the provider gives it unless the operator says")

    def test_the_variable_is_saved_with_the_stores_unit_and_the_served_unit_picked(self):
        self.declare("temperature_2m", "K", title="2 metre temperature")
        self.reach_fields()

        # A source unit posted beside one the store declares is not the operator's to give.
        self.choose_temperature(unit_0=self.celsius.pk, source_unit_0=self.celsius.pk, low_0="-40", high_0="40")
        self.save_store()

        variable = Variable.objects.get()
        self.assertEqual((variable.source_unit, variable.unit), (self.kelvin, self.celsius))

    def test_a_unit_with_a_factor_is_kept_and_served_by_it(self):
        self.declare("temperature_2m", "0.1 degC", title="2 metre temperature")
        self.reach_fields()

        self.choose_temperature(unit_0=self.celsius.pk, low_0="-40", high_0="40", range_unit_0=self.celsius.pk)
        self.save_store()

        variable = Variable.objects.get()
        self.assertEqual((variable.source_unit.symbol, variable.unit), ("0.1 degC", self.celsius))
        self.assertEqual((variable.value_min, variable.value_max), (-400.0, 400.0))
        self.assertEqual(variable.served(215), 21.5)

    def test_a_store_that_declares_no_unit_has_the_operator_say_what_its_values_are_in(self):
        self.declare("temperature_2m", "", title="2 metre temperature")
        self.reach_fields()

        page = self.tick(0)

        (row,) = page.context["details"]
        self.assertIsNone(row["source_unit"])
        self.assertContains(page, 'name="source_unit_0"')
        self.assertContains(page, "does not say what its values are in")
        refused = self.choose_temperature(unit_0=self.celsius.pk)
        self.assertIn("Say which unit the provider", self.errors(refused))
        self.assertRedirects(self.client.get(step(5)), step(4))

        self.choose_temperature(unit_0=self.celsius.pk, source_unit_0=self.kelvin.pk)
        self.save_store()

        variable = Variable.objects.get()
        self.assertEqual((variable.source_unit, variable.unit), (self.kelvin, self.celsius))

    def test_the_range_read_is_kept_in_the_stores_unit_and_shown_in_the_served_one(self):
        self.declare("temperature_2m", "K", title="2 metre temperature", value_range=(233.4, 310.2))
        self.reach_fields()
        (row,) = self.tick(0).context["details"]
        self.assertEqual((row["low"], row["high"], row["range_unit_id"]), (230.0, 320.0, self.kelvin.pk))

        # The operator shows it in °C and leaves the range as read: it was typed in K.
        as_read = {"low_0": "230", "high_0": "320", "range_unit_0": self.kelvin.pk}
        self.tick(0, name_0="T", unit_0=self.celsius.pk, about_0="", **as_read)
        page = self.client.get(step(4))
        self.save_store()

        (row,) = page.context["details"]
        self.assertEqual((row["low"], row["high"], row["range_unit_id"]), (-43.15, 46.85, self.celsius.pk))
        variable = Variable.objects.get()
        self.assertEqual((variable.value_min, variable.value_max), (230.0, 320.0))
        self.assertEqual(variable.served_range, (-43.15, 46.85))

    def test_a_range_typed_in_the_served_unit_is_kept_in_the_stores(self):
        self.declare("temperature_2m", "K", title="2 metre temperature")
        self.reach_fields()

        self.choose_temperature(unit_0=self.celsius.pk, low_0="-40", high_0="40", range_unit_0=self.celsius.pk)
        self.save_store()

        variable = Variable.objects.get()
        self.assertEqual((variable.value_min, variable.value_max), (233.15, 313.15))

    def test_a_unit_the_served_unit_cannot_follow_is_refused_with_why(self):
        self.declare("temperature_2m", "K", title="2 metre temperature")
        self.reach_fields()

        refused = self.choose_temperature(unit_0=Unit.objects.get(symbol="m/s").pk)

        self.assertIn("cannot be shown in m/s", self.errors(refused))
        self.assertRedirects(self.client.get(step(5)), step(4))


class WizardProposesTheWaterFlagTests(StoreWizardMixin, TestCase):
    """kg m-2 is mm only for water (ADR 0046 §6): the wizard proposes the flag
    from a field's name, and the operator confirms it."""

    def setUp(self):
        super().setUp()
        self.mm = Unit.objects.get(symbol="mm")
        self.arrays = {
            "total_precipitation_run_total_surface": (
                RUN_STEP_GRID,
                WHOLE_FIELD,
                {"title": "Total precipitation", "unit": "kg m-2"},
            ),
            "total_column_ozone": (RUN_STEP_GRID, WHOLE_FIELD, {"title": "Total column ozone", "unit": "kg m-2"}),
        }
        self.upstream.field_ranges["total_precipitation_run_total_surface"] = (0.0, 87.2)
        self.upstream.field_ranges["total_column_ozone"] = (0.004, 0.009)
        self.store()

    def choose_precipitation(self, **changes):
        typed = {"name_0": "Rain", "unit_0": self.mm.pk, "low_0": "0", "high_0": "100", "about_0": ""}
        typed.update(changes)
        self.tick(0)
        return self.tick(0, **typed)

    def test_a_field_named_as_precipitation_has_the_flag_proposed_and_others_do_not(self):
        self.reach_fields()

        rows = self.tick(0, 1).context["details"]

        self.assertEqual([row["water"] for row in rows], [True, False])
        self.assertEqual(rows[0]["source_unit"].symbol, "kg m-2", "the provider's unit, made known to GeoRiva")

    def test_precipitation_confirmed_as_water_is_served_in_millimetres(self):
        self.reach_fields()

        self.choose_precipitation(water_0="on")
        self.save_store()

        variable = Variable.objects.get()
        self.assertEqual((variable.source_unit.symbol, variable.unit, variable.water), ("kg m-2", self.mm, True))
        self.assertAlmostEqual(variable.scale, 1.0)
        self.assertEqual((variable.value_min, variable.value_max), (0.0, 100.0))

    def test_millimetres_are_refused_unless_the_operator_confirms_it_is_water(self):
        self.reach_fields()

        refused = self.choose_precipitation()

        self.assertIn("only for water", self.errors(refused))
        self.assertRedirects(self.client.get(step(5)), step(4))


class WizardProposesFixedFieldsTests(StoreWizardMixin, TestCase):
    """A field the store holds at a run's first step only is a Fixed field: the
    wizard proposes it from the map it read, and the operator confirms it (#782)."""

    def setUp(self):
        super().setUp()
        self.arrays = {
            "temperature_2m": (RUN_STEP_GRID, WHOLE_FIELD, {"title": "2 metre temperature", "unit": "°C"}),
            "geopotential_height_surface": (RUN_STEP_GRID, WHOLE_FIELD, {"title": "Orography", "unit": "°C"}),
        }
        self.upstream.field_steps = {"temperature_2m": (0, 1, 2), "geopotential_height_surface": (0,)}
        self.store()

    def choose_both(self, **changes):
        typed = {
            **{f"name_{index}": f"Field {index}" for index in (0, 1)},
            **{f"unit_{index}": self.celsius.pk for index in (0, 1)},
            **{f"low_{index}": "0" for index in (0, 1)},
            **{f"high_{index}": "100" for index in (0, 1)},
        }
        typed.update(changes)
        self.tick(0, 1)
        return self.tick(0, 1, **typed)

    def test_a_field_held_at_its_first_step_only_beside_one_held_at_more_is_proposed(self):
        self.reach_fields()

        rows = self.tick(0, 1).context["details"]

        self.assertEqual([row["fixed"] for row in rows], [False, True])

    def test_one_step_alone_proves_nothing(self):
        self.upstream.field_steps["temperature_2m"] = (0,)
        self.reach_fields()

        rows = self.tick(0, 1).context["details"]

        self.assertEqual([row["fixed"] for row in rows], [False, False])

    def test_a_field_confirmed_fixed_is_saved_so(self):
        self.reach_fields()

        self.choose_both(fixed_1="on")
        self.save_store()

        self.assertEqual(HarvestFeed.objects.get().fixed_fields(), {"geopotential_height_surface"})

    def test_a_proposal_the_operator_unticks_is_not_saved(self):
        self.reach_fields()

        self.choose_both()
        self.save_store()

        self.assertEqual(HarvestFeed.objects.get().fixed_fields(), set())

    def test_coming_back_to_the_step_shows_what_was_chosen(self):
        self.reach_fields()
        self.choose_both(fixed_0="on")

        rows = self.client.get(step(4)).context["details"]

        self.assertEqual([row["fixed"] for row in rows], [True, False])


class WizardSetsTheTimeStatisticTests(StoreWizardMixin, TestCase):
    """A Variable made from a store's array takes the time statistic the array
    declares: its `step_type`, with its window from its name or comment (#818,
    ADR 0051)."""

    def setUp(self):
        super().setUp()
        self.arrays = {
            "temperature_2m": (RUN_STEP_GRID, WHOLE_FIELD, {"title": "2 metre temperature", "unit": "°C"}),
            "total_precipitation_run_total_surface": (RUN_STEP_GRID, WHOLE_FIELD, {"title": "Rain", "unit": "mm"}),
        }
        self.upstream.field_declared = {
            "temperature_2m": Declared("instant"),
            "total_precipitation_run_total_surface": Declared("sum", "run_start"),
        }
        self.store()

    def choose_both(self):
        typed = {
            **{f"name_{index}": f"Field {index}" for index in (0, 1)},
            "unit_0": self.celsius.pk,
            "unit_1": self.mm.pk,
            **{f"low_{index}": "0" for index in (0, 1)},
            **{f"high_{index}": "100" for index in (0, 1)},
        }
        self.tick(0, 1)
        return self.tick(0, 1, **typed)

    def test_each_variable_is_declared_as_its_array_is(self):
        self.reach_fields()

        self.choose_both()
        self.save_store()

        self.assertEqual(
            dict(Variable.objects.values_list("slug", "time_statistic")),
            {"temperature_2m": "instant", "total_precipitation_run_total_surface": "sum"},
        )
        self.assertEqual(
            Variable.objects.get(time_statistic="sum").statistic_window, Variable.StatisticWindow.RUN_START
        )

    def test_a_statistic_cannot_be_confirmed_a_fixed_field(self):
        self.reach_fields()
        self.tick(0, 1)

        refused = self.tick(
            0,
            1,
            fixed_1="on",
            **{f"name_{index}": f"Field {index}" for index in (0, 1)},
            unit_0=self.celsius.pk,
            unit_1=self.mm.pk,
            **{f"low_{index}": "0" for index in (0, 1)},
            **{f"high_{index}": "100" for index in (0, 1)},
        )

        self.assertIn("Only an instantaneous field can be fixed", self.errors(refused))
        self.assertRedirects(self.client.get(step(5)), step(4))

    def test_each_variable_takes_the_standard_name_its_array_declares_or_its_name_says(self):
        self.upstream.field_standard_names = {"temperature_2m": "air_temperature_at_2m_custom"}
        self.reach_fields()

        self.choose_both()
        self.save_store()

        self.assertEqual(
            dict(Variable.objects.values_list("slug", "standard_name")),
            {
                "temperature_2m": "air_temperature_at_2m_custom",
                "total_precipitation_run_total_surface": "precipitation_amount",
            },
        )

    def test_an_array_that_says_nothing_makes_an_instant_variable(self):
        self.upstream.field_declared = {}
        self.reach_fields()

        self.choose_both()
        self.save_store()

        self.assertEqual(set(Variable.objects.values_list("time_statistic", flat=True)), {"instant"})


class WizardAsksWhatATotalIsOverTests(StoreWizardMixin, TestCase):
    """A store's `accum` array is a total and does not say since when. The wizard
    asks, showing what the store says of the array, and guesses nothing (#1037)."""

    COMMENT = "Accumulated since the last lead time divisible by 6 before this step."

    def setUp(self):
        super().setUp()
        self.arrays = {"rain_surface": (RUN_STEP_GRID, WHOLE_FIELD, {"title": "Rain", "unit": "°C"})}
        self.upstream.field_declared = {"rain_surface": Declared("sum")}
        self.upstream.field_comments = {"rain_surface": self.COMMENT}
        self.store()
        self.reach_fields()

    def choose(self, **answer):
        self.tick(0)
        return self.tick(0, name_0="Rain", unit_0=self.celsius.pk, low_0="0", high_0="100", **answer)

    def test_it_asks_with_what_the_store_says(self):
        page = self.tick(0)

        self.assertContains(page, "What does it add up?")
        self.assertContains(page, self.COMMENT)

    def test_a_total_not_said_what_over_goes_no_further(self):
        refused = self.choose()

        self.assertIn("Say what each value of “Rain” adds up", self.errors(refused))
        self.assertRedirects(self.client.get(step(5)), step(4))

    def test_a_total_that_resets_is_saved_with_its_hours(self):
        self.choose(window_0="since_reset", reset_hours_0="6")
        self.assertEqual(self.client.get(step(4)).context["details"][0]["reset_hours"], 6)
        self.save_store()

        self.assertEqual(Variable.objects.get().declared, Declared("sum", "since_reset", 6))

    def test_its_hours_are_asked_only_of_a_total_that_resets(self):
        rule = 'data-w-rules="{&quot;window_0&quot;: [&quot;since_reset&quot;]}"'
        # The field, and its input: disabled too, so that the browser does not check it.
        self.assertContains(self.tick(0), rule, count=2)

    def test_a_total_that_resets_needs_its_hours(self):
        for hours in ("", "0", "six", "²"):
            with self.subTest(hours):
                refused = self.choose(window_0="since_reset", reset_hours_0=hours)
                self.assertIn("how many hours come between resets", self.errors(refused))

    def test_a_total_over_each_step_is_saved_as_one(self):
        self.choose(window_0="preceding_interval", reset_hours_0="6")
        self.save_store()

        self.assertEqual(Variable.objects.get().declared, Declared("sum", "preceding_interval"))

    def test_a_total_whose_array_says_since_when_is_not_asked(self):
        self.upstream.field_declared = {"rain_surface": Declared("sum", "run_start")}

        self.assertNotContains(self.tick(0), "What does it add up?")


class WizardAsksWhatATotalWithoutRunsIsOverTests(StoreWizardMixin, TestCase):
    """An analysis has no run to total since the start of, but its totals may reset:
    NOAA's GFS analysis restarts them at 00, 06, 12 and 18 UTC (#1037)."""

    def test_it_may_reset(self):
        self.arrays = {"rain_surface": (("time", "latitude", "longitude"), (1, 721, 1440), {"unit": "°C"})}
        self.upstream.field_declared = {"rain_surface": Declared("sum")}
        self.store(dimensions={"time": None, "latitude": 721, "longitude": 1440})
        self.reach_fields()

        offered = [value for value, _words in self.tick(0).context["details"][0]["windows"]]
        self.assertEqual(offered, ["since_reset", "preceding_interval"])
        self.choose_temperature(window_0="since_reset", reset_hours_0="6")
        self.save_store(window_start="2024-01-01")

        self.assertEqual(Variable.objects.get().declared, Declared("sum", "since_reset", 6))


class WizardReadsAFieldAsItIsTickedTests(StoreWizardMixin, TestCase):
    """Step 4 reads a field as it is ticked and sends back how it appears, so
    Continue only saves (#823). The read is the one Continue makes without a script."""

    def setUp(self):
        super().setUp()
        self.arrays["wind_v_10m"] = (RUN_STEP_GRID, WHOLE_FIELD)
        self.store()
        self.reach_fields()

    def index(self, path):
        return next(row["index"] for row in self.client.get(step(4)).context["rows"] if row["path"] == path)

    def read(self, *indexes, want=None, places=(0,), store=True, **typed):
        """Tick the fields at `indexes`, and ask for the cards of those at `want` (all of them, unsaid)."""
        data = {f"use_{index}": "on" for index in indexes}
        data.update({f"allow_{index}": "on" for index in places})
        if store:
            data["allow_store"] = "on"
        data["want"] = [str(index) for index in (indexes if want is None else want)]
        data.update(typed)
        return self.post_page(4, data, url=reverse("harvest_wizard_step4_read"))

    def test_ticking_a_field_reads_one_map_of_it_and_sends_its_card(self):
        answer = self.read(0).json()

        self.assertEqual(list(answer["cards"]), ["0"])
        self.assertIn('name="name_0"', answer["cards"]["0"])
        self.assertIn('value="2 metre temperature"', answer["cards"]["0"])
        self.assertIn('name="low_0"', answer["cards"]["0"])
        self.assertEqual(answer["problems"], {})
        self.assertEqual(len(self.upstream.samples_asked), 1)

    def test_a_field_read_already_is_not_read_again(self):
        self.read(0)
        self.read(0)

        self.assertEqual(len(self.upstream.samples_asked), 1)

    def test_what_is_typed_on_a_card_comes_back_on_it(self):
        self.read(0)

        answer = self.read(0, name_0="Air temperature", unit_0=self.celsius.pk, low_0="-30", high_0="45").json()

        self.assertIn('value="Air temperature"', answer["cards"]["0"])
        self.assertIn('value="-30"', answer["cards"]["0"])

    def test_a_field_kept_where_the_feed_may_not_read_says_so_on_its_card(self):
        answer = self.read(0, places=()).json()

        self.assertEqual(answer["cards"], {})
        self.assertIn("which you have not allowed. Allow it above, or untick it.", answer["problems"]["0"])

    def test_nothing_is_read_before_the_store_itself_is_allowed(self):
        answer = self.read(0, store=False).json()

        self.assertIn(f"Allow reading from “{STORE_HOST}” above first.", answer["problems"]["0"])
        self.assertEqual(self.upstream.samples_asked, [])

    def test_a_wind_card_comes_back_once_both_its_parts_are_read(self):
        u, v = self.index("wind_u_10m"), self.index("wind_v_10m")

        self.assertEqual(self.read(u).json()["winds"], [])
        answer = self.read(u, v, want=[v]).json()

        (wind,) = answer["winds"]
        self.assertIn(f'data-parts="{u} {v}"', wind)
        self.assertIn(f'data-after="{max(u, v)}"', wind)
        self.assertIn("Also show", wind)

    def test_the_read_is_a_post(self):
        self.assertEqual(self.client.get(reverse("harvest_wizard_step4_read")).status_code, 405)

    def test_a_wizard_with_no_store_has_nothing_to_read(self):
        session = self.client.session
        session[wizard_views._SESSION_KEY]["survey"]["store"] = None
        session.save()

        self.assertEqual(self.read(0).status_code, 409)

    def test_a_field_unticked_after_its_read_is_left_out(self):
        u = self.index("wind_u_10m")
        self.read(0, u)

        typed = {"name_0": "Temperature", "unit_0": self.celsius.pk, "low_0": "-40", "high_0": "50", "about_0": ""}
        self.assertRedirects(self.tick(0, **typed), step(5))

        chosen = self.client.session[wizard_views._SESSION_KEY]["chosen"]
        self.assertEqual([field["key"] for field in chosen], ["temperature_2m"])

    def test_the_page_shows_each_field_as_a_card_and_each_read_one_as_a_settings_card(self):
        page = self.tick(0)

        self.assertContains(page, 'data-pick="0"')
        self.assertContains(page, 'data-settings="0"')
        self.assertContains(page, '<label class="w-field__label" for="name_0">Name</label>', html=True)
        self.assertContains(page, reverse("harvest_wizard_step4_read"))
