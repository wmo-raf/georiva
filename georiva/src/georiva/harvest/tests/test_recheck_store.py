"""
"Re-check upstream" on a feed over an Upstream store (ADR 0044 §1, §8, §11).

The survey is run again against the store, and what changed is put to the
operator: arrays newly seen, places its data has moved to, a new address for
the store, or a verdict that turned into a refusal. Nothing the Upstream says
is acted on without their yes (ADR 0042 §9).

Driven through the re-check page as an operator; the only fake is the Upstream.
"""

import json
from dataclasses import replace
from unittest import mock
from urllib.parse import urlsplit

from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.test import TestCase
from django.urls import reverse
from django_redis import get_redis_connection

from georiva.core.machine_plane.remote_assets import PUBLISHED_FIELD, REMOTE_ASSETS_KEY_PREFIX, variable_key
from georiva.core.models import Asset, Catalog, Collection, Item
from georiva.core.values.longitudes import CROSSES_180
from georiva.harvest import background_survey
from georiva.harvest.models import HarvestFeed, VariableMapping
from georiva.harvest.upstream import CubeDimension, UpstreamAsset
from georiva.ingestion.models import RunIngestion
from georiva.organisations.testing import dial_org
from georiva.sources.models import FetchRun
from georiva.sources.registry import data_feed_viewset_registry

from .support import RecheckPages
from .test_store_harvest import RUN_STEP_GRID, STORE, STORE_TYPE, WHOLE_FIELD, HearsStoreAnnouncements, StoreFeedMixin

User = get_user_model()

GFS_BUCKET = "s3://noaa-gfs-bdp-pds/"
MOVED_BUCKET = "s3://noaa-gfs-moved/"
MOVED_STORE = STORE.replace("v0.1.0", "v0.2.0")
LEVELLED = ("init_time", "lead_time", "pressure_level", "latitude", "longitude")


class StoreRecheckMixin(RecheckPages, StoreFeedMixin):
    """A store feed set up with `temperature_2m` and `wind_u_10m` offered, its
    data pinned in GFS's own bucket, and two steps of one run harvested."""

    arrays = {
        "temperature_2m": (RUN_STEP_GRID, WHOLE_FIELD),
        "wind_u_10m": (RUN_STEP_GRID, WHOLE_FIELD),
    }
    places = (GFS_BUCKET,)

    def setUp(self):
        super().setUp()
        self.upstream.regions.update({"noaa-gfs-bdp-pds": "us-east-1", "noaa-gfs-moved": "us-east-1"})
        self.publish_store()
        HarvestFeed.objects.filter(pk=self.feed.pk).update(
            pinned_chunk_locations={GFS_BUCKET: "us-east-1"},
            surveyed_assets=[{"key": "temperature_2m", "title": ""}, {"key": "wind_u_10m", "title": ""}],
        )
        self.feed.refresh_from_db()
        self.upstream.expected_steps[self.run] = 2
        self.hold("temperature_2m", 0, 3)
        self.harvest()

        for method in ("survey_client", "upstream_client"):
            patcher = mock.patch.object(HarvestFeed, method, lambda feed: self.upstream)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.run_now = self.enterContext(mock.patch.object(HarvestFeed, "run_now"))
        self.start_running_surveys_inline()
        self.client.force_login(User.objects.create_superuser("op", "op@test.com", "pw"))
        dial_org(self.client, self.organisation.slug)
        self.url = reverse("harvest_recheck_upstream", kwargs={"pk": self.feed.pk})

    def publish_store(self, href=STORE, arrays=None, places=None, codecs=None):
        """The Upstream publishes its store — again, perhaps changed."""
        self.upstream.become_store(
            href,
            self.dimensions,
            arrays or self.arrays,
            media_type=STORE_TYPE,
            chunk_locations=self.places if places is None else places,
            codecs=codecs,
        )
        # The old address still answers: a version bump leaves the old repository in place.
        self.upstream.stores.setdefault(STORE, {path: ("bytes", "zstd") for path in self.arrays})

    def configuration(self):
        feed = HarvestFeed.objects.get(pk=self.feed.pk)
        return (
            feed.store_href,
            feed.pinned_chunk_locations,
            feed.surveyed_assets,
            feed.asset_hosts,
            feed.pinned_buckets,
            feed.upstream_refusal,
        )

    def rows(self):
        return list(Asset.objects.order_by("pk").values_list("pk", "href", "store_array", "modified"))


class SharedIdRecheckTests(StoreRecheckMixin, TestCase):
    def test_a_shared_id_is_checked_against_the_one_with_the_feeds_store(self):
        (published,) = self.upstream.collections
        known = frozenset({published.id})
        elsewhere = {"store": UpstreamAsset(href=MOVED_STORE, media_type=STORE_TYPE)}
        self.upstream.collections = [
            replace(published, id="gefs/v1", assets=elsewhere, known_as=known),
            replace(published, id="gfs/v1", known_as=known),
        ]
        for page in ("harvest_recheck_upstream", "harvest_add_variables"):
            with self.subTest(page):
                shown = self.client.get(reverse(page, kwargs={"pk": self.feed.pk}), follow=True)
                self.assertEqual(shown.status_code, 200)
                self.assertNotContains(shown, MOVED_STORE)
                self.assertNotContains(shown, "several collections")
                self.assertNotContains(shown, "has moved")


class NewlySeenArraysTests(StoreRecheckMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.publish_store(
            arrays={
                **self.arrays,
                "precipitation_surface": (RUN_STEP_GRID, WHOLE_FIELD, {"title": "Precipitation"}),
                "pressure_level/temperature": (LEVELLED, (1, 1, 1, 721, 1440)),
            }
        )

    def test_newly_seen_arrays_are_shown(self):
        page = self.look()

        self.assertEqual([array.path for array in page.context["new_arrays"]], ["precipitation_surface"])
        self.assertContains(page, "Precipitation")

    def test_arrays_that_still_cannot_be_mapped_keep_their_reason(self):
        page = self.look()

        unoffered = {array.path: array.reason for array in page.context["unoffered"]}
        self.assertIn("pressure_level/temperature", unoffered)
        self.assertTrue(unoffered["pressure_level/temperature"])
        self.assertContains(page, unoffered["pressure_level/temperature"])

    def test_on_their_yes_the_mapping_offers_them(self):
        self.answer({"offer_arrays": "1"})

        feed = HarvestFeed.objects.get(pk=self.feed.pk)
        self.assertEqual(
            sorted(key for key, _label in feed.surveyed_asset_keys),
            ["precipitation_surface", "temperature_2m", "wind_u_10m"],
        )
        edit_url = data_feed_viewset_registry.get("harvestfeed").get_url_name("edit")
        edit = self.client.get(reverse(edit_url, kwargs={"pk": feed.pk}))
        self.assertContains(edit, 'value="precipitation_surface"')


class NewChunkLocationTests(StoreRecheckMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.publish_store(places=(MOVED_BUCKET,))

    def test_it_is_proposed_and_the_page_says_maps_fail_until_it_is_allowed(self):
        page = self.look()

        self.assertEqual([place["declared"] for place in page.context["new_places"]], [MOVED_BUCKET])
        self.assertContains(page, "<strong>noaa-gfs-moved</strong>")
        self.assertContains(page, "cannot be drawn until you allow")
        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).pinned_chunk_locations, {GFS_BUCKET: "us-east-1"})

    def test_it_is_pinned_only_on_their_yes_with_its_region(self):
        self.answer({"allow_place": MOVED_BUCKET})

        pins = HarvestFeed.objects.get(pk=self.feed.pk).pinned_chunk_locations
        self.assertEqual(pins, {GFS_BUCKET: "us-east-1", MOVED_BUCKET: "us-east-1"})

    def test_the_old_pin_is_removed_only_if_they_agree(self):
        page = self.look()
        self.assertEqual([place["declared"] for place in page.context["gone_places"]], [GFS_BUCKET])

        self.answer({"allow_place": MOVED_BUCKET})
        self.assertIn(GFS_BUCKET, HarvestFeed.objects.get(pk=self.feed.pk).pinned_chunk_locations)

        self.answer({"forget_place": GFS_BUCKET})
        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).pinned_chunk_locations, {MOVED_BUCKET: "us-east-1"})

    def test_a_place_the_store_does_not_declare_cannot_be_pinned_by_posting_it(self):
        self.answer({"allow_place": ["s3://somewhere-else/", "http://169.254.169.254/"]})

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).pinned_chunk_locations, {GFS_BUCKET: "us-east-1"})


class NewStoreAddressTests(StoreRecheckMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.publish_store(href=MOVED_STORE)

    def test_it_is_proposed(self):
        page = self.look()

        self.assertEqual(page.context["moved_to"], MOVED_STORE)
        self.assertContains(page, "v0.2.0.icechunk")
        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).store_href, STORE)

    def test_on_their_yes_the_feed_adopts_it(self):
        self.answer({"adopt_store": MOVED_STORE})

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).store_href, MOVED_STORE)

    def test_an_address_the_survey_did_not_find_cannot_be_adopted_by_posting_it(self):
        self.answer({"adopt_store": "https://169.254.169.254/latest.icechunk"})

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).store_href, STORE)

    def test_the_next_harvest_leaves_every_row_in_the_window_pointing_at_it(self):
        # The run is closed: a scheduled harvest would not ask about it again.
        self.assertEqual(RunIngestion.objects.get().status, RunIngestion.Status.CLOSED)

        self.answer({"adopt_store": MOVED_STORE})
        self.feed.refresh_from_db()
        self.harvest()

        self.assertEqual(set(Asset.objects.values_list("href", flat=True)), {MOVED_STORE})
        self.assertEqual(Item.objects.count(), 2, "rewritten where they are, not removed and indexed again")

    def test_a_store_on_a_new_host_pins_that_host_with_the_address(self):
        elsewhere = "https://stores.example.org/gfs/v0.2.0.icechunk"
        self.publish_store(href=elsewhere)

        self.answer({"adopt_store": elsewhere})

        feed = HarvestFeed.objects.get(pk=self.feed.pk)
        self.assertEqual(feed.store_href, elsewhere)
        self.assertIn("stores.example.org", feed.allowed_asset_hosts)


class StoreMovedToARefusedAddressTests(StoreRecheckMixin, TestCase):
    """A store's new address is judged by the Asset host allowlist's rules before
    it is adopted, and a refused one is never adopted (ADR 0042 §9)."""

    ELSEWHERE_HOST = "stores.example.org"
    ELSEWHERE = f"https://{ELSEWHERE_HOST}/gfs/v0.2.0.icechunk"

    def test_one_on_a_host_resolving_to_a_private_address_is_not_adopted(self):
        self.upstream.addresses[self.ELSEWHERE_HOST] = ["10.0.0.7"]
        self.publish_store(href=self.ELSEWHERE)

        page = self.look()
        self.answer({"adopt_store": self.ELSEWHERE})

        self.assertNotContains(page, f'value="{self.ELSEWHERE}"')
        self.assertNotIn(self.ELSEWHERE, self.upstream.stores_opened)
        feed = HarvestFeed.objects.get(pk=self.feed.pk)
        self.assertEqual(feed.store_href, STORE)
        self.assertNotIn(self.ELSEWHERE_HOST, feed.allowed_asset_hosts)

    def test_one_at_a_plain_http_address_is_not_adopted(self):
        plain = self.ELSEWHERE.replace("https://", "http://")
        self.publish_store(href=plain)

        self.answer({"adopt_store": plain})

        self.assertNotIn(plain, self.upstream.stores_opened)
        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).store_href, STORE)

    def test_one_whose_host_turns_private_after_it_was_shown_is_not_adopted_and_the_operator_is_told_why(self):
        self.publish_store(href=self.ELSEWHERE)
        shown = self.look()
        self.assertEqual(shown.context["moved_to"], self.ELSEWHERE)

        self.upstream.addresses[self.ELSEWHERE_HOST] = ["10.0.0.7"]
        saved = self.client.post(shown.redirect_chain[-1][0], {"adopt_store": self.ELSEWHERE}, follow=True)

        feed = HarvestFeed.objects.get(pk=self.feed.pk)
        self.assertEqual(feed.store_href, STORE)
        self.assertNotIn(self.ELSEWHERE_HOST, feed.allowed_asset_hosts)
        self.assertContains(saved, "private")

    def test_a_refused_address_is_shown_with_its_reason(self):
        self.publish_store(href=self.ELSEWHERE)
        shown = self.look()  # the survey, while the host still answered a public address
        self.upstream.addresses[self.ELSEWHERE_HOST] = ["10.0.0.7"]

        page = self.client.get(shown.redirect_chain[-1][0])

        self.assertEqual(page.context["moved_to"], self.ELSEWHERE)
        self.assertIn("private", page.context["moved_refusal"])
        self.assertContains(page, page.context["moved_refusal"])
        self.assertNotContains(page, 'name="adopt_store"')


class ChangedVerdictTests(StoreRecheckMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.before = self.rows()
        self.publish_store(codecs={"temperature_2m": ("no-such-codec",)})

    def test_the_reason_is_shown_and_no_row_changes(self):
        page = self.look()
        self.answer({"adopt_store": STORE, "offer_arrays": "1"})

        self.assertContains(page, "no-such-codec")
        self.assertFalse(page.context["fits"])
        self.assertEqual(self.rows(), self.before)
        self.assertTrue(HarvestFeed.objects.filter(pk=self.feed.pk).exists())

    def test_harvests_fail_with_that_reason_until_it_is_resolved(self):
        self.look()
        self.feed.refresh_from_db()

        self.harvest(recheck=True)

        failed = FetchRun.objects.latest("pk")
        self.assertEqual(failed.status, FetchRun.Status.FAILED)
        self.assertIn("no-such-codec", failed.error_message)
        self.assertEqual(self.rows(), self.before)

        self.publish_store()
        self.look()
        self.answer({})
        self.feed.refresh_from_db()
        self.harvest()

        self.assertEqual(FetchRun.objects.latest("pk").status, FetchRun.Status.COMPLETED)

    def test_maps_across_the_180_line_this_feed_already_reads_do_not_stop_it(self):
        """A new feed is refused them; one set up before reads them as they are stored (#1077)."""
        # An earlier check stopped it for this.
        HarvestFeed.objects.filter(pk=self.feed.pk).update(upstream_refusal="It crosses the 180° line.")
        self.publish_store(places=(GFS_BUCKET, MOVED_BUCKET))
        self.upstream.why_misplaced = dict.fromkeys(self.arrays, CROSSES_180)

        page = self.look()

        self.assertTrue(page.context["fits"])
        self.assertContains(page, "This feed goes on reading them as it did")
        self.assertEqual(page.context["gone_arrays"], [])
        self.answer({"offer_arrays": "1", "allow_place": [MOVED_BUCKET]})
        self.feed.refresh_from_db()
        self.assertEqual({key for key, _label in self.feed.surveyed_asset_keys}, set(self.arrays))
        self.assertEqual(self.feed.pinned_chunk_locations, {GFS_BUCKET: "us-east-1", MOVED_BUCKET: "us-east-1"})
        self.assert_no_refusal_and_harvests_go_on()

    def test_one_of_them_beside_maps_that_can_be_shown_stays_offered(self):
        self.publish_store(arrays={**self.arrays, "precipitation_surface": (RUN_STEP_GRID, WHOLE_FIELD)})
        self.upstream.why_misplaced = {"temperature_2m": CROSSES_180, "wind_u_10m": "its map is not placed in degrees"}

        page = self.look()
        self.answer({"offer_arrays": "1"})

        self.assertEqual(page.context["gone_arrays"], ["wind_u_10m"])
        self.feed.refresh_from_db()
        offered = {key for key, _label in self.feed.surveyed_asset_keys}
        self.assertEqual(offered, {"temperature_2m", "precipitation_surface"})

    def test_maps_that_cannot_be_placed_at_all_still_stop_it(self):
        self.publish_store()
        self.upstream.why_misplaced = {"temperature_2m": "its map is not placed in degrees", "wind_u_10m": CROSSES_180}

        self.look()

        self.assertIn("not placed in degrees", HarvestFeed.objects.get(pk=self.feed.pk).upstream_refusal)

    def test_an_unreachable_upstream_records_no_refusal(self):
        self.upstream.unreachable = "timed out"

        self.look()

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).upstream_refusal, "")

    def assert_no_refusal_and_harvests_go_on(self):
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.upstream_refusal, "")
        self.harvest()
        self.assertEqual(FetchRun.objects.latest("pk").status, FetchRun.Status.COMPLETED)

    def test_a_collection_that_does_not_answer_records_no_refusal(self):
        self.publish_store()
        for is_api in (True, False):
            with self.subTest(is_api=is_api):
                self.upstream.is_api = is_api
                self.upstream.collections_unreachable = "upstream catalog answered 503"

                page = self.look()

                self.assertContains(page, "Try again")
                self.upstream.collections_unreachable = None
                self.assert_no_refusal_and_harvests_go_on()

    def test_a_store_that_does_not_open_records_no_refusal_and_offers_to_try_again(self):
        self.publish_store()
        self.upstream.store_unreadable = "it did not open for a reader with no account"

        page = self.look()

        self.assertContains(page, "it did not open for a reader with no account")
        self.assertContains(page, "Try again")
        self.assertNotContains(page, "Its harvests stop with this reason")
        self.upstream.store_unreadable = None
        self.assert_no_refusal_and_harvests_go_on()

    def test_a_store_that_does_not_open_is_not_refused_on_its_collections_word_alone(self):
        # The store was accepted for what it says of itself, over a collection that says otherwise (ADR 0052).
        self.publish_store(arrays={path: (RUN_STEP_GRID, (1, 105, 121, 121)) for path in self.arrays})
        self.upstream.store_unreadable = "it did not open for a reader with no account"

        self.look()

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).upstream_refusal, "")

    def test_a_store_whose_host_does_not_resolve_records_no_refusal(self):
        self.publish_store()
        self.upstream.addresses[urlsplit(STORE).hostname] = []

        self.look()

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).upstream_refusal, "")

    def test_a_store_that_does_not_open_leaves_an_earlier_refusal_as_it_was(self):
        self.look()
        refusal = HarvestFeed.objects.get(pk=self.feed.pk).upstream_refusal
        self.assertIn("no-such-codec", refusal)
        self.upstream.store_unreadable = "it did not open for a reader with no account"

        page = self.look()

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).upstream_refusal, refusal)
        self.assertContains(page, "harvests are still stopped")

    def test_a_collection_the_catalog_no_longer_has_is_recorded_and_stops_the_feed(self):
        self.upstream.is_api = False
        self.upstream.collections = []

        self.look()

        self.feed.refresh_from_db()
        self.assertNotEqual(self.feed.upstream_refusal, "")
        self.harvest()
        self.assertIn("upstream refused", FetchRun.objects.latest("pk").error_message)

    def test_a_store_that_does_not_answer_in_time_records_no_refusal_and_says_to_try_again(self):
        self.publish_store()
        self.upstream.store_times_out = True

        response = self.look()

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).upstream_refusal, "")
        said = " ".join(str(message) for message in response.context["messages"])
        self.assertIn("took too long to answer", said)
        self.assertIn("try again", said)


class RecheckWaitsOffTheRequestTests(StoreRecheckMixin, TestCase):
    """The survey behind a re-check runs off the request, and saving acts on
    the survey the operator saw without reading the Upstream again (#695)."""

    def setUp(self):
        super().setUp()
        self.publish_store(places=(MOVED_BUCKET,))

    def reads(self):
        return (self.upstream.roots_read, len(self.upstream.stores_opened), len(self.upstream.regions_asked))

    def test_opening_it_returns_at_once_and_says_what_it_is_waiting_on(self):
        self.hold_surveys = True

        opened = self.client.get(self.url)
        waiting = self.client.get(opened["Location"])

        self.assertEqual(opened.status_code, 302)
        self.assertEqual(self.reads(), (0, 0, 0), "nothing is read in the request")
        self.assertContains(waiting, "GeoRiva is reading the catalog")
        self.assertContains(waiting, "Waiting for GeoRiva to start the check")
        self.assertNotContains(waiting, 'name="allow_place"')

        for args in self.surveys_started:
            background_survey.run(*args)

        found = self.client.get(opened["Location"])
        self.assertEqual([place["declared"] for place in found.context["new_places"]], [MOVED_BUCKET])

    def test_the_wait_looks_again_on_its_own_without_a_script_and_stops_once_answered(self):
        self.hold_surveys = True
        waiting = self.client.get(self.client.get(self.url)["Location"])
        self.assertContains(waiting, '<meta http-equiv="refresh"')

        self.hold_surveys = False
        self.assertNotContains(self.look(), 'http-equiv="refresh"')

    def test_reloading_the_wait_starts_no_second_survey_and_opening_it_again_does(self):
        self.hold_surveys = True
        opened = self.client.get(self.url)

        for _ in range(3):
            self.client.get(opened["Location"])
        self.assertEqual(len(self.surveys_started), 1)

        self.client.get(self.url)
        self.assertEqual(len(self.surveys_started), 2, "a re-check always reads afresh")

    def test_saving_acts_on_the_survey_shown_without_reading_the_upstream_again(self):
        shown = self.look()
        before = self.reads()
        # Changed since the page was shown: what is saved is what the operator saw.
        self.publish_store(places=(GFS_BUCKET,))

        self.client.post(shown.redirect_chain[-1][0], {"allow_place": MOVED_BUCKET})

        self.assertEqual(self.reads(), before)
        pins = HarvestFeed.objects.get(pk=self.feed.pk).pinned_chunk_locations
        self.assertEqual(pins, {GFS_BUCKET: "us-east-1", MOVED_BUCKET: "us-east-1"})

    def test_a_survey_no_longer_kept_is_checked_again_not_saved_blind(self):
        shown = self.look()
        address = shown.redirect_chain[-1][0]
        token = address.rpartition("check=")[2]
        cache.delete(background_survey._key(token))
        before = self.configuration()

        response = self.client.post(address, {"allow_place": MOVED_BUCKET}, follow=True)

        self.assertEqual(self.configuration(), before)
        self.assertIn("check again", " ".join(str(message) for message in response.context["messages"]))

    def test_a_check_this_session_did_not_open_cannot_be_saved(self):
        self.look()
        elsewhere = background_survey.start(self.feed.upstream_url, self.feed.upstream_collection_id)
        before = self.configuration()

        self.client.post(f"{self.url}?check={elsewhere}", {"allow_place": MOVED_BUCKET})

        self.assertEqual(self.configuration(), before)

    def test_a_check_opened_for_one_feed_cannot_be_saved_on_another(self):
        shown = self.look()
        token = shown.redirect_chain[-1][0].rpartition("check=")[2]
        other = HarvestFeed.objects.create(
            name="Another feed",
            catalog=Catalog.objects.create(
                organisation=self.feed.catalog.organisation,
                name="GFS too",
                slug="gfs-too",
                file_format=Catalog.FileFormat.GEOTIFF,
            ),
            upstream_url=self.feed.upstream_url,
            upstream_collection_id=self.feed.upstream_collection_id,
            upstream_shape=self.feed.upstream_shape,
            store_href=STORE,
            pinned_chunk_locations={GFS_BUCKET: "us-east-1"},
        )
        url = reverse("harvest_recheck_upstream", kwargs={"pk": other.pk})

        refused = self.client.post(f"{url}?check={token}", {"allow_place": MOVED_BUCKET}, follow=True)

        self.assertEqual(HarvestFeed.objects.get(pk=other.pk).pinned_chunk_locations, {GFS_BUCKET: "us-east-1"})
        self.assertIn("not started here", " ".join(str(message) for message in refused.context["messages"]))

    def test_a_saved_check_cannot_be_saved_again(self):
        shown = self.look()
        address = shown.redirect_chain[-1][0]
        self.client.post(address, {"allow_place": MOVED_BUCKET})
        # Since then, the place was taken away again.
        HarvestFeed.objects.filter(pk=self.feed.pk).update(pinned_chunk_locations={GFS_BUCKET: "us-east-1"})

        self.client.post(address, {"allow_place": MOVED_BUCKET})

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).pinned_chunk_locations, {GFS_BUCKET: "us-east-1"})

    def test_an_older_check_left_open_in_another_tab_is_closed_by_a_save(self):
        older = self.look().redirect_chain[-1][0]
        self.answer({"allow_place": MOVED_BUCKET})
        HarvestFeed.objects.filter(pk=self.feed.pk).update(pinned_chunk_locations={GFS_BUCKET: "us-east-1"})

        self.client.post(older, {"allow_place": MOVED_BUCKET})

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).pinned_chunk_locations, {GFS_BUCKET: "us-east-1"})

    def test_a_check_whose_kept_answer_cannot_be_read_is_checked_again_not_an_error(self):
        shown = self.look()
        token = shown.redirect_chain[-1][0].rpartition("check=")[2]

        with mock.patch.object(background_survey.cache, "get", side_effect=ValueError("unpickling failed")):
            page = self.client.get(shown.redirect_chain[-1][0])

        self.assertEqual(page.status_code, 200)
        self.assertContains(page, "Try again")
        self.assertNotContains(page, token and 'name="allow_place"')

    def test_a_survey_that_never_answers_is_given_up_on_with_a_way_to_try_again(self):
        self.hold_surveys = True
        opened = self.client.get(self.url)

        with mock.patch.object(background_survey, "GIVE_UP_SECONDS", -1):
            page = self.client.get(opened["Location"])

        self.assertIn("took too long", " ".join(str(message) for message in page.context["messages"]))
        self.assertContains(page, "Try again")
        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).upstream_refusal, "")


class StaleRefusalTests(StoreRecheckMixin, TestCase):
    def test_reloading_an_older_check_does_not_record_its_refusal_again(self):
        self.publish_store(codecs={"temperature_2m": ("no-such-codec",)})
        older = self.look().redirect_chain[-1][0]
        self.publish_store()
        self.answer({})
        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).upstream_refusal, "")

        self.client.get(older)

        self.assertEqual(HarvestFeed.objects.get(pk=self.feed.pk).upstream_refusal, "")


class DecliningEverythingTests(StoreRecheckMixin, TestCase):
    def test_declining_every_proposal_changes_nothing(self):
        self.publish_store(
            href=MOVED_STORE,
            arrays={**self.arrays, "precipitation_surface": (RUN_STEP_GRID, WHOLE_FIELD)},
            places=(MOVED_BUCKET,),
        )
        before, rows = self.configuration(), self.rows()

        page = self.look()
        self.answer({})

        self.assertTrue(page.context["moved_to"] and page.context["new_places"] and page.context["new_arrays"])
        self.assertEqual(self.configuration(), before)
        self.assertEqual(self.rows(), rows)

    def test_saving_starts_the_full_pass_over_every_run_in_the_window(self):
        with self.captureOnCommitCallbacks(execute=True):
            self.answer({})

        self.run_now.assert_called_once_with()


class AForecastHarvestedBeforeItWasMarkedTests(StoreRecheckMixin, TestCase):
    """A feed set up before a forecast store's collection was made a forecast:
    the AIFS field trial's, which needs no recreating (#760)."""

    def setUp(self):
        super().setUp()
        Collection.objects.filter(pk=self.feed.collection.pk).update(is_forecast=False)

    def test_a_recheck_saved_with_nothing_to_confirm_makes_its_collection_a_forecast(self):
        self.answer({})

        self.assertTrue(Collection.objects.get(pk=self.feed.collection.pk).is_forecast)


class ConfirmedChangesReachTitilerTests(HearsStoreAnnouncements, StoreRecheckMixin, TestCase):
    def setUp(self):
        self.redis = get_redis_connection("default")
        self._sweep_redis()
        self.addCleanup(self._sweep_redis)
        super().setUp()
        self.listen_for_announcements()

    def _sweep_redis(self):
        keys = list(self.redis.scan_iter(match=f"{REMOTE_ASSETS_KEY_PREFIX}:*"))
        if keys:
            self.redis.delete(*keys)

    def published(self) -> list[dict]:
        fields = {k.decode(): v.decode() for k, v in self.redis.hgetall(variable_key(self.temperature)).items()}
        fields.pop(PUBLISHED_FIELD, None)
        return [json.loads(value) for value in fields.values()]

    def test_a_confirmed_pin_is_published_at_once(self):
        self.publish_store(places=(MOVED_BUCKET,))

        self.answer({"allow_place": MOVED_BUCKET, "forget_place": GFS_BUCKET})

        self.assertEqual([entry["chunk_locations"] for entry in self.published()], [{MOVED_BUCKET: "us-east-1"}] * 2)

    def test_an_adopted_address_is_published_once_the_harvest_has_rewritten_the_rows(self):
        self.publish_store(href=MOVED_STORE)

        self.answer({"adopt_store": MOVED_STORE})
        self.feed.refresh_from_db()
        self.harvest()

        self.assertEqual({entry["store"] for entry in self.published()}, {MOVED_STORE})

    def test_a_confirmed_pin_is_announced_so_running_workers_open_the_store_under_it(self):
        self.publish_store(places=(MOVED_BUCKET,))

        self.answer({"allow_place": MOVED_BUCKET, "forget_place": GFS_BUCKET})

        self.assertEqual(self.heard(), [variable_key(self.temperature)])

    def test_an_adopted_address_is_announced_once_the_harvest_has_rewritten_the_rows(self):
        self.publish_store(href=MOVED_STORE)

        self.answer({"adopt_store": MOVED_STORE})
        self.assertEqual(self.heard(), [], "nothing is published until the harvest rewrites the rows")
        self.feed.refresh_from_db()
        self.harvest()

        self.assertEqual(self.heard(), [variable_key(self.temperature)])

    def test_a_recheck_that_changes_nothing_announces_nothing(self):
        self.answer({})

        self.assertEqual(self.heard(), [])


class ChangedValuesTests(StoreRecheckMixin, TestCase):
    """An array whose extra axis offers other values than it did (#830)."""

    dimensions = {
        **StoreRecheckMixin.dimensions,
        "statistic": CubeDimension("statistic", kind="other", size=2, values=("mean", "p90")),
    }
    arrays = {
        "temperature_2m": (("init_time", "statistic", "lead_time", "latitude", "longitude"), (1, *WHOLE_FIELD)),
        "wind_u_10m": (RUN_STEP_GRID, WHOLE_FIELD),
    }

    def setUp(self):
        super().setUp()
        statistic = {"name": "statistic", "values": ["mean", "p50"], "unit": ""}
        HarvestFeed.objects.filter(pk=self.feed.pk).update(
            surveyed_assets=[{"key": "temperature_2m", "title": "", "selectable": [statistic]}, {"key": "wind_u_10m"}]
        )
        VariableMapping.objects.filter(variable=self.temperature).update(selection={"statistic": "p50"})

    def test_an_array_whose_values_changed_is_put_to_the_operator(self):
        page = self.look()

        self.assertEqual([array.path for array in page.context["changed_arrays"]], ["temperature_2m"])
        self.assertContains(page, "offers other values")

    def test_a_mapped_value_no_longer_offered_is_named(self):
        page = self.look()

        self.assertEqual(page.context["lost_selections"], ["Temperature-2M (statistic p50)"])
        self.assertContains(page, "statistic p50")

    def test_on_their_yes_the_mapping_offers_the_new_values(self):
        self.answer({"offer_arrays": "1"})

        feed = HarvestFeed.objects.get(pk=self.feed.pk)
        self.assertEqual(feed.surveyed_selectable["temperature_2m"][0]["values"], ["mean", "p90"])
