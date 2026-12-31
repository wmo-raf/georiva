"""
The Harvest Feed Wizard: a Harvest feed from an Upstream's address and nothing
else an operator must already know (ADR 0042 §2, §9).

Driven through the wizard's own pages, as an operator signed in to an
organisation's admin. The only fake is the Upstream.
"""

import re
from datetime import UTC, datetime
from unittest import mock

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from django_celery_beat.models import PeriodicTask

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.harvest import background_survey, tasks, wizard_views
from georiva.harvest.models import HarvestFeed, VariableMapping
from georiva.harvest.testing import FakeUpstream
from georiva.harvest.upstream import AssetProbe, UpstreamAsset, UpstreamCollection, parse_collection
from georiva.ingestion.models import PushFeed
from georiva.organisations.testing import dial_org, make_organisation
from georiva.sources.models import FetchRun

from .support import HarvestFeedMixin, RecheckPages

User = get_user_model()

ADDRESS = "https://stac.upstream.example/api"
COG = "image/tiff; application=geotiff; profile=cloud-optimized"
BUCKET = "deafrica-input-datasets"
BUCKET_HOST = "deafrica-input-datasets.s3.af-south-1.amazonaws.com"


def month(n: int) -> datetime:
    return datetime(2026, n, 15, tzinfo=UTC)


def step(n: int) -> str:
    return reverse(f"harvest_wizard_step{n}")


def wizard_copy(page) -> str:
    """The wizard's own words on a page: without its CSRF tokens — 64 random
    letters and digits, which sooner or later spell any short word ("S3") —
    and without its technical details, which quote addresses and libraries
    word for word for whoever supports the operator (#825)."""
    html = page.content.decode()
    html = re.sub(r'<details class="hwiz-technical">.*?</details>', "", html, flags=re.S)
    return re.sub(r"\b[A-Za-z0-9]{64}\b", "", html[html.index("hwiz-progress") :])


class WizardMixin:
    """An operator, and an Upstream shaped like Digital Earth Africa's CHIRPS:
    one image a month, named by `s3://`, with no statistics."""

    def setUp(self):
        super().setUp()
        self.organisation = make_organisation()
        self.upstream = FakeUpstream("rainfall_chirps_monthly", title="CHIRPS monthly rainfall")
        self.upstream.regions[BUCKET] = "af-south-1"
        for n in (1, 2, 3):
            self.add_month(n)
        self.upstream.probes[self.https_href(1)] = AssetProbe(
            readable=True, tiled=True, overviews=True, crs="EPSG:4326", value_min=0.4, value_max=287.3
        )
        for method in ("survey_client", "upstream_client"):
            patcher = mock.patch.object(HarvestFeed, method, lambda feed: self.upstream)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.run_now = self.enterContext(mock.patch.object(HarvestFeed, "run_now"))
        # A collection's survey runs off the request (#667): here, as it is dispatched,
        # unless a test holds it to look at the wait.
        self.surveys_started: list[tuple] = []
        self.hold_surveys = False
        self.enterContext(
            mock.patch.object(tasks.survey_upstream_collection, "delay", side_effect=self.dispatch_survey)
        )
        self.mm, _ = Unit.objects.get_or_create(name="Millimetre", symbol="mm")

        self.client.force_login(User.objects.create_superuser("op", "op@test.com", "pw"))
        dial_org(self.client)

    def add_month(self, n, key="rainfall", href=None, **asset):
        fields = {"media_type": COG, "title": "Monthly rainfall", "unit": "mm", "nodata": -9999.0, **asset}
        href = href or f"s3://{BUCKET}/rainfall_chirps_monthly/chirps-v2.0_2026.{n:02d}.tif"
        self.upstream.add_item(month(n), {key: UpstreamAsset(href=href, **fields)}, id=f"{key}-{n}")

    @staticmethod
    def https_href(n):
        return f"https://{BUCKET_HOST}/rainfall_chirps_monthly/chirps-v2.0_2026.{n:02d}.tif"

    def dispatch_survey(self, *args):
        self.surveys_started.append(args)
        if not self.hold_surveys:
            background_survey.run(*args)

    def finish_held_surveys(self):
        for args in self.surveys_started:
            background_survey.run(*args)

    # The steps, each as an operator takes it.

    def forget_the_wizard(self):
        """Start the wizard afresh: what it surveyed in this session is otherwise reused."""
        session = self.client.session
        session.pop(wizard_views._SESSION_KEY, None)
        session.save()

    def give_address(self, address=ADDRESS):
        return self.client.post(step(1), {"upstream_url": address})

    def pick_collection(self, collection_id="rainfall_chirps_monthly"):
        return self.client.post(step(2), {"collection_id": collection_id})

    def open_page(self, n) -> dict:
        """What the form of step `n`, opened now, says of itself when it is sent; nothing when the step has no form."""
        page = self.client.get(step(n))
        return dict(re.findall(r'<input type="hidden" name="(wizard_\w+)" value="([^"]*)">', page.content.decode()))

    def post_page(self, n, data, url=None):
        """Send step `n`'s form, as opened just now unless `data` says which page it was."""
        shown = {} if "wizard_page" in data else self.open_page(n)
        return self.client.post(url or step(n), {**shown, **data})

    def choose_images(self, **changes):
        data = {"use_0": "on", "name_0": "Rainfall", "unit_0": self.mm.pk, "low_0": "0", "high_0": "300"}
        data["allow_0"] = "on"
        data.update(changes)
        return self.post_page(4, {name: value for name, value in data.items() if value is not None})

    def save(self, **changes):
        data = {
            "feed_name": "CHIRPS from Digital Earth Africa",
            "catalog_mode": "create",
            "new_catalog_name": "CHIRPS (remote)",
            "new_catalog_slug": "dea-chirps",
            "window_start": "2024-01-01",
            "window_end": "",
            "interval_minutes": "1440",
        }
        data.update(changes)
        with self.captureOnCommitCallbacks(execute=True):
            return self.post_page(5, data)

    def reach_step(self, n):
        """Take every step before step `n`."""
        taken = [self.give_address, self.pick_collection, lambda: self.client.get(step(3)), self.choose_images]
        for take in taken[: n - 1]:
            take()

    def errors(self, response):
        return " ".join(str(message) for message in response.context["messages"])


class WizardSetsUpAFeedTests(WizardMixin, TestCase):
    def test_an_operator_with_only_an_address_reaches_a_saved_feed(self):
        self.assertRedirects(self.give_address(), step(2))
        self.assertContains(self.client.get(step(2)), "CHIRPS monthly rainfall")
        self.assertRedirects(self.pick_collection(), step(3))
        self.assertContains(self.client.get(step(3)), "GeoRiva can show")
        self.assertContains(self.client.get(step(4)), BUCKET_HOST)
        self.assertRedirects(self.choose_images(), step(5))
        response = self.save()

        feed = HarvestFeed.objects.get()
        self.assertRedirects(response, reverse("data_feed_detail", kwargs={"pk": feed.pk}))
        self.assertEqual((feed.name, feed.upstream_url), ("CHIRPS from Digital Earth Africa", ADDRESS))
        self.assertEqual(feed.upstream_collection_id, "rainfall_chirps_monthly")
        self.assertEqual((feed.window_start, feed.window_end), (datetime(2024, 1, 1, tzinfo=UTC), None))
        self.assertEqual(feed.interval_minutes, 1440)
        self.assertEqual(feed.pinned_buckets, {BUCKET: BUCKET_HOST})
        self.assertEqual(feed.surveyed_assets, [{"key": "rainfall", "title": "Monthly rainfall"}])

        catalog = feed.catalog
        self.assertEqual((catalog.organisation, catalog.slug), (self.organisation, "dea-chirps"))
        self.assertEqual(catalog.name, "CHIRPS (remote)")
        collection = feed.collection
        self.assertEqual((collection.catalog, collection.slug), (catalog, "rainfall_chirps_monthly"))
        variable = Variable.objects.get(collection=collection)
        self.assertEqual((variable.slug, variable.name, variable.unit), ("rainfall", "Rainfall", self.mm))
        self.assertEqual((variable.value_min, variable.value_max), (0.0, 300.0))
        self.assertEqual(feed.mapped_variables(collection), {"rainfall": variable})

    def test_the_first_harvest_starts_as_the_feed_is_saved_and_it_is_scheduled(self):
        self.reach_step(5)
        self.save()

        self.run_now.assert_called_once_with()
        feed = HarvestFeed.objects.get()
        self.assertTrue(PeriodicTask.objects.filter(args=f"[{feed.pk}]").exists())

    def test_the_feed_it_saves_harvests(self):
        self.reach_step(5)
        self.save()
        feed = HarvestFeed.objects.get()

        from georiva.harvest.harvester import harvest

        result = harvest(feed, upstream=self.upstream)

        self.assertEqual((result.indexed, result.rejected), (3, 0))
        self.assertEqual(FetchRun.objects.get().status, FetchRun.Status.COMPLETED)

    def test_each_kind_of_image_is_a_card_with_its_own_show_box(self):
        self.reach_step(4)

        page = self.client.get(step(4))

        self.assertContains(page, 'data-settings="0"')
        self.assertContains(page, 'class="gr-map-settings-card__use"')
        self.assertContains(page, '<label class="w-field__label" for="low_0">Lowest value</label>', html=True)

    def test_the_operator_is_shown_names_units_and_a_range_they_did_not_type(self):
        self.reach_step(4)

        (row,) = self.client.get(step(4)).context["rows"]

        self.assertEqual((row["name"], row["unit_id"]), ("Monthly rainfall", self.mm.pk))
        # From the Sample item's file, rounded outward to bounds worth colouring by.
        self.assertEqual((row["low"], row["high"]), (0.0, 300.0))
        self.assertTrue(row["use"])

    def test_the_unit_the_files_declare_is_the_source_unit_shown_and_not_asked(self):
        self.reach_step(4)

        page = self.client.get(step(4))

        (row,) = page.context["rows"]
        self.assertEqual(row["source_unit"], self.mm)
        self.assertNotContains(page, 'name="source_unit_0"')
        self.assertTrue(row["water"], "rainfall is water: proposed for the operator to confirm")

    def test_the_variable_is_saved_with_the_files_unit_and_the_served_unit_picked(self):
        metres = Unit.objects.get(symbol="m")
        self.reach_step(4)

        # A source unit posted beside one the files declare is not the operator's to give.
        self.choose_images(unit_0=metres.pk, source_unit_0=metres.pk, low_0="0", high_0="0.3")
        self.save()

        variable = Variable.objects.get()
        self.assertEqual((variable.source_unit, variable.unit), (self.mm, metres))
        self.assertEqual((variable.value_min, variable.value_max), (0.0, 300.0), "kept in the files' unit")

    def test_files_that_declare_no_unit_have_the_operator_say_what_their_values_are_in(self):
        self.upstream.items = []
        for n in (1, 2, 3):
            self.add_month(n, unit="")
        self.reach_step(4)

        page = self.client.get(step(4))

        self.assertIsNone(page.context["rows"][0]["source_unit"])
        self.assertContains(page, 'name="source_unit_0"')
        self.assertIn("Say which unit the provider", self.errors(self.choose_images()))
        self.assertRedirects(self.choose_images(source_unit_0=self.mm.pk), step(5))
        self.save()
        self.assertEqual(Variable.objects.get().source_unit, self.mm)

    def test_the_catalog_short_name_offered_is_one_the_form_accepts(self):
        # An upstream id often has underscores; a catalog's short name has none.
        self.upstream.collections_unreachable = "upstream catalog did not answer JSON for …/collections"
        self.reach_step(5)

        form = self.client.get(step(5)).context["form"]

        self.assertEqual(form["new_catalog_name"], "rainfall_chirps_monthly")
        self.assertEqual(form["new_catalog_slug"], "rainfall-chirps-monthly")

    def test_no_page_uses_a_word_an_operator_must_look_up(self):
        pages = [self.client.get(step(1))]
        self.give_address()
        pages.append(self.client.get(step(2)))
        self.pick_collection()
        pages += [self.client.get(step(3)), self.client.get(step(4))]
        self.choose_images()
        pages.append(self.client.get(step(5)))

        for number, page in enumerate(pages, start=1):
            body = wizard_copy(page)
            for jargon in ("STAC", "S3", "s3://", "COG", "bucket", "allowlist", "asset"):
                # The example address on step 1 is a real catalog's, and spells its own path.
                self.assertNotIn(jargon, body.replace("explorer.digitalearth.africa/stac", ""), f"step {number}")

    def test_a_catalog_whose_collections_are_known_by_id_alone_says_so(self):
        self.upstream.collections_unreachable = "upstream catalog did not answer JSON for …/collections"
        self.give_address()

        response = self.client.get(step(2))

        self.assertContains(response, "rainfall_chirps_monthly")
        self.assertContains(response, "without titles")

    def test_an_existing_unclaimed_catalog_can_be_harvested_into(self):
        catalog = Catalog.objects.create(
            organisation=self.organisation, name="Rainfall", slug="rainfall", file_format=Catalog.FileFormat.GEOTIFF
        )
        self.reach_step(5)

        self.assertContains(self.client.get(step(5)), "Rainfall (rainfall)")
        self.save(catalog_mode="select", catalog_id=str(catalog.pk))

        self.assertEqual(HarvestFeed.objects.get().catalog, catalog)
        self.assertEqual(Catalog.objects.count(), 1)

    def test_a_variable_curated_beforehand_is_never_overwritten(self):
        catalog = Catalog.objects.create(
            organisation=self.organisation, name="Rainfall", slug="rainfall", file_format=Catalog.FileFormat.GEOTIFF
        )
        collection = Collection.objects.create(catalog=catalog, name="Tuned", slug="rainfall_chirps_monthly")
        tuned = Variable.objects.create(
            collection=collection,
            slug="rainfall",
            name="Hand-tuned rain",
            source_unit=self.mm,
            unit=self.mm,
            value_min=0,
            value_max=50,
        )
        self.reach_step(5)

        self.save(catalog_mode="select", catalog_id=str(catalog.pk))

        tuned.refresh_from_db()
        self.assertEqual((tuned.name, tuned.value_max), ("Hand-tuned rain", 50.0))
        self.assertEqual(VariableMapping.objects.get().variable, tuned)
        self.assertEqual(Collection.objects.get().name, "Tuned")


class WizardStopsWhereItMustTests(WizardMixin, TestCase):
    def test_an_address_that_is_not_one_is_refused(self):
        for address in ("", "ftp://files.example/catalog", "not an address"):
            with self.subTest(address=address):
                response = self.give_address(address)

                self.assertEqual(response.status_code, 200)
                self.assertIn("web address", self.errors(response))

    def test_a_catalog_that_cannot_be_read_without_an_account_is_refused_with_why(self):
        self.upstream.unreachable = "upstream catalog answered 401 for https://stac.upstream.example/api"

        response = self.give_address()

        self.assertEqual(response.status_code, 200)
        self.assertIn("answered 401", self.errors(response))
        self.assertIn("without an account", self.errors(response))

    def test_a_catalog_of_plain_files_that_links_to_no_collection_is_refused_in_plain_words(self):
        self.upstream.is_api = False
        self.upstream.collections = []

        response = self.give_address()

        self.assertIn("cannot be searched by time", self.errors(response))

    def test_a_collection_of_plain_item_files_in_a_catalog_of_plain_files_ends_at_step_three(self):
        # Its collections are offered now; one that is items and no store is refused as it always was.
        self.upstream.is_api = False

        self.assertRedirects(self.give_address("https://stac.upstream.example/catalog.json"), step(2))
        self.assertRedirects(self.pick_collection(), step(3))

        found = self.client.get(step(3))
        self.assertContains(found, "GeoRiva cannot show")
        self.assertContains(found, "cannot be searched by time")
        self.assertRedirects(self.client.get(step(4)), step(3))
        self.assertFalse(HarvestFeed.objects.exists())

    def test_a_collection_the_catalog_does_not_have_cannot_be_picked(self):
        self.give_address()

        response = self.pick_collection("era5-land")

        self.assertIn("choose a collection", self.errors(response))

    def test_a_collection_that_cannot_be_harvested_ends_at_step_three_with_its_reason(self):
        # Scenes: each item covers another place.
        self.upstream.items = []
        for n in (1, 2):
            scene = {"red": UpstreamAsset(href=f"https://stac.upstream.example/{n}.tif", media_type=COG)}
            self.upstream.add_item(month(n), scene, bbox=[30.0 + n, -5.0, 31.0 + n, -4.0])
        self.give_address()
        self.pick_collection()

        found = self.client.get(step(3))

        self.assertContains(found, "GeoRiva cannot show")
        self.assertContains(found, "split across several items")
        self.assertNotContains(found, step(4))
        # And there is no way round it.
        self.assertRedirects(self.client.get(step(4)), step(3))
        self.assertRedirects(self.choose_images(), step(3))
        self.assertRedirects(self.client.get(step(5)), step(4), fetch_redirect_response=False)
        self.assertFalse(HarvestFeed.objects.exists())
        self.assertFalse(Catalog.objects.exists())

    def test_a_data_store_ends_at_step_three_too(self):
        self.upstream.is_api = False
        self.upstream.is_collection_document = True
        self.upstream.items = []
        self.upstream.collections = [
            UpstreamCollection(
                id="noaa-gfs-forecast",
                title="NOAA GFS forecast",
                assets={
                    "icechunk": UpstreamAsset(
                        href="https://b.example/gfs.icechunk", media_type="application/x-icechunk"
                    )
                },
            )
        ]
        self.give_address("https://stac.upstream.example/noaa-gfs-forecast/collection.json")
        self.pick_collection("noaa-gfs-forecast")

        self.assertContains(self.client.get(step(3)), "one data store")

    def test_a_step_cannot_be_reached_before_the_ones_it_depends_on(self):
        self.assertRedirects(self.client.get(step(2)), step(1))
        self.assertRedirects(self.client.get(step(3)), step(1))
        self.assertRedirects(self.client.get(step(4)), step(1))
        self.assertRedirects(self.client.get(step(5)), step(1))

    def test_a_new_address_forgets_what_was_found_at_the_last(self):
        self.reach_step(5)

        self.give_address("https://another.example/api")

        self.assertRedirects(self.client.get(step(5)), step(1))


class WizardDoesNotWaitOnTheRequestTests(WizardMixin, TestCase):
    """A collection's survey runs off the request, and the wizard says what it
    is waiting on; what a survey found is kept for the wizard session (#667)."""

    def rows(self):
        return [model.objects.count() for model in (HarvestFeed, Catalog, Collection, Variable, VariableMapping)]

    def test_picking_a_collection_starts_a_survey_and_step_three_says_what_it_waits_on(self):
        self.hold_surveys = True
        self.give_address()

        self.assertRedirects(self.pick_collection(), step(3))

        waiting = self.client.get(step(3))
        self.assertContains(waiting, "GeoRiva is reading the catalog")
        self.assertContains(waiting, "CHIRPS monthly rainfall")
        self.assertNotContains(waiting, step(4))
        self.assertRedirects(self.client.get(step(4)), step(3))

        self.finish_held_surveys()

        self.assertContains(self.client.get(step(3)), "GeoRiva can show")

    def test_a_survey_not_yet_started_says_so_and_not_that_it_is_reading(self):
        self.hold_surveys = True
        self.give_address()
        self.pick_collection()

        waiting = self.client.get(step(3))

        self.assertContains(waiting, "Waiting for GeoRiva to start the check")
        self.assertNotContains(waiting, "Reading the catalog…")

    def test_picking_the_same_collection_while_it_is_checked_starts_no_second_survey(self):
        self.hold_surveys = True
        self.give_address()
        self.pick_collection()
        self.client.get(step(2))

        self.assertRedirects(self.pick_collection(), step(3))

        self.assertEqual(len(self.surveys_started), 1)

    def test_the_wait_names_the_part_of_the_survey_it_has_reached(self):
        self.hold_surveys = True
        self.give_address()
        self.pick_collection()
        ((token, *_rest),) = self.surveys_started
        background_survey._put(token, state=background_survey.CHECKING, waiting_on="Opening the provider's data store")

        self.assertContains(self.client.get(step(3)), "Opening the provider&#x27;s data store")

    def test_the_wait_looks_again_on_its_own_without_a_script_and_stops_once_answered(self):
        self.hold_surveys = True
        self.give_address()
        self.pick_collection()

        self.assertContains(self.client.get(step(3)), '<meta http-equiv="refresh"')

        self.finish_held_surveys()
        self.assertNotContains(self.client.get(step(3)), 'http-equiv="refresh"')

    def test_reloading_the_wait_starts_no_second_survey(self):
        self.hold_surveys = True
        self.give_address()
        self.pick_collection()

        for _ in range(3):
            self.client.get(step(3))

        self.assertEqual(len(self.surveys_started), 1)

    def test_a_survey_writes_nothing(self):
        before = self.rows()
        self.give_address()
        self.pick_collection()
        self.client.get(step(3))

        self.assertEqual(self.rows(), before)

    def test_reloading_or_going_back_a_step_does_not_read_the_upstream_again(self):
        self.upstream.collections.append(UpstreamCollection(id="rainfall_chirps_daily", title="CHIRPS daily"))
        self.give_address()
        self.pick_collection()
        self.client.get(step(3))
        read = (self.upstream.roots_read, len(self.upstream.probed), len(self.upstream.windows_asked))

        self.client.get(step(3))
        self.client.get(step(2))
        self.give_address()
        self.assertRedirects(self.pick_collection(), step(3))
        self.assertContains(self.client.get(step(3)), "GeoRiva can show")

        self.assertEqual((self.upstream.roots_read, len(self.upstream.probed), len(self.upstream.windows_asked)), read)
        self.assertEqual(len(self.surveys_started), 1)

    def test_a_collection_surveyed_earlier_in_the_session_is_not_surveyed_again(self):
        self.upstream.collections.append(UpstreamCollection(id="rainfall_chirps_daily", title="CHIRPS daily"))
        self.give_address()
        self.pick_collection()
        self.client.get(step(3))
        self.pick_collection("rainfall_chirps_daily")
        self.client.get(step(3))

        self.pick_collection()

        self.assertContains(self.client.get(step(3)), "GeoRiva can show")
        self.assertEqual(len(self.surveys_started), 2)

    def test_a_survey_that_never_answers_is_given_up_on_with_a_way_to_try_again(self):
        self.hold_surveys = True
        self.give_address()
        self.pick_collection()

        with mock.patch.object(background_survey, "GIVE_UP_SECONDS", -1):
            page = self.client.get(step(3))

        self.assertIn("took too long", self.errors(page))
        self.assertContains(page, "Try again")
        self.assertContains(page, 'name="collection_id" value="rainfall_chirps_monthly"')

    def test_a_timed_out_read_is_a_plain_message_with_a_retry_and_creates_nothing(self):
        before = self.rows()
        self.give_address()
        self.upstream.times_out = "upstream catalog did not answer within 30 seconds"
        self.pick_collection()

        page = self.client.get(step(3))

        self.assertIn("took too long to answer", self.errors(page))
        self.assertIn("Nothing was set up", self.errors(page))
        self.assertContains(page, "Try again")
        self.assertEqual(self.rows(), before)

        self.upstream.times_out = None
        self.assertRedirects(self.pick_collection(), step(3))
        self.assertContains(self.client.get(step(3)), "GeoRiva can show", msg_prefix="tried again, it is read afresh")

    def test_a_store_that_does_not_answer_in_time_is_a_retry_not_a_refusal(self):
        self.upstream = FakeUpstream("noaa-gfs-forecast-virtual", title="NOAA GFS forecast")
        self.upstream.is_api = False
        self.upstream.become_store(STORE, FORECAST, {"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440))})
        self.upstream.store_times_out = True
        self.give_address(STATIC)
        self.pick_collection("noaa-gfs-forecast-virtual")

        page = self.client.get(step(3))

        self.assertIn("took too long to answer", self.errors(page))
        self.assertNotContains(page, "They may need an account")
        self.assertContains(page, "Try again")
        self.assertFalse(HarvestFeed.objects.exists())

    def test_a_store_that_does_not_answer_in_time_shows_what_was_under_way_in_its_technical_details(self):
        self.upstream = FakeUpstream("noaa-gfs-forecast-virtual", title="NOAA GFS forecast")
        self.upstream.is_api = False
        self.upstream.become_store(STORE, FORECAST, {"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440))})
        self.upstream.store_times_out = True
        self.upstream.store_detail = "Gave up after 170 s, while it was sending its table of contents."
        self.give_address(STATIC)
        self.pick_collection("noaa-gfs-forecast-virtual")

        page = self.client.get(step(3))

        self.assertContains(page, "Technical details")
        self.assertContains(page, STORE)
        self.assertContains(page, "while it was sending its table of contents")

    def test_a_catalog_that_does_not_answer_in_time_at_step_one_offers_to_try_again(self):
        self.upstream.times_out = "upstream catalog did not answer within 30 seconds"

        page = self.give_address()

        self.assertEqual(page.status_code, 200)
        self.assertIn("took too long to answer", self.errors(page))
        self.assertContains(page, "Try again")
        self.assertContains(page, ADDRESS)
        self.assertEqual(self.rows()[0], 0)


#: A collection as stac.dynamical.org describes one, trimmed: a store of its
#: own, a cube, and facts its publisher states in words in its `summaries`.
DYNAMICAL_SHAPED = {
    "type": "Collection",
    "id": "noaa-gfs-forecast",
    "title": "NOAA GFS forecast",
    "description": (
        "## About\n\nWeather **forecasts** from the [Global Forecast System](https://example.org/gfs) "
        "operated by NOAA NWS NCEP.\n\nRuns four times a day."
    ),
    "license": "CC-BY-4.0",
    "keywords": ["weather", "forecast", "GFS", "weather", "NOAA", "global"],
    "providers": [
        {"name": "dynamical.org", "roles": ["processor", "host"]},
        {"name": "NOAA NWS NCEP", "roles": ["producer"]},
    ],
    "extent": {
        "spatial": {"bbox": [[-180.0, -90.0, 179.75, 90.0]]},
        "temporal": {"interval": [["2021-05-01T00:00:00Z", None]]},
    },
    "summaries": {
        "spatial_resolution": ["0.25 degrees (~20km)"],
        "time_resolution": ["Forecasts initialized every 6 hours"],
        "forecast_domain": ["Forecast lead time 0-384 hours (0-16 days) ahead"],
        "platform": ["one", "two"],
        "gsd": {"minimum": 1, "maximum": 2},
    },
    "assets": {
        "icechunk": {
            "href": "s3://dynamical-noaa-gfs/noaa-gfs-forecast/v0.2.7.icechunk",
            "type": "application/x-icechunk",
        }
    },
    "cube:dimensions": {"latitude": {"type": "spatial", "axis": "y"}},
    "cube:variables": {"temperature_2m": {"dimensions": ["latitude"]}, "wind_u_10m": {"dimensions": ["latitude"]}},
}


class WizardShowsEachCollectionAsACardTests(WizardMixin, TestCase):
    """Step 2 lists each collection as a card of what the catalog says of it (#821)."""

    def card(self, page, collection_id):
        return next(c for c in page.context["collections"] if c["id"] == collection_id)

    def test_a_described_collection_shows_what_its_catalog_says_of_it(self):
        self.upstream.collections.append(parse_collection(DYNAMICAL_SHAPED))
        self.give_address()

        page = self.client.get(step(2))
        card = self.card(page, "noaa-gfs-forecast")

        self.assertContains(page, "Data store · 2 variables")
        self.assertContains(page, "CC-BY-4.0")
        self.assertContains(page, "Ongoing")
        self.assertContains(page, "2021-05-01 → now")
        self.assertContains(page, "Global")
        self.assertEqual(card["producer"], "NOAA NWS NCEP")
        self.assertEqual(
            card["facts"],
            [
                ["Spatial resolution", "0.25 degrees (~20km)"],
                ["Time resolution", "Forecasts initialized every 6 hours"],
            ],
        )
        # The rest of what the publisher states waits behind "More"; ranges and lists are not stated facts.
        self.assertEqual(card["more_facts"], [["Forecast domain", "Forecast lead time 0-384 hours (0-16 days) ahead"]])
        self.assertEqual(card["keywords"], ["weather", "forecast", "GFS", "NOAA"])

    def test_a_description_is_shown_as_plain_text(self):
        self.upstream.collections.append(parse_collection(DYNAMICAL_SHAPED))
        self.give_address()

        page = self.client.get(step(2))
        card = self.card(page, "noaa-gfs-forecast")

        self.assertEqual(
            card["summary"], "Weather forecasts from the Global Forecast System operated by NOAA NWS NCEP."
        )
        self.assertEqual(card["details"], "Runs four times a day.")
        self.assertNotContains(page, "https://example.org/gfs")
        self.assertNotContains(page, "**forecasts**")

    def test_the_filter_finds_a_collection_by_who_makes_it_and_its_keywords(self):
        self.upstream.collections.append(parse_collection(DYNAMICAL_SHAPED))
        self.give_address()

        card = self.card(self.client.get(step(2)), "noaa-gfs-forecast")

        self.assertIn("noaa nws ncep", card["search"])
        self.assertIn("forecast", card["search"])

    def test_a_regional_collection_shows_its_extent_and_not_global(self):
        extent = {"spatial": {"bbox": [[21.84, -11.76, 51.42, 23.16]]}}
        regional = {**DYNAMICAL_SHAPED, "id": "east-africa", "extent": extent}
        self.upstream.collections.append(parse_collection(regional))
        self.give_address()

        page = self.client.get(step(2))
        card = self.card(page, "east-africa")

        self.assertFalse(card["global"])
        self.assertContains(page, "21.8°, -11.8° → 51.4°, 23.2°")
        self.assertEqual((card["start"], card["ongoing"]), ("", False))

    def test_a_collection_known_by_id_alone_shows_only_its_id(self):
        self.upstream.collections_unreachable = "upstream catalog did not answer JSON for …/collections"
        self.give_address()

        page = self.client.get(step(2))
        card = self.card(page, "rainfall_chirps_monthly")

        self.assertEqual(card["title"], "rainfall_chirps_monthly")
        self.assertFalse(card["store"] or card["facts"] or card["producer"] or card["summary"])
        self.assertNotContains(page, '<dl class="gr-collection-card__facts"')

    def test_a_wizard_begun_before_cards_still_shows_its_collections_and_can_pick_one(self):
        self.give_address()
        session = self.client.session
        session[wizard_views._SESSION_KEY]["collections"] = [
            {"id": "rainfall_chirps_monthly", "title": "CHIRPS monthly rainfall"}
        ]
        session.save()

        page = self.client.get(step(2))

        self.assertContains(page, "CHIRPS monthly rainfall")
        self.assertContains(page, 'data-search="chirps monthly rainfall rainfall_chirps_monthly"')
        self.assertRedirects(self.pick_collection(), step(3))

    def test_the_footer_names_the_collection_chosen_once_there_is_one(self):
        self.upstream.collections.append(parse_collection(DYNAMICAL_SHAPED))
        self.give_address()

        self.assertRegex(self.status(self.client.get(step(2))), r"footer__container--hidden")

        self.pick_collection("noaa-gfs-forecast")
        status = self.status(self.client.get(step(2)))

        self.assertNotIn("footer__container--hidden", status)
        self.assertIn("Chosen collection", status)
        self.assertIn('<strong class="hwiz-status__title" title="NOAA GFS forecast">NOAA GFS forecast</strong>', status)

    @staticmethod
    def status(page):
        """The footer's status tab, as the page renders it."""
        return re.search(r'<div id="hwiz-status".*?</div>', page.content.decode(), re.S).group(0)

    def test_the_only_collection_is_already_chosen(self):
        self.give_address()

        page = self.client.get(step(2)).content.decode()

        self.assertRegex(page, r'value="rainfall_chirps_monthly"[^>]*\bchecked\b')


STATIC = "https://stac.upstream.example/catalog.json"
STORE = "https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast-virtual/v0.1.0.icechunk"
STORE_HOST = "dynamical-noaa-gfs.s3.us-west-2.amazonaws.com"
FORECAST = {"init_time": None, "lead_time": 209, "latitude": 721, "longitude": 1440}
RUN_STEP_GRID = ("init_time", "lead_time", "latitude", "longitude")


class WizardGivesAVerdictOnAStoreTests(WizardMixin, TestCase):
    """An Upstream like stac.dynamical.org: plain files, no API, and every
    collection one store (ADR 0044 §1, §5, §12). The verdict on each; where the
    wizard goes from an accepting one is `test_harvest_wizard_store`."""

    def setUp(self):
        super().setUp()
        self.upstream = FakeUpstream("noaa-gfs-forecast-virtual", title="NOAA GFS forecast")
        self.upstream.is_api = False
        by_place = UpstreamCollection(id="noaa-gfs-forecast", title="NOAA GFS forecast, by place")
        self.upstream.collections.append(by_place)

    def store(self, chunks=(1, 1, 721, 1440), **kwargs):
        arrays = {
            "temperature_2m": (RUN_STEP_GRID, chunks),
            "wind_u_10m": (RUN_STEP_GRID, chunks),
            "init_time": (("init_time",), (1024,)),
        }
        gribberish = {name: ("scale_offset", "gribberish") for name in ("temperature_2m", "wind_u_10m")}
        self.upstream.become_store(
            STORE,
            FORECAST,
            arrays,
            codecs=kwargs.pop("codecs", gribberish),
            chunk_locations=("s3://noaa-gfs-bdp-pds/",),
            s3_href="s3://dynamical-noaa-gfs/noaa-gfs-forecast-virtual/v0.1.0.icechunk/",
            **kwargs,
        )

    def reach_verdict(self):
        self.assertRedirects(self.give_address(STATIC), step(2))
        self.assertRedirects(self.pick_collection("noaa-gfs-forecast-virtual"), step(3))
        return self.client.get(step(3))

    def assert_nothing_was_made(self):
        self.assertFalse(HarvestFeed.objects.exists())
        self.assertFalse(Catalog.objects.exists())
        self.assertFalse(Collection.objects.exists())
        self.run_now.assert_not_called()

    def assert_no_way_on(self, page):
        self.assertNotContains(page, step(4))
        self.assertRedirects(self.client.get(step(4)), step(3))
        self.assertRedirects(self.choose_images(), step(3))
        self.assertRedirects(self.client.get(step(5)), step(4), fetch_redirect_response=False)
        self.assertRedirects(self.save(), step(4), fetch_redirect_response=False)

    def test_a_catalog_with_no_api_lists_its_collections_in_step_two(self):
        self.store()

        self.assertRedirects(self.give_address(STATIC), step(2))

        page = self.client.get(step(2))
        self.assertContains(page, "holds 2 collections")
        self.assertEqual(
            [(c["title"], c["id"]) for c in page.context["collections"]],
            [("NOAA GFS forecast", "noaa-gfs-forecast-virtual"), ("NOAA GFS forecast, by place", "noaa-gfs-forecast")],
        )

    def test_a_map_shaped_store_that_decodes_gets_an_accepting_verdict(self):
        self.store()

        page = self.reach_verdict()

        self.assertContains(page, "GeoRiva can draw maps from “NOAA GFS forecast”")
        self.assertContains(page, "without copying it")
        self.assertContains(page, "It holds 2 kinds of map.")
        self.assertContains(page, STORE_HOST)
        self.assertNotContains(page, "GeoRiva cannot show")
        self.assertEqual(self.upstream.stores_opened, [STORE], "opened once, at its https address")

    def test_a_series_shaped_store_is_refused_with_its_reason_and_creates_nothing(self):
        self.store(chunks=(1, 105, 121, 121))

        page = self.reach_verdict()

        self.assertContains(page, "GeoRiva cannot show “NOAA GFS forecast”")
        self.assertContains(page, "laid out for charting one place over time, not for drawing maps")
        self.assertContains(page, "GeoRiva cannot use it yet")
        self.assertNotContains(page, "GeoRiva can draw maps")
        self.assert_no_way_on(page)
        self.assert_nothing_was_made()
        self.assertEqual(self.upstream.samples_asked, [], "its own description was read, and none of its data")

    def test_a_store_naming_an_unknown_codec_is_refused_and_the_codec_is_named(self):
        self.store(codecs={"temperature_2m": ("scale_offset", "acme_wavelet")})

        page = self.reach_verdict()

        self.assertContains(page, "GeoRiva cannot show")
        self.assertContains(page, "packed in a way GeoRiva cannot unpack: “acme_wavelet”")
        self.assert_no_way_on(page)
        self.assert_nothing_was_made()

    def test_a_refused_store_shows_what_its_library_said_under_technical_details(self):
        self.store()
        self.upstream.store_unreadable = "it did not open for a reader with no account"
        self.upstream.store_detail = "RepositoryNotFoundError: the repository doesn&#x27;t exist"

        page = self.reach_verdict()

        self.assertContains(page, "<summary>Technical details</summary>", html=False)
        self.assertContains(page, "RepositoryNotFoundError")
        self.assertContains(page, "What GeoRiva found")

    def test_a_store_that_cannot_be_reached_is_refused_as_any_upstream_is(self):
        self.store()
        self.upstream.store_unreadable = "it did not answer within 45 seconds"

        page = self.reach_verdict()

        self.assertContains(page, "GeoRiva cannot show")
        self.assertContains(page, "They may need an account")
        self.assertContains(page, "it did not answer within 45 seconds")
        self.assert_nothing_was_made()

    def test_a_store_whose_layout_is_not_published_says_what_is_missing(self):
        self.store(chunks=None)

        page = self.reach_verdict()

        self.assertContains(page, "could not work out how this collection&#x27;s data is laid out")
        self.assertContains(page, "how “temperature_2m” is divided up")

    def test_no_page_about_a_store_uses_its_makers_words(self):
        # Each with words only its own verdict says, so a page reused from another is caught.
        verdicts = {
            "accepted": ({}, "GeoRiva can draw maps"),
            "series-shaped": ({"chunks": (1, 105, 121, 121)}, "charting one place over time"),
            "undecodable": ({"codecs": {"temperature_2m": ("acme_wavelet",)}}, "cannot unpack"),
            "undescribed layout": ({"chunks": None}, "divided up"),
            "no cube": ({"described": False}, "does not describe what the store holds"),
        }
        for verdict, (shape, says) in verdicts.items():
            with self.subTest(verdict=verdict):
                self.forget_the_wizard()
                self.store(**shape)
                self.give_address(STATIC)
                pages = [self.client.get(step(2))]
                self.pick_collection("noaa-gfs-forecast-virtual")
                pages.append(self.client.get(step(3)))
                self.assertContains(pages[-1], says)

                for page in pages:
                    body = wizard_copy(page).replace("acme_wavelet", "")
                    for jargon in ("Zarr", "zarr", "Icechunk", "icechunk", "chunk", "codec", "STAC", "S3", "s3://"):
                        self.assertNotIn(jargon, body)

    def test_a_store_that_is_unreadable_too_keeps_its_makers_words_out(self):
        self.store()
        self.upstream.store_unreadable = "it did not open for a reader with no account"

        body = wizard_copy(self.reach_verdict())

        for jargon in ("Zarr", "Icechunk", "icechunk", "chunk", "codec"):
            self.assertNotIn(jargon, body)


class WizardConfirmsWhereFilesAreTests(WizardMixin, TestCase):
    def test_the_operator_is_asked_in_one_plain_sentence(self):
        self.reach_step(4)

        response = self.client.get(step(4))

        self.assertContains(response, f"keeps its files at <strong>{BUCKET_HOST}</strong>")
        self.assertContains(response, "Allow this feed to read from there?")

    def test_declining_the_place_a_chosen_images_files_are_in_does_not_go_on(self):
        self.reach_step(4)

        response = self.choose_images(allow_0=None)

        self.assertEqual(response.status_code, 200)
        self.assertIn(BUCKET_HOST, self.errors(response))
        self.assertRedirects(self.client.get(step(5)), step(4))

    def test_files_on_the_catalogs_own_host_need_no_confirmation(self):
        self.upstream.items = []
        for n in (1, 2):
            self.add_month(n, href=f"https://stac.upstream.example/chirps/{n}.tif")
        self.reach_step(4)

        self.assertEqual(self.client.get(step(4)).context["locations"], [])
        self.assertRedirects(self.choose_images(allow_0=None), step(5))
        self.save()

        feed = HarvestFeed.objects.get()
        self.assertEqual((feed.pinned_buckets, feed.asset_hosts), ({}, []))

    def test_only_the_places_of_the_images_chosen_are_pinned(self):
        self.upstream.items = []
        self.upstream.add_item(
            month(1),
            {
                "rainfall": UpstreamAsset(href=f"s3://{BUCKET}/1.tif", media_type=COG, unit="mm"),
                "anomaly": UpstreamAsset(href="https://data.elsewhere.example/1-anom.tif", media_type=COG, unit="mm"),
            },
        )
        self.reach_step(4)
        hosts = [location["host"] for location in self.client.get(step(4)).context["locations"]]
        self.assertEqual(sorted(hosts), sorted([BUCKET_HOST, "data.elsewhere.example"]))

        # Both places agreed to, one image chosen.
        self.choose_images(allow_1="on")
        self.save()

        feed = HarvestFeed.objects.get()
        self.assertEqual((feed.pinned_buckets, feed.asset_hosts), ({BUCKET: BUCKET_HOST}, []))
        self.assertEqual(VariableMapping.objects.count(), 1)

    def test_an_image_whose_file_cannot_be_read_is_shown_and_cannot_be_chosen(self):
        self.upstream.items = []
        self.upstream.add_item(
            month(1),
            {
                "rainfall": UpstreamAsset(href=f"s3://{BUCKET}/1.tif", media_type=COG, unit="mm"),
                "anomaly": UpstreamAsset(href=f"s3://{BUCKET}/1-anom.tif", media_type=COG, unit="mm"),
            },
        )
        broken = f"https://{BUCKET_HOST}/1-anom.tif"
        self.upstream.probes[broken] = AssetProbe(readable=False, problem="HTTP response code: 404")
        self.reach_step(4)

        self.assertContains(self.client.get(step(4)), "This one cannot be shown")

    def test_an_image_whose_grid_cannot_be_read_whole_says_so_and_not_that_its_file_could_not_be_read(self):
        self.upstream.items = []
        self.upstream.add_item(
            month(1),
            {
                "rainfall": UpstreamAsset(href=f"s3://{BUCKET}/1.tif", media_type=COG, unit="mm"),
                "pacific": UpstreamAsset(href=f"s3://{BUCKET}/1-pacific.tif", media_type=COG, unit="mm"),
            },
        )
        pacific = f"https://{BUCKET_HOST}/1-pacific.tif"
        self.upstream.probes[pacific] = AssetProbe(readable=True, why_misplaced="its map crosses the 180° line")
        self.reach_step(4)

        page = self.client.get(step(4))

        self.assertContains(page, "This one cannot be shown: its map crosses the 180° line.")
        self.assertNotContains(page, "its file could not be read")
        self.choose_images(use_1="on", name_1="Anomaly", unit_1=self.mm.pk, low_1="-1", high_1="1")
        self.save()

        self.assertEqual([m.asset_key for m in VariableMapping.objects.all()], ["rainfall"])

    def test_a_file_that_will_be_slow_to_draw_says_so(self):
        self.upstream.probes[self.https_href(1)] = AssetProbe(readable=True, tiled=False, overviews=False)
        self.reach_step(4)

        response = self.client.get(step(4))

        self.assertContains(response, "slow to draw")
        (row,) = response.context["rows"]
        self.assertEqual((row["low"], row["high"]), (None, None))


class WizardChecksWhatIsChosenTests(WizardMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.reach_step(4)

    def refused(self, **changes):
        response = self.choose_images(**changes)
        self.assertEqual(response.status_code, 200)
        return self.errors(response)

    def test_nothing_chosen_is_refused(self):
        self.assertIn("at least one", self.refused(use_0=None))

    def test_an_image_is_shown_by_its_name_alone_while_it_is_unticked(self):
        page = self.client.get(step(4))

        self.assertContains(page, 'data-w-rules="{&quot;use_0&quot;: [&quot;on&quot;]}"', count=1)
        # Hidden, a number the browser refuses must not stop the rest.
        self.assertRegex(page.content.decode(), r'<form method="post"[^>]* novalidate')

    def test_an_image_needs_a_unit(self):
        self.assertIn("unit", self.refused(unit_0=""))
        self.assertIn("unit", self.refused(unit_0="999999"))

    def test_an_image_needs_a_range_the_right_way_round(self):
        for low, high in (("300", "0"), ("5", "5"), ("", "300"), ("nan", "300"), ("0", "inf")):
            with self.subTest(low=low, high=high):
                self.assertIn("lowest", self.refused(low_0=low, high_0=high))

    def test_what_was_typed_is_still_there_after_a_refusal(self):
        response = self.choose_images(name_0="Rain, monthly", high_0="")

        (row,) = response.context["rows"]
        self.assertEqual((row["name"], row["low"], row["high"]), ("Rain, monthly", "0", ""))

    def test_an_empty_name_falls_back_to_the_upstreams(self):
        self.choose_images(name_0="  ")
        self.save()

        self.assertEqual(Variable.objects.get().name, "Monthly rainfall")


class WizardSavesTogetherOrNotAtAllTests(WizardMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.reach_step(5)

    def assert_nothing_saved(self, catalogs=0):
        self.assertFalse(HarvestFeed.objects.exists())
        self.assertFalse(Variable.objects.exists())
        self.assertFalse(Collection.objects.exists())
        self.assertEqual(Catalog.objects.count(), catalogs)
        self.run_now.assert_not_called()

    def test_a_catalog_short_name_already_taken_saves_nothing(self):
        Catalog.objects.create(
            organisation=self.organisation, name="Taken", slug="dea-chirps", file_format=Catalog.FileFormat.GEOTIFF
        )

        response = self.save()

        self.assertIn("already exists", self.errors(response))
        self.assert_nothing_saved(catalogs=1)

    def test_a_failure_part_way_leaves_nothing_behind(self):
        with mock.patch.object(HarvestFeed, "ensure_collection", side_effect=RuntimeError("disk full")):
            with self.assertRaises(RuntimeError):
                self.save()

        self.assert_nothing_saved()

    def test_a_catalog_that_has_a_feed_cannot_be_harvested_into(self):
        claimed = Catalog.objects.create(
            organisation=self.organisation, name="Pushed", slug="pushed", file_format=Catalog.FileFormat.GEOTIFF
        )
        PushFeed.objects.create(catalog=claimed, name="A push feed", valid_time_format="YYYYMMDD")

        response = self.save(catalog_mode="select", catalog_id=str(claimed.pk))

        self.assertNotContains(response, "Pushed (pushed)")
        self.assertIn("already has a feed", self.errors(response))
        self.assert_nothing_saved(catalogs=1)

    def test_another_organisations_catalog_is_neither_offered_nor_taken(self):
        theirs = Catalog.objects.create(
            organisation=make_organisation("elsewhere"),
            name="Theirs",
            slug="theirs",
            file_format=Catalog.FileFormat.GEOTIFF,
        )

        offered = self.client.get(step(5))
        response = self.save(catalog_mode="select", catalog_id=str(theirs.pk))

        self.assertNotContains(offered, "Theirs")
        self.assertIn("choose a catalog", self.errors(response))
        self.assert_nothing_saved(catalogs=1)

    def test_the_feed_is_the_organisations_the_operator_is_working_in(self):
        self.save()

        self.assertEqual(HarvestFeed.objects.get().catalog.organisation, self.organisation)

    def test_a_feed_needs_a_name_dates_that_are_dates_and_a_cadence_on_offer(self):
        for changes, said in (
            ({"feed_name": ""}, "name"),
            ({"window_start": "yesterday"}, "dates"),
            ({"window_start": "2026-03-01", "window_end": "2026-01-01"}, "before the first"),
            ({"interval_minutes": "1"}, "how often"),
            ({"new_catalog_name": ""}, "name for the new catalog"),
        ):
            with self.subTest(changes=changes):
                response = self.save(**changes)

                self.assertIn(said, self.errors(response))
                self.assert_nothing_saved()

    def test_a_window_left_empty_is_everything_and_still_open(self):
        self.save(window_start="")

        feed = HarvestFeed.objects.get()
        self.assertEqual(feed.window, (None, None))


class RecheckUpstreamTests(RecheckPages, HarvestFeedMixin, TestCase):
    """A feed that exists, whose Upstream has since moved its files."""

    def setUp(self):
        super().setUp()
        self.upstream.regions[BUCKET] = "af-south-1"
        self.variable = self.map_variable("rainfall")
        self.upstream.add_item(month(1), {"rainfall": UpstreamAsset(href=f"s3://{BUCKET}/1.tif", media_type=COG)})
        for method in ("survey_client", "upstream_client"):
            patcher = mock.patch.object(HarvestFeed, method, lambda feed: self.upstream)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.start_running_surveys_inline()
        self.client.force_login(User.objects.create_superuser("op", "op@test.com", "pw"))
        dial_org(self.client)
        self.url = reverse("harvest_recheck_upstream", kwargs={"pk": self.feed.pk})

    def test_a_place_the_feed_does_not_read_from_yet_is_put_to_the_operator(self):
        response = self.look()

        self.assertContains(response, f"now keeps files at <strong>{BUCKET_HOST}</strong>")
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.pinned_buckets, {}, "looking is not agreeing")

    def test_it_is_pinned_only_on_their_yes(self):
        self.answer({})
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.pinned_buckets, {})

        response = self.answer({"allow": f"{BUCKET}|{BUCKET_HOST}"})

        self.assertRedirects(response, reverse("harvest_settings_upstream", kwargs={"pk": self.feed.pk}))
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.pinned_buckets, {BUCKET: BUCKET_HOST})
        self.assertEqual(self.harvest().rejected, 0)

    def test_saving_does_not_read_the_upstream_again(self):
        shown = self.look()
        read = (self.upstream.roots_read, len(self.upstream.windows_asked), len(self.upstream.probed))

        self.client.post(shown.redirect_chain[-1][0], {"allow": f"{BUCKET}|{BUCKET_HOST}"})

        self.assertEqual((self.upstream.roots_read, len(self.upstream.windows_asked), len(self.upstream.probed)), read)
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.pinned_buckets, {BUCKET: BUCKET_HOST})

    def test_a_place_the_survey_did_not_propose_cannot_be_pinned_by_posting_it(self):
        self.answer({"allow": ["georiva-assets|georiva-minio", "|169.254.169.254"]})

        self.feed.refresh_from_db()
        self.assertEqual((self.feed.pinned_buckets, self.feed.asset_hosts), ({}, []))

    def test_a_place_already_pinned_is_not_asked_about_again(self):
        self.feed.pinned_buckets = {BUCKET: BUCKET_HOST}
        self.feed.save()

        response = self.look()

        self.assertContains(response, "nothing to confirm")
        self.assertEqual(response.context["new"], [])

    def test_the_asset_keys_the_mapping_offers_are_refreshed(self):
        self.answer({})

        self.feed.refresh_from_db()
        self.assertEqual(self.feed.surveyed_assets, [{"key": "rainfall", "title": ""}])

    def test_an_upstream_that_no_longer_fits_changes_nothing(self):
        self.upstream.items = []

        response = self.look()
        self.answer({"allow": f"{BUCKET}|{BUCKET_HOST}"})

        self.assertContains(response, "no longer fits")
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.pinned_buckets, {})

    def test_an_upstream_that_became_a_store_no_longer_fits_a_feed_set_up_for_image_files(self):
        self.upstream.is_api = False
        self.upstream.become_store(
            STORE, FORECAST, {"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440))}, chunk_locations=()
        )

        shown = self.look()
        self.answer({"allow": f"|{STORE_HOST}"})

        self.assertContains(shown, "no longer fits")
        self.assertContains(shown, "no longer published the way it was")
        self.feed.refresh_from_db()
        self.assertEqual((self.feed.asset_hosts, self.feed.surveyed_assets), ([], []))

    def test_a_store_feeds_recheck_refreshes_the_arrays_its_mapping_offers(self):
        HarvestFeed.objects.filter(pk=self.feed.pk).update(upstream_shape="map-shaped-store", store_href=STORE)
        self.upstream.is_api = False
        self.upstream.become_store(
            STORE,
            FORECAST,
            {"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440)), "wind_u_10m": (RUN_STEP_GRID, (1, 1, 721, 1440))},
        )

        shown = self.look()
        self.answer({"offer_arrays": "1"})

        self.assertContains(shown, "temperature_2m")
        self.feed.refresh_from_db()
        self.assertEqual([seen["key"] for seen in self.feed.surveyed_assets], ["temperature_2m", "wind_u_10m"])

    def test_an_unreachable_upstream_says_why_and_offers_to_try_again(self):
        self.upstream.unreachable = "upstream catalog unreachable: timed out"

        response = self.look()

        self.assertIn("timed out", " ".join(str(m) for m in response.context["messages"]))
        self.assertContains(response, "Try again")
        self.assertContains(response, f'href="{self.url}"')

    def test_another_organisations_feed_cannot_be_rechecked(self):
        theirs = self.make_feed(organisation=make_organisation("elsewhere"))

        response = self.client.get(reverse("harvest_recheck_upstream", kwargs={"pk": theirs.pk}))

        self.assertEqual(response.status_code, 404)

    def test_the_feeds_page_and_a_run_with_rejected_assets_lead_here(self):
        self.harvest()
        run = FetchRun.objects.get()
        self.assertEqual(run.harvest_rejected, 1)

        dashboard = self.client.get(reverse("data_feed_detail", kwargs={"pk": self.feed.pk}))
        run_url = reverse("data_feed_fetch_run_detail", kwargs={"feed_pk": self.feed.pk, "run_pk": run.pk})
        run_page = self.client.get(run_url)

        self.assertContains(dashboard, self.url)
        self.assertContains(run_page, self.url)
        self.assertContains(run_page, "re-check it")
