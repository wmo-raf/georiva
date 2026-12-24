"""
"Add from the catalog" on a Harvest feed's Images and files (or Maps and places)
step (ADR 0061 §6): Variables added after setup from a fresh survey of the
feed's Upstream, with the wizard's own picker, offered only what the feed does
not read yet.

The feed is set up through the wizard, as an operator would; then the Upstream
offers more, and the operator adds from it. The only fake is the Upstream.
"""

from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Variable
from georiva.harvest.models import HarvestFeed, VariableMapping
from georiva.harvest.upstream import UpstreamAsset

from .test_harvest_wizard import BUCKET, COG, WizardMixin, month
from .test_harvest_wizard_store import ECMWF_S3, GFS, RUN_STEP_GRID, WHOLE_FIELD, StoreWizardMixin

OTHER_HOST = "files.elsewhere.example"


class AddPages:
    """Opening "Add from the catalog" starts a survey and follows it to its page;
    a save posts to that page."""

    def add_url(self):
        return reverse("harvest_add_variables", kwargs={"pk": self.feed.pk})

    def open_add(self):
        return self.client.get(self.add_url(), follow=True)

    def post_add(self, data):
        shown = self.open_add()
        return self.client.post(shown.redirect_chain[-1][0], data)


class ItemsFeedMixin(AddPages, WizardMixin):
    """A CHIRPS feed set up with its rainfall, after which the Upstream also offers an anomaly."""

    def setUp(self):
        super().setUp()
        self.reach_step(5)
        self.save()
        self.forget_the_wizard()
        self.feed = HarvestFeed.objects.get()
        for n in (4, 5):
            self.upstream.add_item(
                month(n),
                {
                    "rainfall": UpstreamAsset(
                        href=f"s3://{BUCKET}/rainfall_chirps_monthly/chirps-v2.0_2026.{n:02d}.tif",
                        media_type=COG,
                        title="Monthly rainfall",
                        unit="mm",
                    ),
                    "anomaly": UpstreamAsset(
                        href=f"https://{OTHER_HOST}/anomaly/2026.{n:02d}.tif",
                        media_type=COG,
                        title="Rainfall anomaly",
                        unit="mm",
                    ),
                },
                id=f"both-{n}",
            )

    def add_anomaly(self, **changes):
        data = {"use_0": "on", "name_0": "Anomaly", "unit_0": self.mm.pk, "low_0": "-50", "high_0": "50"}
        data["allow_0"] = "on"
        data.update(changes)
        with self.captureOnCommitCallbacks(execute=True):
            return self.post_add({name: value for name, value in data.items() if value is not None})


class AddImagesTests(ItemsFeedMixin, TestCase):
    def test_only_what_the_feed_does_not_read_yet_is_offered(self):
        page = self.open_add()

        self.assertEqual(page.status_code, 200)
        self.assertEqual([row["key"] for row in page.context["rows"]], ["anomaly"])
        self.assertContains(page, "This feed already shows Rainfall")
        self.assertEqual([location["host"] for location in page.context["locations"]], [OTHER_HOST])

    def test_the_page_is_under_the_feeds_step_and_not_the_wizards_frame(self):
        page = self.open_add()

        self.assertTemplateUsed(page, "core/feeds/settings/base.html")
        self.assertNotContains(page, "hwiz-progress")
        self.assertContains(page, "Add from the catalog")

    def test_saving_adds_the_variable_its_mapping_and_the_place_allowed(self):
        response = self.add_anomaly()

        self.assertRedirects(
            response,
            reverse("harvest_settings_variables", kwargs={"pk": self.feed.pk}),
            fetch_redirect_response=False,
        )
        variable = Variable.objects.get(slug="anomaly")
        self.assertEqual((variable.name, variable.unit), ("Anomaly", self.mm))
        self.assertEqual(variable.collection, self.feed.collection)
        self.assertEqual((variable.value_min, variable.value_max), (-50.0, 50.0))
        self.assertEqual(VariableMapping.objects.get(variable=variable).asset_key, "anomaly")
        feed = HarvestFeed.objects.get()
        self.assertIn(OTHER_HOST, feed.asset_hosts)
        self.assertEqual(
            sorted(key for key, _label in feed.surveyed_asset_keys),
            ["anomaly", "rainfall"],
        )
        self.run_now.assert_called()
        page = self.client.get(response.url)
        self.assertContains(page, "Added “Anomaly”")

    def test_a_place_not_allowed_adds_nothing(self):
        response = self.add_anomaly(allow_0=None)

        self.assertEqual(response.status_code, 200)
        self.assertIn(OTHER_HOST, self.errors(response))
        self.assertFalse(Variable.objects.filter(slug="anomaly").exists())
        self.assertNotIn(OTHER_HOST, HarvestFeed.objects.get().asset_hosts)

    def test_nothing_chosen_is_refused(self):
        response = self.add_anomaly(use_0=None)

        self.assertIn("Choose at least one to add.", self.errors(response))
        self.assertEqual(Variable.objects.count(), 1)
        self.assertEqual(VariableMapping.objects.count(), 1)

    def test_a_short_name_another_variable_holds_is_given_a_number(self):
        taken = Variable.objects.create(
            collection=self.feed.collection, slug="anomaly", name="Hand-made", unit=self.mm, source_unit=self.mm
        )

        self.add_anomaly()

        added = VariableMapping.objects.get(asset_key="anomaly").variable
        self.assertEqual(added.slug, "anomaly-2")
        taken.refresh_from_db()
        self.assertEqual(taken.name, "Hand-made")
        self.assertFalse(VariableMapping.objects.filter(variable=taken).exists())

    def test_a_key_mapped_meanwhile_is_not_mapped_twice(self):
        self.open_add()
        self.map_by_hand("anomaly")

        page = self.open_add()

        self.assertEqual(page.context["rows"], [])
        self.assertContains(page, "no kind of image that this feed does not show already")

    def test_a_check_this_session_did_not_open_is_never_saved(self):
        response = self.client.post(f"{self.add_url()}?check=not-mine", {"use_0": "on"})

        self.assertRedirects(response, self.add_url(), fetch_redirect_response=False)
        self.assertEqual(Variable.objects.count(), 1)

    def test_a_survey_still_running_saves_nothing(self):
        self.hold_surveys = True
        shown = self.open_add()

        self.assertContains(shown, "GeoRiva is reading the catalog")
        response = self.client.post(shown.redirect_chain[-1][0], {"use_0": "on"})

        self.assertIn("still being checked", " ".join(m.message for m in response.wsgi_request._messages))
        self.assertEqual(Variable.objects.count(), 1)

    def test_another_organisations_feed_cannot_be_added_to(self):
        from georiva.core.models import Catalog
        from georiva.organisations.testing import make_organisation

        catalog = Catalog.objects.create(organisation=make_organisation("elsewhere"), name="Theirs", slug="theirs")
        theirs = HarvestFeed.objects.create(
            catalog=catalog, name="Theirs", upstream_url=self.feed.upstream_url, upstream_collection_id="x"
        )

        response = self.client.get(reverse("harvest_add_variables", kwargs={"pk": theirs.pk}))

        self.assertEqual(response.status_code, 404)

    def map_by_hand(self, key):
        variable = Variable.objects.create(
            collection=self.feed.collection, slug=f"{key}-hand", name=key, unit=self.mm, source_unit=self.mm
        )
        VariableMapping.objects.create(feed=self.feed, asset_key=key, variable=variable)


class StoreFeedMixin(AddPages, StoreWizardMixin):
    """A GFS feed set up with its temperature, reading its data from GFS's bucket
    only; the store also keeps its winds, one part of them at ECMWF's."""

    places = (GFS, ECMWF_S3)

    def setUp(self):
        super().setUp()
        self.arrays["wind_v_10m"] = (RUN_STEP_GRID, WHOLE_FIELD)
        self.store()
        self.upstream.field_places = {path: GFS for path in self.arrays}
        page = self.reach_fields()
        self.gfs, self.ecmwf = (
            next(place["index"] for place in page.context["places"] if place["declared"] == declared)
            for declared in (GFS, ECMWF_S3)
        )
        self.choose_temperature(places=(self.gfs,))
        self.save_store()
        self.forget_the_wizard()
        self.feed = HarvestFeed.objects.get()
        self.feed_pins = dict(self.feed.pinned_chunk_locations)

    def rows(self, page):
        return {row["path"]: row["index"] for row in page.context["rows"]}

    def wind_index(self, path):
        return self.rows(self.open_add())[path]

    def add_fields(self, data, *, read_first=True):
        shown = self.open_add()
        url = shown.redirect_chain[-1][0]
        if read_first:
            ticks = {name: value for name, value in data.items() if name.startswith(("use_", "allow_"))}
            self.client.post(url, ticks)
        with self.captureOnCommitCallbacks(execute=True):
            return self.client.post(url, data)

    def typed(self, index, name):
        return {
            f"use_{index}": "on",
            f"name_{index}": name,
            # The store declares no unit for its winds: the operator says what they are in.
            f"source_unit_{index}": self.celsius.pk,
            f"unit_{index}": self.celsius.pk,
            f"low_{index}": "-30",
            f"high_{index}": "30",
            f"about_{index}": "",
        }


class AddFieldsTests(StoreFeedMixin, TestCase):
    def test_only_fields_the_feed_does_not_read_yet_are_offered(self):
        page = self.open_add()

        self.assertEqual(page.status_code, 200)
        self.assertNotIn("temperature_2m", self.rows(page))
        self.assertIn("wind_u_10m", self.rows(page))
        self.assertContains(page, "This feed already shows Temperature")
        self.assertNotContains(page, 'name="allow_store"')

    def test_a_place_the_feed_reads_from_already_is_said_and_not_asked(self):
        page = self.open_add()

        places = {place["declared"]: place for place in page.context["places"]}
        self.assertTrue(places[GFS]["pinned"])
        self.assertFalse(places[ECMWF_S3]["pinned"])
        self.assertContains(page, "This feed already reads maps made from the provider's files at")
        self.assertContains(page, "Allow this feed to read from there?", count=1)

    def test_saving_adds_the_variable_and_its_mapping(self):
        u = self.wind_index("wind_u_10m")

        response = self.add_fields(self.typed(u, "Wind east"))

        self.assertRedirects(
            response,
            reverse("harvest_settings_variables", kwargs={"pk": self.feed.pk}),
            fetch_redirect_response=False,
        )
        variable = VariableMapping.objects.get(asset_key="wind_u_10m").variable
        self.assertEqual((variable.name, variable.slug), ("Wind east", "wind_u_10m"))
        self.assertEqual(variable.collection, self.feed.collection)
        self.assertEqual(HarvestFeed.objects.get().pinned_chunk_locations, self.feed_pins)

    def test_a_field_kept_at_a_place_not_allowed_is_refused_then_added_with_it_pinned(self):
        self.upstream.field_places["wind_u_10m"] = ECMWF_S3
        u = self.wind_index("wind_u_10m")

        refused = self.add_fields(self.typed(u, "Wind east"))

        self.assertIn("ecmwf-forecasts", self.errors(refused))
        self.assertFalse(VariableMapping.objects.filter(asset_key="wind_u_10m").exists())

        self.add_fields({**self.typed(u, "Wind east"), f"allow_{self.ecmwf}": "on"})

        self.assertTrue(VariableMapping.objects.filter(asset_key="wind_u_10m").exists())
        self.assertEqual(HarvestFeed.objects.get().pinned_chunk_locations, {**self.feed_pins, ECMWF_S3: "eu-central-1"})

    def test_nothing_chosen_is_refused(self):
        response = self.add_fields({})

        self.assertIn("Choose at least one to add.", self.errors(response))
        self.assertEqual(Variable.objects.count(), 1)

    def test_nothing_is_added_while_the_feeds_harvests_are_stopped(self):
        # The store is sound again, but the refusal of an earlier check stands until a re-check is saved.
        data = self.typed(self.wind_index("wind_u_10m"), "Wind east")
        HarvestFeed.objects.filter(pk=self.feed.pk).update(upstream_refusal="Its data is packed in an unknown way.")

        page = self.open_add()

        self.assertTemplateUsed(page, "georivaharvest/settings_add_refused.html")
        self.assertContains(page, "harvests are stopped")
        self.assertContains(page, "Its data is packed in an unknown way.")
        self.assertContains(page, reverse("harvest_recheck_upstream", kwargs={"pk": self.feed.pk}))
        self.add_fields(data, read_first=False)
        self.assertFalse(Variable.objects.filter(name="Wind east").exists())

    def test_a_wind_over_two_new_parts_is_a_vector_with_no_mapping_of_its_own(self):
        rows = self.rows(self.open_add())
        u, v = rows["wind_u_10m"], rows["wind_v_10m"]

        self.add_fields({**self.typed(u, "Wind east"), **self.typed(v, "Wind north"), f"speed_{u}": "on"})

        speed = Variable.objects.get(slug="wind_speed_10m")
        self.assertEqual(speed.transform_type, Variable.TransformType.VECTOR_MAGNITUDE)
        self.assertFalse(VariableMapping.objects.filter(variable=speed).exists())
        self.assertEqual(
            sorted(VariableMapping.objects.values_list("asset_key", flat=True)),
            ["temperature_2m", "wind_u_10m", "wind_v_10m"],
        )

    def test_a_ticked_field_is_read_by_the_wizards_own_read(self):
        shown = self.open_add()
        u = self.rows(shown)["wind_u_10m"]
        check = shown.redirect_chain[-1][0].split("check=")[1]
        read_url = reverse("harvest_add_variables_read", kwargs={"pk": self.feed.pk})

        answer = self.client.post(f"{read_url}?check={check}", {f"use_{u}": "on", "want": str(u)})

        self.assertEqual(answer.status_code, 200)
        self.assertIn(str(u), answer.json()["cards"])
        self.assertEqual(self.client.post(f"{read_url}?check=not-mine", {}).status_code, 409)
