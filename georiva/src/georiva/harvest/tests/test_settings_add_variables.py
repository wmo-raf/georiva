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
from .test_harvest_wizard_store_selection import StatisticsWizardMixin

OTHER_HOST = "files.elsewhere.example"
THIRD_HOST = "files.third.example"


class AddPages:
    """Opening "Add from the catalog" starts a survey and follows it to its page;
    a save posts to that page."""

    def add_url(self):
        return reverse("harvest_add_variables", kwargs={"pk": self.feed.pk})

    def open_add(self):
        return self.client.get(self.add_url(), follow=True)

    def map_by_hand(self, key, selection=None):
        """A colleague reads a Variable from `key`, in the Mapping tab."""
        variable = Variable.objects.create(
            collection=self.feed.collection, slug=f"{key}-hand", name=key, unit=self.mm, source_unit=self.mm
        )
        VariableMapping.objects.create(feed=self.feed, asset_key=key, selection=selection or {}, variable=variable)

    def mapped(self):
        """What each Variable is read from, by its name."""
        return {row.variable.name: row.field_key for row in VariableMapping.objects.select_related("variable")}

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
        """Tick the anomaly and its place: each comes after the rainfall's, which the feed reads already."""
        data = {"use_1": "on", "name_1": "Anomaly", "unit_1": self.mm.pk, "low_1": "-50", "high_1": "50"}
        data["allow_1"] = "on"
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
        response = self.add_anomaly(allow_1=None)

        self.assertEqual(response.status_code, 200)
        self.assertIn(OTHER_HOST, self.errors(response))
        self.assertFalse(Variable.objects.filter(slug="anomaly").exists())
        self.assertNotIn(OTHER_HOST, HarvestFeed.objects.get().asset_hosts)

    def test_nothing_chosen_is_refused(self):
        response = self.add_anomaly(use_1=None)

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


class AnImageMappedWhileThePageIsOpenTests(ItemsFeedMixin, TestCase):
    """What a page's boxes stand for never shifts under it (#1077): the Upstream also offers
    a station count, kept at a place of its own."""

    def setUp(self):
        super().setUp()
        for item in self.upstream.items[-2:]:
            item.assets["count"] = UpstreamAsset(
                href=f"https://{THIRD_HOST}/count/{item.id}.tif", media_type=COG, title="Station count", unit="mm"
            )
        page = self.open_add()
        self.url = page.redirect_chain[-1][0]
        self.at = {row["key"]: row["index"] for row in page.context["rows"]}
        self.place = {location["host"]: location["index"] for location in page.context["locations"]}
        self.assertEqual((set(self.at), set(self.place)), ({"anomaly", "count"}, {OTHER_HOST, THIRD_HOST}))

    def send(self, *keys, allow=(OTHER_HOST, THIRD_HOST)):
        data = {f"allow_{self.place[host]}": "on" for host in allow}
        for key in keys:
            at = self.at[key]
            typed = {f"use_{at}": "on", f"name_{at}": f"The {key}", f"unit_{at}": self.mm.pk}
            data.update({**typed, f"low_{at}": "-50", f"high_{at}": "50"})
        return self.client.post(self.url, data)

    def test_its_box_is_never_read_as_the_next_image(self):
        self.map_by_hand("anomaly")

        page = self.send("anomaly")

        self.assertEqual(self.mapped(), {"Rainfall": "rainfall", "anomaly": "anomaly"})
        self.assertIn("“Rainfall anomaly”", self.errors(page))
        self.assertIn("nothing was added", self.errors(page).lower())
        self.assertEqual([row["key"] for row in page.context["rows"]], ["count"])

    def test_what_was_typed_for_the_others_is_still_theirs(self):
        self.map_by_hand("anomaly")

        page = self.send("anomaly", "count")
        self.assertEqual([row["name"] for row in page.context["rows"]], ["The count"])
        self.send("count")

        self.assertEqual(self.mapped()["The count"], "count")

    def test_an_image_unmapped_meanwhile_shifts_nothing(self):
        VariableMapping.objects.all().delete()

        self.send("count")

        self.assertEqual(self.mapped(), {"The count": "count"})

    def test_a_yes_for_one_place_is_never_a_yes_for_another(self):
        HarvestFeed.objects.filter(pk=self.feed.pk).update(asset_hosts=[OTHER_HOST])

        page = self.send("count", allow=[OTHER_HOST])

        self.assertIn(THIRD_HOST, self.errors(page))
        self.assertNotIn("The count", self.mapped())
        self.assertEqual(HarvestFeed.objects.get().asset_hosts, [OTHER_HOST])


class AFieldMappedWhileThePageIsOpenTests(StoreFeedMixin, TestCase):
    def setUp(self):
        super().setUp()
        # One wind part right after the other: a list that lost the first would have the second in its place.
        for path in ("wind_v_10m", "pressure_level/temperature", "init_time"):
            self.arrays[path] = self.arrays.pop(path)
        self.store()
        self.upstream.field_places = {path: GFS for path in self.arrays}
        page = self.open_add()
        self.url = page.redirect_chain[-1][0]
        self.at = self.rows(page)
        self.read_url = f"{reverse('harvest_add_variables_read', kwargs={'pk': self.feed.pk})}?{self.url.split('?')[1]}"

    def test_its_box_is_never_read_as_the_next_field(self):
        u = self.at["wind_u_10m"]
        self.client.post(self.url, {f"use_{u}": "on"})
        self.map_by_hand("wind_u_10m")

        page = self.client.post(self.url, self.typed(u, "Wind east"))

        self.assertNotIn("Wind east", self.mapped())
        self.assertIn("nothing was added", self.errors(page).lower())
        self.assertNotIn("wind_u_10m", self.rows(page))
        self.assertEqual(self.rows(page)["wind_v_10m"], self.at["wind_v_10m"])

    def test_ticking_it_says_the_feed_reads_it_already_and_reads_nothing(self):
        u = self.at["wind_u_10m"]
        self.map_by_hand("wind_u_10m")
        asked = len(self.upstream.samples_asked)

        answer = self.client.post(self.read_url, {f"use_{u}": "on", "want": str(u)}).json()

        self.assertEqual(answer["cards"], {})
        self.assertIn("reads it already", answer["problems"][str(u)])
        self.assertEqual(len(self.upstream.samples_asked), asked)

    def test_a_yes_for_one_place_is_never_a_yes_for_another(self):
        # The page asked about ECMWF's place; GFS's, allowed then, is no longer.
        HarvestFeed.objects.filter(pk=self.feed.pk).update(pinned_chunk_locations={ECMWF_S3: "eu-central-1"})
        u = self.at["wind_u_10m"]

        self.client.post(self.url, {f"use_{u}": "on", f"allow_{self.ecmwf}": "on"})
        page = self.client.post(self.url, {**self.typed(u, "Wind east"), f"allow_{self.ecmwf}": "on"})

        self.assertIn("noaa-gfs-bdp-pds", self.errors(page))
        self.assertNotIn("Wind east", self.mapped())


class AValueMappedWhileThePageIsOpenTests(AddPages, StatisticsWizardMixin, TestCase):
    """A field read at one value of an extra axis: the feed reads the mean, and is offered the rest."""

    def setUp(self):
        super().setUp()
        self.pick("mean")
        self.pick("mean", **self.typed("0-0", "Mean"))
        self.save_store()
        self.forget_the_wizard()
        self.feed = HarvestFeed.objects.get()
        page = self.open_add()
        self.url = page.redirect_chain[-1][0]
        self.page = page
        self.at = self.positions(page)

    def positions(self, page):
        row = next(row for row in page.context["rows"] if row["path"] == "temperature_2m")
        return {value["value"]: value["position"] for value in row["choices"][0]["values"]}

    def data(self, value, name):
        at = self.at[value]
        return {"use_0": "on", f"pick_0_0_{at}": "on", **self.typed(f"0-{at}", name)}

    def test_only_the_values_not_read_yet_are_offered(self):
        self.assertEqual(set(self.at), {"p10", "p90"})

    def test_its_box_is_never_read_as_the_next_value(self):
        self.client.post(self.url, {"use_0": "on", f"pick_0_0_{self.at['p10']}": "on"})
        self.map_by_hand("temperature_2m", {"statistic": "p10"})

        page = self.client.post(self.url, self.data("p10", "Cold"))

        self.assertNotIn("Cold", self.mapped())
        self.assertIn("p10", self.errors(page))
        self.assertIn("nothing was added", self.errors(page).lower())
        self.assertEqual(self.positions(page), {"p90": self.at["p90"]})

    def test_the_last_value_mapped_leaves_the_other_fields_where_they_were(self):
        for value in ("p10", "p90"):
            VariableMapping.objects.create(
                feed=self.feed,
                asset_key="temperature_2m",
                selection={"statistic": value},
                variable=Variable.objects.create(
                    collection=self.feed.collection, slug=value, name=value, unit=self.mm, source_unit=self.mm
                ),
            )

        page = self.client.post(self.url, self.data("p90", "Warm"))

        self.assertNotIn("Warm", self.mapped())
        self.assertIn("p90", self.errors(page))
        self.assertEqual(
            {row["path"]: row["index"] for row in page.context["rows"]}, {"wind_u_10m": 1, "wind_v_10m": 2}
        )

    def test_a_value_is_added_under_the_box_the_page_gave_it(self):
        self.client.post(self.url, {"use_0": "on", f"pick_0_0_{self.at['p90']}": "on"})
        self.client.post(self.url, self.data("p90", "Warm"))

        self.assertEqual(self.mapped()["Warm"], 'temperature_2m{"statistic":"p90"}')

    def test_the_page_tells_its_script_where_each_value_stands(self):
        # The script works a field's index out from these, as the server does.
        self.assertContains(self.page, 'data-size="3"')
        self.assertContains(self.page, f'data-position="{self.at["p90"]}"')
