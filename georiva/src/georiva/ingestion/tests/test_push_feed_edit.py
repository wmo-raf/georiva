import json
from datetime import UTC, datetime

from django.contrib.auth import get_user_model
from django.test import SimpleTestCase, TestCase
from django.urls import reverse

from georiva.core.models import Asset, Catalog, Collection, Item, Unit, Variable
from georiva.core.provisioning import passthrough_sources
from georiva.core.testing import sign_in_member
from georiva.core.unit_utils import ConversionRefused
from georiva.ingestion.models import PushFeed
from georiva.ingestion.unit_range import convert_range
from georiva.organisations.testing import dial_org, make_organisation

User = get_user_model()


class ConvertRangeTests(SimpleTestCase):
    def test_offset_units_are_not_a_plain_factor(self):
        self.assertEqual(convert_range(273.15, 313.15, "K", "degC"), (0.0, 40.0))

    def test_a_decreasing_conversion_keeps_min_below_max(self):
        low, high = convert_range(0.0, 100.0, "degC", "degF")
        self.assertLess(low, high)

    def test_incompatible_units_raise(self):
        with self.assertRaises(ConversionRefused):
            convert_range(0.0, 1.0, "K", "m")

    def test_kg_m2_is_mm_only_of_water(self):
        with self.assertRaises(ConversionRefused):
            convert_range(0.0, 10.0, "kg m-2", "mm")
        self.assertEqual(convert_range(0.0, 10.0, "kg m-2", "mm", water=True), (0.0, 10.0))


class ConvertRangeViewTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("conv", "c@v.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def test_returns_the_range_in_the_new_unit(self):
        response = self.client.get(
            "/admin/push-feeds/convert-range/",
            {"from_symbol": "K", "to_symbol": "degC", "min": "273.15", "max": "313.15"},
        )
        self.assertEqual(response.json(), {"value_min": 0.0, "value_max": 40.0})

    def test_incompatible_units_are_a_400(self):
        response = self.client.get(
            "/admin/push-feeds/convert-range/",
            {"from_symbol": "K", "to_symbol": "m", "min": "0", "max": "1"},
        )
        self.assertEqual(response.status_code, 400)


class PushFeedEditBase(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("editor", "e@d.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)
        self.kelvin = Unit.objects.get_or_create(symbol="K", defaults={"name": "Kelvin"})[0]
        self.celsius = Unit.objects.get_or_create(symbol="degC", defaults={"name": "Celsius"})[0]
        self.metre = Unit.objects.get_or_create(symbol="m", defaults={"name": "Metre"})[0]
        catalog = Catalog.objects.create(organisation=make_organisation(), name="Cat", slug="cat", file_format="grib2")
        self.collection = Collection.objects.create(catalog=catalog, name="Surface", slug="surface")
        self.feed = PushFeed.objects.create(catalog=catalog, name="Surface", valid_time_format="YYYYMMDD")
        self.variable = Variable.objects.create(
            collection=self.collection,
            name="2m temperature",
            slug="2t",
            source_unit=self.kelvin,
            unit=self.kelvin,
            value_min=250,
            value_max=320,
        )
        self.url = f"/admin/push-feeds/{self.feed.pk}/edit/"
        # The feed's Settings (ADR 0061): its Feed step is ``url``; derived variables are added on its
        # Collections step, and each Collection's Variables are listed on its sub-page under the feed.
        self.settings_url = reverse("feed_settings", kwargs={"kind": "push", "feed_pk": self.feed.pk})
        self.derived_url = reverse("push_feed_add_derived", args=[self.feed.pk])
        self.variables_url = reverse(
            "feed_settings_collection_tab",
            kwargs={"kind": "push", "feed_pk": self.feed.pk, "collection_pk": self.collection.pk, "tab": "variables"},
        )

    def _row(self, **overrides):
        row = {
            "key": str(self.variable.pk),
            "long_name": "2m temperature",
            "unit_id": self.kelvin.pk,
            "value_min": 250,
            "value_max": 320,
        }
        row.update(overrides)
        return row

    def _post(self, rows, **settings):
        """Post the feed's own settings to its Feed step when there are any, and ``rows`` to its
        Collections step's derived variables; the answer to the latter."""
        if settings:
            self.client.post(self.url, {"name": "Surface", "files_per_run": 1, **settings})
        return self.client.post(self.derived_url, {"variables_json": json.dumps(rows)})

    def _add_data(self):
        item = Item.objects.create(
            collection=self.collection, time=datetime(2026, 3, 1, tzinfo=UTC), bounds=[0, 0, 1, 1]
        )
        Asset.objects.create(item=item, variable=self.variable, href="x.tif")


class ForecastFeedEditTests(PushFeedEditBase):
    """What only a forecast's Feed step asks: its runs' files, and where a run's time is stated."""

    def setUp(self):
        super().setUp()
        PushFeed.objects.filter(pk=self.feed.pk).update(is_forecast=True)

    def test_get_renders_both_units(self):
        response = self.client.get(self.variables_url)
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "2m temperature")

    def test_feed_settings_are_saved(self):
        response = self._post([self._row()], name="Renamed", files_per_run=3, expected_interval_hours=6)
        self.assertEqual(response.status_code, 302)
        self.feed.refresh_from_db()
        self.assertEqual((self.feed.name, self.feed.files_per_run), ("Renamed", 3))
        self.assertEqual(self.feed.expected_interval.total_seconds(), 6 * 3600)

    def test_where_the_run_time_is_stated_is_saved(self):
        response = self._post([self._row()], reference_time_source="filename:*_YYYYMMDDTHHZ.nc")
        self.assertEqual(response.status_code, 302)
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.reference_time_source, "filename:*_YYYYMMDDTHHZ.nc")

    def test_left_empty_it_is_auto(self):
        self._post([self._row()], reference_time_source="")
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.reference_time_source, "auto")

    def test_a_source_it_cannot_read_is_refused(self):
        response = self.client.post(
            self.url, {"name": "Surface", "files_per_run": 1, "reference_time_source": "global:init"}
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "is not a run time source")
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.reference_time_source, "auto")


class PushFeedEditTests(PushFeedEditBase):
    def test_a_feed_that_is_no_forecast_is_not_asked_about_runs(self):
        form = self.client.get(self.url).context["form"]
        self.assertEqual(set(form.fields), {"name", "expected_interval_hours"})

        self.client.post(self.url, {"name": "Renamed", "files_per_run": 0, "reference_time_source": "global:init"})

        self.feed.refresh_from_db()
        self.assertEqual(
            (self.feed.name, self.feed.files_per_run, self.feed.reference_time_source), ("Renamed", 1, "auto")
        )

    def test_the_page_shows_what_the_file_calls_the_variable(self):
        Variable.objects.filter(pk=self.variable.pk).update(source_long_name="2 metre temperature")
        self.assertContains(self.client.get(self.variables_url), "2 metre temperature")

    def test_the_page_no_longer_warns_that_data_is_not_reprocessed(self):
        self._add_data()
        self.assertNotContains(self.client.get(self.url), "not reprocessed")

    def test_the_settings_link_is_on_the_list_and_every_tab(self):
        base = f"/admin/push-feeds/{self.feed.pk}/"
        for url in ("/admin/feeds/", base, f"{base}upload/", f"{base}senders/"):
            self.assertContains(self.client.get(url), self.settings_url)


class TheCollectionSideOwnsAVariablesPresentationTests(PushFeedEditBase):
    """A Variable's name, unit, water flag and range have one home, its settings
    (ADR 0059): the push feed page shows the Variable and leads there."""

    def setUp(self):
        super().setUp()
        self.kgm2 = Unit.objects.get_or_create(symbol="kg m-2", defaults={"name": "kg per square metre"})[0]
        self.mm = Unit.objects.get_or_create(symbol="mm", defaults={"name": "Millimetre"})[0]
        self.rain = Variable.objects.create(
            collection=self.collection,
            name="Total precipitation",
            slug="tp",
            source_unit=self.kgm2,
            unit=self.kgm2,
            value_min=0,
            value_max=100,
        )

    def presentation(self, variable):
        variable.refresh_from_db()
        return (variable.name, variable.unit, variable.source_unit, variable.water, variable.value_range)

    def test_a_posted_name_unit_and_range_change_nothing(self):
        response = self._post([self._row(unit_id=self.celsius.pk, value_min=-23, value_max=47, long_name="Temp")])

        self.assertEqual(response.status_code, 302)
        self.assertEqual(
            self.presentation(self.variable), ("2m temperature", self.kelvin, self.kelvin, False, (250.0, 320.0))
        )

    def test_a_posted_water_flag_changes_nothing(self):
        row = self._row(key=str(self.rain.pk), unit_id=self.mm.pk, value_min=0, value_max=50, water=True)

        self.assertEqual(self._post([row]).status_code, 302)

        self.assertEqual(
            self.presentation(self.rain), ("Total precipitation", self.kgm2, self.kgm2, False, (0.0, 100.0))
        )

    def test_a_posted_row_no_longer_holds_up_the_feeds_own_settings(self):
        """A reversed range or an unconvertible unit was a reason to refuse the save."""
        response = self._post([self._row(unit_id=self.metre.pk, value_min=400, value_max=300)], name="Renamed")

        self.assertEqual(response.status_code, 302)
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.name, "Renamed")
        self.assertEqual(
            self.presentation(self.variable), ("2m temperature", self.kelvin, self.kelvin, False, (250.0, 320.0))
        )

    def test_a_variable_of_another_feed_is_left_alone(self):
        other = Catalog.objects.create(
            organisation=self.feed.catalog.organisation, name="Other", slug="other", file_format="grib2"
        )
        coll = Collection.objects.create(catalog=other, name="C", slug="c")
        foreign = Variable.objects.create(
            collection=coll, name="x", slug="x", source_unit=self.kelvin, unit=self.kelvin
        )

        self._post([self._row(key=str(foreign.pk), value_min=0, value_max=5, long_name="Mine now")])

        foreign.refresh_from_db()
        self.assertEqual((foreign.name, foreign.value_max), ("x", 1.0))

    def test_the_page_lists_each_variable_without_handing_it_to_the_editing_cards(self):
        response = self.client.get(self.variables_url)

        names = [row["name"] for row in response.context["variables"]]
        self.assertEqual(names, ["2m temperature", "Total precipitation"])
        self.assertNotContains(response, 'id="variable-rows"')

    def test_each_variable_links_to_its_settings_under_the_feed(self):
        response = self.client.get(self.variables_url)

        for variable in (self.variable, self.rain):
            settings = reverse(
                "feed_settings_variable",
                kwargs={
                    "kind": "push",
                    "feed_pk": self.feed.pk,
                    "collection_pk": self.collection.pk,
                    "variable_pk": variable.pk,
                },
            )
            self.assertContains(response, f'href="{settings}"')

    def test_the_link_opens_the_variables_settings_and_saving_stays_under_the_feed(self):
        settings = reverse(
            "feed_settings_variable",
            kwargs={
                "kind": "push",
                "feed_pk": self.feed.pk,
                "collection_pk": self.collection.pk,
                "variable_pk": self.variable.pk,
            },
        )

        tab = self.client.get(settings, follow=True)
        self.assertEqual(tab.status_code, 200)
        here = tab.redirect_chain[-1][0]
        saved = self.client.post(here, {"name": "Air temperature", "is_active": "on", "in_timeseries_store": "on"})

        self.assertRedirects(saved, here, fetch_redirect_response=False)
        self.variable.refresh_from_db()
        self.assertEqual(self.variable.name, "Air temperature")

    def test_a_member_who_may_not_change_collections_reads_the_variables_settings(self):
        sign_in_member(self.client, "view_collection")

        response = self.client.get(self.variables_url)

        self.assertContains(response, "2m temperature")
        settings = reverse(
            "feed_settings_variable_tab",
            kwargs={
                "kind": "push",
                "feed_pk": self.feed.pk,
                "collection_pk": self.collection.pk,
                "variable_pk": self.variable.pk,
                "tab": "describe",
            },
        )
        self.assertContains(self.client.get(settings), "You can read these settings but not change them.")


class DerivedVariableEditTests(PushFeedEditBase):
    """Adding a wind speed or direction from a U and a V component, on the Edit page."""

    def setUp(self):
        super().setUp()
        self.ms = Unit.objects.get_or_create(symbol="m/s", defaults={"name": "Metre per second"})[0]
        self.kmh = Unit.objects.get_or_create(symbol="km/h", defaults={"name": "Kilometre per hour"})[0]
        for slug in ("u10", "v10"):
            Variable.objects.create(
                collection=self.collection,
                name=slug,
                slug=slug,
                unit=self.ms,
                source_unit=self.ms,
                sources=passthrough_sources(slug),
            )

    def _new(self, **overrides):
        row = {
            "key": "derived-0",
            "new_derived": True,
            "derived": {"transform": "vector_magnitude", "u_source": "u10", "v_source": "v10"},
            "collection_value": str(self.collection.pk),
            "long_name": "10 m wind speed",
            "incoming_symbol": "m/s",
            "unit_id": self.ms.pk,
            "value_min": 0,
            "value_max": 40,
        }
        row.update(overrides)
        return row

    def _existing(self):
        return [
            self._row(key=str(v.pk), long_name=v.name, unit_id=v.unit_id, value_min=v.value_min, value_max=v.value_max)
            for v in self.feed.variables()
        ]

    def test_a_wind_speed_is_created_from_the_two_components(self):
        self.assertEqual(self._post(self._existing() + [self._new()]).status_code, 302)

        speed = Variable.objects.get(slug="10-m-wind-speed")
        self.assertEqual(speed.transform_type, "vector_magnitude")
        self.assertEqual(speed.collection, self.collection)
        self.assertEqual(speed.source_unit, self.ms)
        self.assertEqual(
            [(b.block_type, b.value["source_name"]) for b in speed.sources],
            [
                ("u_component", "u10"),
                ("v_component", "v10"),
            ],
        )

    def test_the_speed_can_be_expressed_in_another_unit(self):
        self._post(self._existing() + [self._new(unit_id=self.kmh.pk, value_min=0, value_max=144)])
        speed = Variable.objects.get(slug="10-m-wind-speed")
        self.assertEqual((speed.source_unit, speed.unit), (self.ms, self.kmh))

    def test_a_direction_is_always_degrees_with_nothing_to_convert(self):
        row = self._new(long_name="10 m wind direction", incoming_symbol="", unit_id=self.ms.pk, value_max=360)
        row["derived"]["transform"] = "vector_direction"
        self.assertEqual(self._post(self._existing() + [row]).status_code, 302)

        direction = Variable.objects.get(slug="10-m-wind-direction")
        self.assertEqual(direction.transform_type, "vector_direction")
        self.assertEqual(direction.unit.name, "Degree")
        self.assertEqual(direction.source_unit, direction.unit)

    def test_the_page_says_which_of_the_two_a_derived_variable_is(self):
        direction = self._new(long_name="10 m wind direction", incoming_symbol="", value_max=360)
        direction["derived"]["transform"] = "vector_direction"
        self._post(self._existing() + [self._new(), direction])

        listed = self.client.get(self.variables_url).context["variables"]

        said = {row["name"]: row["derived"]["is_direction"] for row in listed if row["derived"]}
        self.assertEqual(said, {"10 m wind speed": False, "10 m wind direction": True})

    def test_components_in_different_units_are_refused(self):
        Variable.objects.filter(slug="v10").update(source_unit=self.kmh)
        self.assertEqual(self._post(self._existing() + [self._new()]).status_code, 200)
        self.assertFalse(Variable.objects.filter(slug="10-m-wind-speed").exists())

    def test_the_incoming_unit_is_the_components_stored_unit(self):
        # The page may send nothing for it: both components already say what they carry.
        self._post(self._existing() + [self._new(incoming_symbol="")])
        self.assertEqual(Variable.objects.get(slug="10-m-wind-speed").source_unit, self.ms)

    def test_the_same_component_twice_is_refused(self):
        row = self._new()
        row["derived"]["v_source"] = "u10"
        self.assertEqual(self._post(self._existing() + [row]).status_code, 200)
        self.assertFalse(Variable.objects.filter(slug="10-m-wind-speed").exists())

    def test_a_component_named_by_hand_is_accepted(self):
        row = self._new()
        row["derived"]["u_source"] = "u100"
        self.assertEqual(self._post(self._existing() + [row]).status_code, 302)

    def test_a_name_already_used_in_the_collection_is_refused(self):
        row = self._new(long_name="u10")
        self.assertEqual(self._post(self._existing() + [row]).status_code, 200)

    def test_a_collection_of_another_feed_is_refused(self):
        other = Catalog.objects.create(
            organisation=self.feed.catalog.organisation, name="Other", slug="other-2", file_format="grib2"
        )
        foreign = Collection.objects.create(catalog=other, name="Foreign", slug="foreign")
        row = self._new(collection_value=str(foreign.pk))
        self.assertEqual(self._post(self._existing() + [row]).status_code, 200)
        self.assertFalse(Variable.objects.filter(collection=foreign).exists())

    def test_a_variable_is_added_with_nothing_posted_for_the_ones_there(self):
        self.assertEqual(self._post([self._new()]).status_code, 302)

        self.assertTrue(Variable.objects.filter(slug="10-m-wind-speed", collection=self.collection).exists())

    def test_a_stored_derived_variable_shows_its_components_and_a_posted_edit_changes_nothing(self):
        self._post(self._existing() + [self._new()])
        speed = Variable.objects.get(slug="10-m-wind-speed")
        (row,) = [r for r in self.client.get(self.variables_url).context["variables"] if r["slug"] == speed.slug]
        self.assertEqual((row["derived"]["u_source"], row["derived"]["v_source"]), ("u10", "v10"))

        edit = self._row(key=str(speed.pk), long_name="Wind speed 10 m", unit_id=self.kmh.pk, value_max=50)
        self.assertEqual(self._post([edit]).status_code, 302)

        speed.refresh_from_db()
        self.assertEqual((speed.name, speed.unit, speed.value_max), ("10 m wind speed", self.ms, 40))
        self.assertEqual([b.value["source_name"] for b in speed.sources], ["u10", "v10"])
