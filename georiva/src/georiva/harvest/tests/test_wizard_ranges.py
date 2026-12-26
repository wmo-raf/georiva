"""
What the Harvest Feed Wizard saves of a value range, an end date and a name is
what the page said (#1077). Driven through the wizard's own pages, sending back
what each page was rendered with; the only fake is the Upstream.
"""

import re
from datetime import UTC, datetime, timedelta

from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Catalog, Unit, Variable
from georiva.harvest.harvester import harvest
from georiva.harvest.models import HarvestFeed
from georiva.harvest.settings_forms import HarvestScheduleForm
from georiva.harvest.upstream import AssetProbe, UpstreamAsset

from .support import HarvestFeedMixin
from .test_harvest_wizard import BUCKET, COG, WizardMixin, month, step
from .test_harvest_wizard_store import RUN_STEP_GRID, WHOLE_FIELD, StoreWizardMixin
from .test_settings_add_variables import ItemsFeedMixin, StoreFeedMixin

PROVIDERS_UNIT = "Lowest and highest values in the provider’s unit"


def inputs(page) -> dict:
    """What a browser would send of a page's text, number and hidden boxes, untouched."""
    sent = {}
    for tag in re.findall(r"<input\b[^>]*>", page.content.decode()):
        said = dict(re.findall(r'(\w+)="([^"]*)"', tag))
        if said.get("name") and said.get("type") in ("text", "number", "hidden"):
            sent[said["name"]] = said.get("value", "")
    return sent


class ARangeOfNoDeclaredUnitTests(StoreWizardMixin, TestCase):
    """The provider does not say what its values are in: the range read of them is in
    that unit, whatever it is, and so is one typed over it."""

    def setUp(self):
        super().setUp()
        self.kelvin = Unit.objects.get(symbol="K")
        self.arrays["temperature_2m"] = (RUN_STEP_GRID, WHOLE_FIELD, {"title": "2 metre temperature"})
        self.upstream.field_ranges["temperature_2m"] = (233.4, 310.2)
        self.store()
        self.reach_fields()

    def in_kelvin_shown_in_celsius(self, page, **typed):
        """The operator says the values are in K, to be shown in °C."""
        return self.tick(0, **{**inputs(page), "source_unit_0": self.kelvin.pk, "unit_0": self.celsius.pk, **typed})

    def saved_range(self):
        self.save_store()
        variable = Variable.objects.get()
        return variable.value_min, variable.value_max

    def test_left_as_read_it_is_in_the_providers_unit(self):
        page = self.tick(0)

        self.assertContains(page, PROVIDERS_UNIT)
        self.assertRedirects(self.in_kelvin_shown_in_celsius(page), step(5))
        self.assertEqual(self.saved_range(), (230.0, 320.0))
        self.assertEqual(Variable.objects.get().served_range, (-43.15, 46.85))

    def test_typed_it_is_in_the_unit_the_page_says(self):
        page = self.tick(0)

        self.in_kelvin_shown_in_celsius(page, low_0="250", high_0="300")

        self.assertEqual(self.saved_range(), (250.0, 300.0))

    def test_a_refused_page_says_the_same_unit_and_keeps_the_numbers(self):
        page = self.tick(0)

        refused = self.in_kelvin_shown_in_celsius(page, source_unit_0="")

        self.assertContains(refused, PROVIDERS_UNIT)
        self.in_kelvin_shown_in_celsius(refused)
        self.assertEqual(self.saved_range(), (230.0, 320.0))

    def test_another_unit_given_on_a_later_visit_relabels_the_numbers_and_changes_none(self):
        self.in_kelvin_shown_in_celsius(self.tick(0))
        again = self.client.get(step(4))
        self.assertContains(again, PROVIDERS_UNIT)
        millimetres = Unit.objects.get(symbol="mm")

        self.tick(0, **{**inputs(again), "source_unit_0": millimetres.pk, "unit_0": millimetres.pk})

        self.assertEqual(self.saved_range(), (230.0, 320.0))


class ARangeOfAFileWithNoDeclaredUnitTests(WizardMixin, TestCase):
    def test_left_as_read_it_is_in_the_providers_unit(self):
        self.upstream.items = []
        for n in (1, 2, 3):
            self.add_month(n, unit="")
        self.reach_step(4)
        page = self.client.get(step(4))
        self.assertContains(page, PROVIDERS_UNIT)

        metres = Unit.objects.get(symbol="m")
        self.choose_images(**{**inputs(page), "source_unit_0": self.mm.pk, "unit_0": metres.pk})
        self.save()

        variable = Variable.objects.get()
        self.assertEqual((variable.value_min, variable.value_max), (0.0, 300.0))
        self.assertEqual(variable.served_range, (0.0, 0.3))


class ARangeAddedFromTheCatalogTests(StoreFeedMixin, TestCase):
    def add_u_in_kelvin(self, **typed):
        self.upstream.field_ranges["wind_u_10m"] = (233.4, 310.2)
        u = self.wind_index("wind_u_10m")
        url = self.open_add().redirect_chain[-1][0]
        places = {f"allow_{self.gfs}": "on", f"use_{u}": "on"}
        page = self.client.post(url, places)
        self.assertContains(page, PROVIDERS_UNIT)
        kelvin = Unit.objects.get(symbol="K")
        data = {**inputs(page), **places, f"source_unit_{u}": kelvin.pk, f"unit_{u}": self.celsius.pk}
        data.update({f"{name}_{u}": value for name, value in typed.items()})
        self.client.post(url, data)
        added = Variable.objects.get(slug="wind_u_10m")
        return added.value_min, added.value_max

    def test_left_as_read_it_is_in_the_providers_unit(self):
        self.assertEqual(self.add_u_in_kelvin(), (230.0, 320.0))

    def test_typed_it_is_in_the_unit_the_page_says(self):
        self.assertEqual(self.add_u_in_kelvin(low="250", high="300"), (250.0, 300.0))


class ARangeOfAnImageAddedFromTheCatalogTests(ItemsFeedMixin, TestCase):
    def test_left_as_read_it_is_in_the_providers_unit(self):
        for item in self.upstream.items:
            if "anomaly" in item.assets:
                href = item.assets["anomaly"].href
                item.assets["anomaly"] = UpstreamAsset(href=href, media_type=COG, title="Rainfall anomaly")
                self.upstream.probes[href] = AssetProbe(
                    readable=True, tiled=True, overviews=True, crs="EPSG:4326", value_min=-50, value_max=50
                )
        page = self.open_add()
        self.assertContains(page, PROVIDERS_UNIT)

        metres = Unit.objects.get(symbol="m")
        self.add_anomaly(**{**inputs(page), "source_unit_1": self.mm.pk, "unit_1": metres.pk})

        added = Variable.objects.get(slug="anomaly")
        # Rounded outward, as every range read is.
        self.assertEqual((added.value_min, added.value_max), (-100.0, 100.0))


class TheLastDayTests(WizardMixin, TestCase):
    def test_every_step_of_the_last_day_is_shown(self):
        self.upstream.items = []
        for hour in (0, 6, 12, 18, 24):
            when = month(1) + timedelta(hours=hour)
            asset = UpstreamAsset(href=f"s3://{BUCKET}/rain{hour}.tif", media_type=COG, unit="mm")
            self.upstream.add_item(when, {"rainfall": asset}, id=f"h{hour}")
        self.reach_step(5)
        self.assertContains(self.client.get(step(5)), "The whole of this day is shown")
        self.save(window_start="2026-01-15", window_end="2026-01-15")
        feed = HarvestFeed.objects.get()

        self.assertEqual(harvest(feed, upstream=self.upstream).indexed, 4)

    def test_the_schedule_step_shows_the_end_and_keeps_it_when_saved_again(self):
        self.reach_step(5)
        self.save(window_start="2026-01-15", window_end="2026-01-15")
        feed = HarvestFeed.objects.get()
        end = datetime(2026, 1, 15, 23, 59, 59, tzinfo=UTC)
        self.assertEqual(feed.window_end, end)
        url = reverse("data_feed_edit", kwargs={"pk": feed.pk})

        page = self.client.get(url)
        self.assertContains(page, 'value="2026-01-15 23:59:59"')
        self.client.post(url, {**inputs(page), "is_active": "on", "interval_minutes": "720"})

        feed.refresh_from_db()
        self.assertEqual((feed.interval_minutes, feed.window_end), (720, end))


class AnEndTypedAsADayTests(HarvestFeedMixin, TestCase):
    """On Schedule, as in the wizard, a day with no time is the whole of that day where a window ends."""

    ENDS = ("window_end", "materialize_end")

    def read(self, **typed):
        kept = {"name": "x", "interval_minutes": self.feed.interval_minutes}
        form = HarvestScheduleForm({**kept, **typed}, instance=self.feed)
        self.assertTrue(form.is_valid(), form.errors)
        return form.cleaned_data

    def test_a_window_ends_with_the_day_and_starts_with_it(self):
        read = self.read(**dict.fromkeys(("window_start", "materialize_start", *self.ENDS), "2026-01-15"))

        for name in self.ENDS:
            self.assertEqual(read[name], datetime(2026, 1, 15, 23, 59, 59, tzinfo=UTC), name)
        for name in ("window_start", "materialize_start"):
            self.assertEqual(read[name], datetime(2026, 1, 15, tzinfo=UTC), name)

    def test_a_time_that_is_typed_is_kept_midnight_too(self):
        for typed in ("2026-01-15 00:00", "2026-01-15T00:00:00Z"):
            read = self.read(**dict.fromkeys(self.ENDS, typed))
            for name in self.ENDS:
                with self.subTest(typed, name=name):
                    self.assertEqual(read[name], datetime(2026, 1, 15, tzinfo=UTC))


class NamesThatAreTooLongTests(WizardMixin, TestCase):
    def marked(self, response, name):
        """The error shown beside the box called `name`, or nothing."""
        self.assertEqual(response.status_code, 200)
        found = re.search(rf'id="{name}-error"[^>]*>(.*?)</div>', response.content.decode(), flags=re.S)
        return found.group(1) if found else ""

    def test_a_long_title_is_offered_as_names_that_can_be_saved(self):
        title = "Monthly rainfall estimates " * 20
        self.upstream.collections = [type(self.upstream.collections[0])(id="rainfall_chirps_monthly", title=title)]
        self.reach_step(5)
        offered = self.client.get(step(5)).context["form"]
        self.assertEqual(len(offered["feed_name"]), 255)
        self.assertEqual(len(offered["new_catalog_name"]), 255)
        self.assertLessEqual(len(offered["new_catalog_slug"]), 100)
        self.assertFalse(offered["new_catalog_slug"].endswith("-"))

        names = {name: offered[name] for name in ("feed_name", "new_catalog_name", "new_catalog_slug")}
        self.save(**names)

        self.assertEqual(HarvestFeed.objects.get().catalog.slug, offered["new_catalog_slug"])

    def test_each_name_typed_too_long_on_the_last_step_is_marked_and_saves_nothing(self):
        self.reach_step(5)
        for name, most in (("feed_name", 255), ("new_catalog_name", 255), ("new_catalog_slug", 100)):
            with self.subTest(name):
                refused = self.save(**{name: "a" * (most + 1)})

                self.assertIn(f"{most} characters or fewer", self.marked(refused, name))
                self.assertIn("Nothing was saved", self.errors(refused))
                self.assertContains(refused, "a" * (most + 1))
                self.assertFalse(HarvestFeed.objects.exists())
                self.assertFalse(Catalog.objects.exists())

    def test_a_short_name_made_from_a_long_name_is_cut_to_fit(self):
        self.reach_step(5)

        self.save(new_catalog_name="a" * 150, new_catalog_slug="")

        self.assertEqual(HarvestFeed.objects.get().catalog.slug, "a" * 100)

    def test_a_name_no_short_name_can_be_made_of_is_marked(self):
        self.reach_step(5)

        refused = self.save(new_catalog_name="የዝናብ መጠን", new_catalog_slug="")

        self.assertIn("letters", self.marked(refused, "new_catalog_slug"))

    def test_the_new_catalogs_names_are_not_judged_when_another_is_used(self):
        catalog = Catalog.objects.create(organisation=self.organisation, name="Rain", slug="rain")
        self.reach_step(5)

        self.save(catalog_mode="select", catalog_id=catalog.pk, new_catalog_slug="a" * 101)

        self.assertEqual(HarvestFeed.objects.get().catalog, catalog)

    def test_a_variables_name_typed_too_long_is_marked(self):
        self.reach_step(4)

        refused = self.choose_images(name_0="a" * 201)

        self.assertIn("200 characters or fewer", self.marked(refused, "name_0"))
        self.assertRedirects(self.client.get(step(5)), step(4))

    def test_a_variables_long_title_is_offered_as_a_name_that_can_be_saved(self):
        self.upstream.items = []
        for n in (1, 2, 3):
            self.add_month(n, title="Rain " * 60, key="rain" * 40)
        self.reach_step(4)
        page = self.client.get(step(4))

        self.choose_images(name_0=page.context["rows"][0]["name"])
        self.save()

        variable = Variable.objects.get()
        self.assertEqual(variable.name, ("Rain " * 40).strip())
        self.assertEqual(variable.slug, "rain" * 25)

    def test_an_emptied_name_falls_back_to_a_title_cut_to_fit(self):
        self.upstream.items = []
        for n in (1, 2, 3):
            self.add_month(n, title="R" * 230)
        self.reach_step(4)

        self.choose_images(name_0="")
        self.save()

        self.assertEqual(Variable.objects.get().name, "R" * 200)

    def test_an_id_too_long_to_keep_is_refused_and_not_a_server_error(self):
        self.upstream.items = []
        for n in (1, 2, 3):
            self.add_month(n, key="k" * 256)
        self.reach_step(5)

        refused = self.save()

        self.assertIn("could not be saved", self.errors(refused))
        self.assertFalse(Catalog.objects.exists())


class AFieldsNameThatIsTooLongTests(StoreWizardMixin, TestCase):
    marked = NamesThatAreTooLongTests.marked

    def test_typed_it_is_marked(self):
        self.reach_fields()

        refused = self.choose_temperature(name_0="a" * 201)

        self.assertIn("200 characters or fewer", self.marked(refused, "name_0"))

    def test_a_wind_over_long_paths_is_named_to_fit(self):
        long = "wind_%s" + "_very" * 45
        for part in ("u", "v"):
            self.arrays[long % part] = (RUN_STEP_GRID, WHOLE_FIELD, {"unit": "m/s"})
        self.store()
        page = self.reach_fields()
        u, v = (next(row["index"] for row in page.context["rows"] if row["path"] == long % part) for part in "uv")
        page = self.tick(u, v)
        typed = {f"name_{u}": "East", f"name_{v}": "North", f"speed_{u}": "on", **self.units(u, v)}

        self.assertRedirects(self.tick(u, v, **{**inputs(page), **typed}), step(5))
        self.save_store()

        speed = Variable.objects.exclude(name__in=("East", "North")).get()
        self.assertEqual(len(speed.name), 200)

    def units(self, *indexes):
        return {f"unit_{index}": Unit.objects.get(symbol="m/s").pk for index in indexes}


class AnAddedVariablesNameThatIsTooLongTests(ItemsFeedMixin, TestCase):
    marked = NamesThatAreTooLongTests.marked

    def test_typed_it_is_marked_and_nothing_is_added(self):
        refused = self.add_anomaly(name_1="a" * 201)

        self.assertIn("200 characters or fewer", self.marked(refused, "name_1"))
        self.assertEqual(Variable.objects.count(), 1)
