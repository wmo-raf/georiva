"""Areas above or below thresholds in the admin: suggested, made by the wizard, changed on Settings (#1024).

``kenya``'s forecast precipitation is a running total since each run's start: the
wizard suggests *Undo running total* for it, and asks the levels, the direction and
how many days of each run.
"""

from bs4 import BeautifulSoup
from django.test import SimpleTestCase
from django.urls import reverse

from georiva.ingestion.models import RunIngestion
from georiva.processing import products, suggestions
from georiva.processing.models import DerivedProduct
from georiva.processing.products.level_styles import SHADES
from georiva.processing.workflows import run as workflow
from georiva.processing.workflows.templates import template_catalogue

from .test_products_admin import AdminTestCase, as_shown
from .workflow_data import PublishedForecastRainfall

TEMPLATE = "core:areas-above-or-below-thresholds"


def level_rows(page) -> list[tuple[str, str, str]]:
    """Each level row on a page: its value, colour and name."""
    soup = BeautifulSoup(page, "html.parser") if isinstance(page, bytes) else page
    return [tuple(field.get("value", "") for field in row.select("input")) for row in soup.select("[data-gr-level]")]


class ThresholdAdminTestCase(AdminTestCase, PublishedForecastRainfall):
    def begin(self):
        self.client.post(reverse("products_new"), {"template": TEMPLATE})
        self.client.post(reverse("products_wizard", args=["inputs"]), {"load": self.tp.pk})

    def step_labels(self, url):
        return [s.get_text(strip=True) for s in self.soup(url).select(".gr-product-step__label")]


class SuggestionTests(ThresholdAdminTestCase):
    def test_suggested_for_a_continuous_forecast_variable_only(self):
        found = {
            (s.template.id, s.variable.slug)
            for s in suggestions.suggestions([self.forecast, self.collection], self.organisation)
        }
        self.assertIn((TEMPLATE, "tp"), found)
        self.assertNotIn((TEMPLATE, "t2m"), found)
        # The template for every new period of data that is not a forecast is not offered a forecast.
        self.assertNotIn(("core:areas-above-or-below-thresholds-per-period", "tp"), found)

    def test_convective_precipitation_and_skin_temperature_are_suggested(self):
        """AIFS's, once their names say what they measure (harvest/standard_names.py)."""
        from georiva.core.models import Variable

        from .workflow_data import unit

        for slug, standard_name, symbol in (
            ("cp", "convective_precipitation_amount", "mm"),
            ("skt", "surface_temperature", "°C"),
        ):
            Variable.objects.create(
                collection=self.forecast,
                name=slug,
                slug=slug,
                source_unit=unit(symbol),
                unit=unit(symbol),
                standard_name=standard_name,
            )
        found = {(s.template.id, s.variable.slug) for s in suggestions.suggestions([self.forecast], self.organisation)}
        self.assertIn((TEMPLATE, "cp"), found)
        self.assertIn((TEMPLATE, "skt"), found)

    def test_a_wind_component_is_not_suggested(self):
        from georiva.core.models import Variable

        from .workflow_data import unit

        Variable.objects.create(
            collection=self.forecast,
            name="10 m u wind",
            slug="10u",
            source_unit=unit("m/s"),
            unit=unit("m/s"),
            standard_name="eastward_wind",
        )
        found = {(s.template.id, s.variable.slug) for s in suggestions.suggestions([self.forecast], self.organisation)}
        self.assertNotIn((TEMPLATE, "10u"), found)


class WizardTests(ThresholdAdminTestCase):
    def test_the_clean_up_is_sized_by_the_forecasts_cells(self):
        """AIFS-like here: 0.05° cells, about 5.6 km. Shown on Steps, and changed there."""
        self.begin()
        sized = {"close_km": 11, "min_area_km2": 120, "simplify_km": 2.8}
        self.assertEqual(self.client.session["georiva_product_wizard"]["sized"], {**sized, "statistic": "sum"})
        soup = self.soup(reverse("products_wizard", args=["steps"]))
        shown = {name: soup.select_one(f"input[name$='{name}']")["value"] for name in sized}
        self.assertEqual(shown, {"close_km": "11", "min_area_km2": "120", "simplify_km": "2.8"})

    def test_a_running_total_is_undone_once_it_is_chosen_and_a_day_is_its_total(self):
        self.begin()
        steps = reverse("products_wizard", args=["steps"])
        self.assertEqual(self.client.session["georiva_product_wizard"]["sized"]["statistic"], "sum")
        soup = self.soup(steps)
        self.assertEqual(soup.select_one('select[name="statistic"] option[selected]').get("value"), "sum")
        self.assertEqual(
            self.step_labels(steps),
            [
                "Load dataset",
                "Undo running total",
                "Over a forecast window",
                "Areas above or below thresholds",
                "Clean up polygons",
            ],
        )
        self.assertIsNone(self.soup(steps).select_one(".gr-running-total"))

    def test_a_clean_up_that_changes_whole_cells_is_said_and_refuses_nothing(self):
        self.begin()
        steps = reverse("products_wizard", args=["steps"])
        self.assertIsNone(self.soup(steps).select_one(".gr-product-step__advice"))
        answers = {
            "levels": "3",
            "direction": "above",
            "statistic": "sum",
            "areas__outline": "cells",
            "close_km": "10",
            "min_area_km2": "100",
            "simplify_km": "2",
        }
        # Next goes on, and says it on the page it goes to: the card is no longer in view.
        response = self.client.post(steps, answers, follow=True)
        self.assertRedirects(response, reverse("products_wizard", args=["schedule"]))
        self.assertContains(response, "Step 5, Clean up polygons: These areas are whole cells")
        self.assertIn("These areas are whole cells", self.text(self.soup(steps), "#step-clean"))
        exact = {**answers, "close_km": "0", "min_area_km2": "0", "simplify_km": "0"}
        self.assertNotContains(self.client.post(steps, exact, follow=True), "These areas are whole cells")
        self.assertIsNone(self.soup(steps).select_one(".gr-product-step__advice"))

    def test_the_levels_and_direction_are_asked_and_days_of_each_run(self):
        self.begin()
        steps = reverse("products_wizard", args=["steps"])
        soup = self.soup(steps)
        self.assertEqual([o.get("value") for o in soup.select('select[name="direction"] option')], ["above", "below"])
        refused = self.client.post(steps, {"levels": "", "direction": "above", "statistic": "max"})
        self.assertEqual(refused.status_code, 200)

        answers = {
            "levels": ["100", "30", "50"],
            "direction": "above",
            "statistic": "sum",
            "close_km": "10",
            "min_area_km2": "100",
            "simplify_km": "2",
        }
        self.assertRedirects(self.client.post(steps, answers), reverse("products_wizard", args=["schedule"]))
        schedule = reverse("products_wizard", args=["schedule"])
        self.assertEqual(self.soup(schedule).select_one('input[name="days"]').get("value"), "5")
        self.client.post(schedule, {"days": "3"})
        self.client.post(
            reverse("products_wizard", args=["outputs"]),
            {"name": "Heavy rain", "slug": "heavy-rain", "catalog": self.ecmwf.pk},
        )
        self.assertIn("3 days", self.text(self.soup(reverse("products_wizard", args=["publish"])), ".gr-product-facts"))
        self.client.post(reverse("products_wizard", args=["publish"]), {"action": "draft"})

        product = DerivedProduct.objects.get(slug="heavy-rain")
        self.assertEqual(product.run_mode, DerivedProduct.RunMode.PER_RUN)
        self.assertEqual(product.arguments["levels"], [30, 50, 100])
        self.assertEqual(product.arguments["holes"], False)
        self.assertEqual(product.arguments["statistic"], "sum")
        self.assertEqual(product.arguments["days"], 3)
        self.assertIn("deaccumulate", workflow.process_ids(product.graph))
        products.validate(product)
        # Not chosen, each has the shade of its place.
        shown = products.level_styles.shown(product.level_styles, product.arguments["levels"])
        self.assertEqual([level["color"] for level in shown], list(SHADES[:3]))

    def test_the_colours_and_names_chosen_in_the_wizard_are_the_products(self):
        self.begin()
        steps = reverse("products_wizard", args=["steps"])
        answers = {"levels": ["30", "50"], "levels__color": ["#00ff00", "#FF0000"], "levels__name": ["", "Heavy rain"]}
        self.client.post(steps, {**answers, "direction": "above", "statistic": "sum"})
        self.assertEqual(level_rows(self.soup(steps)), [("30", "#00ff00", ""), ("50", "#ff0000", "Heavy rain")])
        self.client.post(reverse("products_wizard", args=["schedule"]), {"days": "3"})
        self.client.post(
            reverse("products_wizard", args=["outputs"]),
            {"name": "Heavy rain", "slug": "heavy-rain", "catalog": self.ecmwf.pk},
        )
        self.client.post(reverse("products_wizard", args=["publish"]), {"action": "draft"})
        self.assertEqual(
            DerivedProduct.objects.get(slug="heavy-rain").level_styles,
            {"30": {"color": "#00ff00", "name": ""}, "50": {"color": "#ff0000", "name": "Heavy rain"}},
        )


class LevelRowsTests(ThresholdAdminTestCase):
    """A step's levels, a row each: what is shown at once, and what waits in the draft."""

    def setUp(self):
        super().setUp()
        self.made = products.from_template(
            template_catalogue.get(TEMPLATE),
            organisation=self.organisation,
            name="Heavy rain",
            slug="heavy-rain",
            inputs={"load": self.tp},
            arguments={"levels": [10, 50]},
        )
        self.url = reverse("products_settings_step", args=[self.made.pk, "steps"])

    def publish(self):
        DerivedProduct.objects.filter(pk=self.made.pk).update(published_digest=self.made.digest())

    def save(self, *rows, **others):
        levels, colors, names = zip(*rows, strict=True)
        posted = {"levels": levels, "levels__color": colors, "levels__name": names, **others}
        response = self.client.post(self.url, {**as_shown(self.soup(self.url)), **posted})
        self.made.refresh_from_db()
        return response

    def test_a_product_never_styled_shows_its_levels_in_the_shades_they_are_drawn_in(self):
        self.assertEqual(level_rows(self.soup(self.url)), [("10", SHADES[0], ""), ("50", SHADES[1], "")])

    def test_a_colour_or_a_name_shows_at_once_and_makes_no_draft(self):
        self.publish()
        digest = self.made.digest()
        self.save(("10", "#00ff00", ""), ("50", "#ff0000", "Heavy rain"))
        self.assertIsNone(self.made.draft)
        self.assertEqual(self.made.digest(), digest)
        self.assertEqual(self.made.level_styles["50"], {"color": "#ff0000", "name": "Heavy rain"})

    def test_a_level_changed_waits_in_the_draft_with_its_rows_colour_and_the_live_one_keeps_its_own(self):
        self.publish()
        self.save(("10", "#00ff00", ""), ("50", "#ff0000", "Heavy rain"))
        self.save(("10", "#00ff00", ""), ("60", "#ff0000", "Heavy rain"))
        self.assertEqual(self.made.arguments["levels"], [10, 50])
        self.assertEqual(self.made.draft["arguments"]["levels"], [10, 60])
        self.assertEqual(self.made.level_styles["60"], self.made.level_styles["50"])
        self.assertEqual(level_rows(self.soup(self.url))[1], ("60", "#ff0000", "Heavy rain"))

    def test_levels_written_in_another_order_are_shown_mildest_first_and_not_changed_by_saving(self):
        DerivedProduct.objects.filter(pk=self.made.pk).update(arguments={**self.made.arguments, "levels": [50, 10]})
        self.made.refresh_from_db()
        self.publish()
        # 50 was written first: it is drawn in the first shade, and keeps it.
        self.assertEqual(level_rows(self.soup(self.url)), [("10", SHADES[1], ""), ("50", SHADES[0], "")])
        self.save(("10", "#00ff00", ""), ("50", "#ff0000", ""))
        self.assertIsNone(self.made.draft)

    def test_what_is_wrong_is_said_and_the_rows_stay_as_typed(self):
        for rows, said in (
            ([("10", "#00ff00", ""), ("10.0", "#ff0000", "")], "10.0 is there twice."),
            ([("10, 20", "#00ff00", "")], "“10, 20” is not a number"),
            ([("nan", "#00ff00", "")], "“nan” is not a number"),
            ([("", "#00ff00", "Heavy rain")], "Write the value of “Heavy rain”."),
            ([("10", "red;}", "")], "is not a colour"),
            ([("", "#00ff00", "")], "Add at least one level."),
        ):
            with self.subTest(said):
                response = self.save(*rows)
                self.assertContains(response, said)
                self.assertEqual([row[0] for row in level_rows(response.content)], [row[0] for row in rows])
                self.assertEqual((self.made.arguments["levels"], self.made.level_styles), ([10, 50], {}))


class SettingsTests(ThresholdAdminTestCase):
    def setUp(self):
        super().setUp()
        self.made = products.from_template(
            template_catalogue.get(TEMPLATE),
            organisation=self.organisation,
            name="Heavy rain",
            slug="heavy-rain",
            inputs={"load": self.tp},
            arguments={"levels": [50]},
        )

    def url(self, step):
        return reverse("products_settings_step", args=[self.made.pk, step])

    def test_the_steps_values_are_changed_there(self):
        self.client.post(
            self.url("steps"),
            {
                "levels": ["20", "40"],
                "direction": "below",
                "statistic": "min",
                "close_km": "0",
                "min_area_km2": "0",
                "simplify_km": "0",
                "holes": "on",
            },
        )
        self.made.refresh_from_db()
        # Below a level, the lower is the more severe: mildest first.
        self.assertEqual(self.made.arguments["levels"], [40, 20])
        self.assertEqual(self.made.arguments["direction"], "below")
        self.assertTrue(self.made.arguments["holes"])

    def test_undo_running_total_is_offered_there_for_a_workflow_without_it(self):
        made = products.from_template(
            template_catalogue.get(TEMPLATE),
            organisation=self.organisation,
            name="Summed as it is",
            slug="summed-as-it-is",
            inputs={"load": self.tp},
            arguments={"levels": [50]},
            graph=products.read_variable(template_catalogue.get(TEMPLATE).graph(), "load", self.organisation, self.tp),
        )
        url = reverse("products_settings_step", args=[made.pk, "steps"])
        self.assertIn("running total", self.text(self.soup(url), ".gr-running-total"))
        self.client.post(url, {"action": "undo", "node": "load"})
        self.made = made
        self.made.refresh_from_db()
        self.assertIn("deaccumulate", workflow.process_ids(self.made.graph))
        self.assertEqual(self.made.arguments["statistic"], "sum")

    def test_a_variable_declared_otherwise_than_its_store_is_said_with_where_to_change_it(self):
        """The real one is a harvest's mapping (test_threshold_products); here only what the page says."""
        from unittest import mock

        from georiva.core.time_statistic import Declared

        def declared(inputs):
            return [(entry, Declared("sum", "run_start")) for entry in inputs if entry.variable is not None]

        with mock.patch.object(products, "declared_otherwise", side_effect=declared):
            soup = self.soup(self.url("steps"))
        said = soup.select_one(".gr-declared-otherwise")
        self.assertIn("Total precipitation", said.get_text())
        self.assertIn("since the run", said.get_text())
        self.assertIn("/time-statistic/", said.select_one("a")["href"])

    def test_the_workflow_tab_names_the_products_settings_in_words(self):
        soup = self.soup(reverse("products_workflow", args=[self.made.pk]))
        shown = " ".join(card.get_text(" ", strip=True) for card in soup.select(".gr-product-step"))
        for code in ("close km", "min area km2", "simplify km", "the product's run", "the product's window"):
            self.assertNotIn(code, shown)
        self.assertIn("set for the whole product", shown)
        self.assertIn("each forecast run, as it closes", shown)

    def test_choices_are_offered_and_shown_in_words(self):
        soup = self.soup(self.url("steps"))
        offered = [o.get_text(strip=True) for o in soup.select('select[name="statistic"] option')]
        self.assertEqual(offered, ["Total", "Mean", "Highest", "Lowest"])
        workflow_tab = self.soup(reverse("products_workflow", args=[self.made.pk]))
        shown = " ".join(card.get_text(" ", strip=True) for card in workflow_tab.select(".gr-product-step"))
        self.assertIn("Statistic Total", shown)
        self.assertNotIn("Statistic sum", shown)

    def test_the_steps_dataset_offers_only_forecasts_grouped_as_on_inputs(self):
        soup = self.soup(self.url("steps"))
        select = next(s for s in soup.select("select") if "Total precipitation" in s.get_text())
        offered = [o.get_text(strip=True) for o in select.select("option")]
        self.assertFalse([o for o in offered if "Daily" in o or "t2m" in o.lower()], offered)
        self.assertEqual([g.get("label") for g in select.select("optgroup")], ["Fits this input"])

    def test_when_it_runs_is_how_many_days(self):
        self.client.post(self.url("schedule"), {"days": "2"})
        self.made.refresh_from_db()
        self.assertEqual(self.made.arguments["days"], 2)
        self.assertIn("2 days", self.text(self.soup(reverse("products_page", args=[self.made.pk])), "body"))


class PreviewTests(ThresholdAdminTestCase):
    def test_with_no_closed_run_it_says_there_is_none_yet(self):
        made = products.from_template(
            template_catalogue.get(TEMPLATE),
            organisation=self.organisation,
            name="Heavy rain",
            slug="heavy-rain",
            inputs={"load": self.tp},
            arguments={"levels": [50]},
        )
        soup = self.soup(reverse("products_preview", args=[made.pk]))
        error = self.text(soup, ".help-critical")
        self.assertIn("No run of its forecast has closed yet", error)
        self.assertNotIn("variant", error)


class AreasPreviewTests(ThresholdAdminTestCase):
    """The preview of a step drawing areas draws them over its field and says what each level holds."""

    def setUp(self):
        import shutil
        import tempfile

        from django.conf import settings
        from django.test import override_settings

        from georiva.core.storage import storage
        from georiva.ingestion.models import RunIngestion

        super().setUp()
        previews_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, previews_dir, ignore_errors=True)
        override = override_settings(
            STORAGES={
                **settings.STORAGES,
                "georiva-previews": {
                    "BACKEND": "django.core.files.storage.FileSystemStorage",
                    "OPTIONS": {"location": previews_dir},
                },
            }
        )
        override.enable()
        self.addCleanup(override.disable)
        storage.forget_buckets()
        self.run.close(RunIngestion.Closer.MANUAL)
        self.made = products.from_template(
            template_catalogue.get(TEMPLATE),
            organisation=self.organisation,
            name="Heavy rain",
            slug="heavy-rain",
            inputs={"load": self.tp},
            arguments={"levels": [30, 500], "holes": False, "days": 1, "min_area_km2": 0, "close_km": 0},
        )

    def previewed(self):
        from unittest import mock

        from georiva.processing.tasks import preview_task

        url = reverse("products_preview", args=[self.made.pk])
        inline = mock.patch.object(preview_task, "delay", side_effect=lambda **kw: preview_task.apply(kwargs=kw))
        with inline:
            self.client.post(url)
        return self.client.get(url)

    def test_the_areas_are_drawn_on_the_map(self):
        import json

        response = self.previewed()
        config = response.context["map"]
        document = json.loads(self.client.get(config["areas"]).content)
        self.assertEqual([f["properties"]["level"] for f in document["features"]], [30, 500])
        self.assertEqual(document["features"][0]["geometry"]["type"], "MultiPolygon")

    def test_each_levels_areas_are_said(self):
        from bs4 import BeautifulSoup

        soup = BeautifulSoup(self.previewed().content, "html.parser")
        said = [li.get_text(" ", strip=True) for li in soup.select(".gr-preview-areas li")]
        self.assertEqual(len(said), 2)
        self.assertRegex(said[0], r"^Above 30 mm : 1 area, [\d,]+ km², highest inside [\d.]+ mm$")
        self.assertEqual(said[1], "Above 500 mm : no area")

    def test_a_field_preview_has_no_areas(self):
        from unittest import mock

        from georiva.processing.tasks import preview_task

        url = reverse("products_preview", args=[self.made.pk]) + "?step=load"
        with mock.patch.object(preview_task, "delay", side_effect=lambda **kw: preview_task.apply(kwargs=kw)):
            self.client.post(url)
        response = self.client.get(url)
        self.assertIn("image", response.context["map"])
        self.assertNotIn("areas", response.context["map"])
        self.assertIsNone(response.context.get("preview_areas"))


class OutputFactsTests(SimpleTestCase):
    def test_areas_say_how_large_in_whole_square_kilometres_and_the_highest_inside(self):
        from georiva.processing.views.product_page import output_facts

        facts, _ = output_facts(
            {
                "direction": "above",
                "units": "mm",
                "empty": False,
                "levels": [
                    {"level": 50.0, "polygons": 3, "area_km2": 12345.678, "max": 87.2345, "min": 50.1, "empty": False},
                    {"level": 100.0, "polygons": 1, "area_km2": 4.26, "max": 101.0, "min": 100.2, "empty": False},
                ],
            }
        )
        self.assertEqual(
            facts,
            [
                ("Above 50 mm", "3 areas, 12,346 km², highest inside 87.23 mm"),
                ("Above 100 mm", "1 area, 4.3 km², highest inside 101 mm"),
            ],
        )

    def test_a_level_its_product_names_is_said_by_its_name(self):
        from georiva.processing.output_facts import area_counts, output_facts

        summary = {"direction": "above", "units": "mm", "levels": [{"level": 50.0, "polygons": 3, "area_km2": 12}]}
        styles = {"50": {"color": "#ff0000", "name": "Heavy rain"}}
        self.assertEqual(output_facts(summary, styles)[0][0][0], "Heavy rain (above 50 mm)")
        self.assertEqual(area_counts(summary, styles), [("Heavy rain (above 50 mm)", "3 areas")])

    def test_below_a_level_the_lowest_inside_is_said(self):
        from georiva.processing.views.product_page import output_facts

        facts, _ = output_facts(
            {
                "direction": "below",
                "units": "dimensionless",
                "empty": False,
                "levels": [
                    {"level": -1.5, "polygons": 2, "area_km2": 800.4, "max": -1.6, "min": -2.41, "empty": False}
                ],
            }
        )
        self.assertEqual(facts, [("Below -1.5", "2 areas, 800 km², lowest inside -2.41")])


class PublishBeforeAnyUnitTests(ThresholdAdminTestCase):
    """A product with nothing to make yet: its Publish page says what it waits for, not that all is made."""

    MADE = "already made"

    def areas(self, template, variable, **arguments):
        return products.from_template(
            template_catalogue.get(template),
            organisation=self.organisation,
            name="Areas",
            slug="areas",
            inputs={"load": variable},
            arguments={"levels": [30], **arguments},
        )

    def publish_text(self, product):
        return self.soup(reverse("products_publish", args=[product.pk])).get_text(" ", strip=True)

    def test_a_forecast_with_no_closed_run_is_said(self):
        text = self.publish_text(self.areas(TEMPLATE, self.tp))
        self.assertIn("No run of its forecast has closed yet", text)
        self.assertNotIn(self.MADE, text)

    def test_data_with_no_period_yet_is_said(self):
        from georiva.core.models import Item

        Item.objects.filter(collection=self.variable.collection).delete()
        text = self.publish_text(self.areas(f"{TEMPLATE}-per-period", self.variable))
        self.assertIn("No period of its data has arrived yet", text)
        self.assertNotIn(self.MADE, text)

    def test_a_live_product_still_waiting_is_said_changed_or_not(self):
        product = self.areas(TEMPLATE, self.tp)
        products.publish(product)
        self.assertIn("No run of its forecast has closed yet", self.publish_text(product))
        products.edit(product, arguments={**product.arguments, "levels": [50]})
        text = self.publish_text(product)
        self.assertIn("No run of its forecast has closed yet", text)
        self.assertNotIn("all 0", text)

    def test_a_product_whose_outputs_are_made_runs_nothing(self):
        self.run.close(RunIngestion.Closer.MANUAL)
        product = self.areas(TEMPLATE, self.tp)
        self.client.post(reverse("products_publish", args=[product.pk]))
        product.refresh_from_db()
        self.assertTrue(product.output_collection.items.exists())
        self.assertIn(self.MADE, self.publish_text(product))
