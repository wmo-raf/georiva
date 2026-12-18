"""Areas above or below thresholds in the admin: suggested, made by the wizard, changed on Settings (#1024).

``kenya``'s forecast precipitation is a running total since each run's start: the
wizard suggests *Undo running total* for it, and asks the levels, the direction and
how many days of each run.
"""

from django.test import SimpleTestCase
from django.urls import reverse

from georiva.processing import products, suggestions
from georiva.processing.models import DerivedProduct
from georiva.processing.workflows import run as workflow
from georiva.processing.workflows.templates import template_catalogue

from .test_products_admin import AdminTestCase
from .workflow_data import PublishedForecastRainfall

TEMPLATE = "core:areas-above-or-below-thresholds"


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
        self.assertEqual(self.client.session["georiva_product_wizard"]["sized"], sized)
        soup = self.soup(reverse("products_wizard", args=["steps"]))
        shown = {name: soup.select_one(f"input[name$='{name}']")["value"] for name in sized}
        self.assertEqual(shown, {"close_km": "11", "min_area_km2": "120", "simplify_km": "2.8"})

    def test_a_running_total_is_offered_undo_running_total(self):
        self.begin()
        steps = reverse("products_wizard", args=["steps"])
        soup = self.soup(steps)
        self.assertIn("running total", self.text(soup, ".gr-running-total"))
        self.assertNotIn("Undo running total", self.step_labels(steps))

        self.assertRedirects(self.client.post(steps, {"action": "undo", "node": "load"}), steps)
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

    def test_the_levels_and_direction_are_asked_and_days_of_each_run(self):
        self.begin()
        steps = reverse("products_wizard", args=["steps"])
        soup = self.soup(steps)
        self.assertEqual([o.get("value") for o in soup.select('select[name="direction"] option')], ["above", "below"])
        refused = self.client.post(steps, {"levels": "", "direction": "above", "statistic": "max"})
        self.assertEqual(refused.status_code, 200)

        self.client.post(steps, {"action": "undo", "node": "load"})
        answers = {
            "levels": "30, 50, 100",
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
                "levels": "20, 40",
                "direction": "below",
                "statistic": "min",
                "close_km": "0",
                "min_area_km2": "0",
                "simplify_km": "0",
                "holes": "on",
            },
        )
        self.made.refresh_from_db()
        self.assertEqual(self.made.arguments["levels"], [20, 40])
        self.assertEqual(self.made.arguments["direction"], "below")
        self.assertTrue(self.made.arguments["holes"])

    def test_undo_running_total_is_added_there_too(self):
        self.assertIn("running total", self.text(self.soup(self.url("steps")), ".gr-running-total"))
        self.client.post(self.url("steps"), {"action": "undo", "node": "load"})
        self.made.refresh_from_db()
        self.assertIn("deaccumulate", workflow.process_ids(self.made.graph))
        self.assertEqual(self.made.arguments["statistic"], "sum")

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
        self.assertIn("Highest", shown)
        self.assertNotIn("Statistic max", shown)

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
        self.made.graph, self.made.arguments = products.undo_running_total(self.made.graph, self.made.arguments, "load")
        self.made.save()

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
