"""The step list in the admin (ADR 0066 §24; #1029), through the Django test client: a product built from an
empty list in the wizard, a product's steps changed on its Settings, what does not fit said in words, a graph
that is not a list read-only, and its JSON behind its own permission."""

import json

from django.contrib.messages import get_messages
from django.core.exceptions import ValidationError
from django.urls import reverse

from georiva.processing import products
from georiva.processing.models import DerivedProduct
from georiva.processing.workflows import run as workflow
from georiva.processing.workflows import step_list
from georiva.processing.workflows.templates import template_catalogue

from .test_products_admin import MEAN, AdminTestCase
from .workflow_data import RANGE, PublishedForecastRainfall, publish_daily, reduce_over_t

STEPS = reverse("products_wizard", args=["steps"])
ADD = reverse("products_wizard_steps_add")


def _said(response) -> list[str]:
    return [str(m) for m in get_messages(response.wsgi_request)]


class EmptyListWizardTests(AdminTestCase):
    def test_the_template_step_offers_an_empty_list_with_a_run_mode(self):
        soup = self.soup(reverse("products_new"))
        modes = [i["value"] for i in soup.select('.gr-product-blank input[name="blank"]')]
        self.assertEqual(modes, ["fixed", "per_arrival", "per_run"])

    def test_an_empty_list_asks_for_a_dataset_first_and_goes_no_further(self):
        self.assertRedirects(self.client.post(reverse("products_new"), {"blank": "fixed"}), STEPS)
        soup = self.soup(STEPS)
        self.assertEqual(soup.select(".gr-product-step"), [])
        self.assertIn("There are no steps yet: start with Load dataset.", self.text(soup, ".gr-product-problems"))
        self.assertIsNotNone(soup.select_one('button[name="action"][value="add::0"]'))
        response = self.client.post(STEPS, {"action": "next"})
        self.assertRedirects(response, STEPS)
        self.assertIn("Some steps do not fit yet: see what each says.", _said(response))

    def test_a_product_is_built_step_by_step_and_created(self):
        self.client.post(reverse("products_new"), {"blank": "fixed"})
        # Add Load dataset: the palette, at the start of the list.
        response = self.client.post(STEPS, {"action": "add::0"})
        self.assertRedirects(response, f"{ADD}?lane=&at=0", fetch_redirect_response=False)
        palette = self.soup(ADD, lane="", at="0")
        offered = [form.select_one('input[name="key"]')["value"] for form in palette.select(".gr-object-card form")]
        self.assertEqual(offered, ["load_collection"])
        self.assertIn("Every step needs data before it", palette.get_text(" ", strip=True))
        response = self.client.post(ADD, {"key": "load_collection", "lane": "", "at": "0"})
        self.assertRedirects(response, f"{STEPS}#step-load", fetch_redirect_response=False)

        soup = self.soup(STEPS)
        problems = self.text(soup, "#step-load .gr-product-step__problems")
        self.assertIn("Choose the dataset Load dataset reads.", problems)
        times = [o["value"] for o in soup.select('select[name="load__temporal_extent"] option')]
        self.assertEqual(times, ["given", "years", "all"])
        # Its dataset, then another step after it.
        response = self.client.post(
            STEPS,
            {"steps_form": "1", "load__id": self.variable.pk, "load__temporal_extent": "given", "action": "add::1"},
        )
        self.assertRedirects(response, f"{ADD}?lane=&at=1", fetch_redirect_response=False)
        self.client.post(ADD, {"key": "filter_season", "lane": "", "at": "1"})
        self.client.post(ADD, {"key": "reduce:max", "lane": "", "at": "2"})
        soup = self.soup(STEPS)
        labels = [s.get_text(strip=True) for s in soup.select(".gr-product-step__label")]
        self.assertEqual(labels, ["Load dataset", "Select months or season", "Maximum over time"])
        self.assertIsNone(soup.select_one(".gr-product-problems"))

        self.assertRedirects(
            self.client.post(STEPS, {"steps_form": "1", "filter_season__season": "annual", "action": "next"}),
            reverse("products_wizard", args=["schedule"]),
        )
        self.client.post(reverse("products_wizard", args=["schedule"]), {"start": "2026-01-01", "end": "2026-01-04"})
        self.client.post(
            reverse("products_wizard", args=["outputs"]),
            {"name": "Warmest day", "slug": "t2m-max", "catalog": self.catalog.pk},
        )
        self.client.post(reverse("products_wizard", args=["publish"]), {"action": "draft"})
        product = DerivedProduct.objects.get(slug="t2m-max")
        self.assertEqual(product.template, "")
        self.assertEqual(product.output_variable, "t2m")
        nodes = workflow.nodes(product.graph)
        self.assertEqual(nodes["load"]["arguments"]["id"], "models/daily")
        self.assertEqual(nodes["load"]["arguments"]["units"], self.variable.unit.symbol)
        self.assertEqual([s.label for s in step_list.parse(product.graph)][-1], "Maximum over time")
        products.validate(product)


class TemplateWizardTests(AdminTestCase):
    def test_a_templates_steps_are_changed_before_it_is_made(self):
        self.walk_to_publish()
        self.client.post(ADD, {"key": "reduce:max", "lane": "", "at": "2"})
        self.client.post(STEPS, {"action": "remove:reduce"})
        self.client.post(reverse("products_wizard", args=["publish"]), {"action": "draft"})
        product = DerivedProduct.objects.get(slug="t2m-mean")
        self.assertEqual(product.template, MEAN)
        self.assertEqual([s.label for s in step_list.parse(product.graph)][-1], "Maximum over time")
        products.validate(product)

    def test_a_dataset_chosen_after_the_steps_changed_is_read_by_them(self):
        self.start()
        self.client.post(reverse("products_wizard", args=["inputs"]), {"load": self.variable.pk})
        self.client.post(STEPS, {"action": "remove:season"})
        other = publish_daily(self.materializer, self.catalog, slug="other")[1]
        self.client.post(reverse("products_wizard", args=["inputs"]), {"load": other.pk})
        graph = self.client.session["georiva_product_wizard"]["graph"]
        self.assertEqual(workflow.nodes(graph)["load"]["arguments"]["id"], "models/other")
        self.assertNotIn("season", workflow.nodes(graph))

    def test_a_template_that_is_not_a_list_still_asks_its_season_and_baseline(self):
        self.client.post(reverse("products_new"), {"template": "core:relative-anomaly"})
        self.client.post(reverse("products_wizard", args=["inputs"]), {"load": self.variable.pk})
        soup = self.soup(STEPS)
        self.assertIn("not a simple list of steps", self.text(soup, ".gr-product-not-a-list"))
        self.assertIsNotNone(soup.select_one('select[name="season"]'))
        self.assertEqual(soup.select_one('input[name="baseline__from"]')["value"], "1991")
        response = self.client.post(
            STEPS,
            {"season": "DJF", "baseline": "years", "baseline__from": "1981", "baseline__to": "2010", "action": "next"},
        )
        self.assertRedirects(response, reverse("products_wizard", args=["schedule"]))
        state = self.client.session["georiva_product_wizard"]
        self.assertEqual(state["step_arguments"]["season"], "DJF")
        self.assertEqual(state["step_arguments"]["baseline"], ["1981-01-01T00:00:00Z", "2011-01-01T00:00:00Z"])


class SettingsStepsTests(AdminTestCase):
    def setUp(self):
        super().setUp()
        self.made = self.product()
        self.url = reverse("products_settings_step", args=[self.made.pk, "steps"])

    def ids(self):
        self.made.refresh_from_db()
        target = products.edited(self.made)
        return [s.node_id for s in step_list.parse(target.graph)]

    def test_steps_are_added_moved_and_removed(self):
        add = reverse("products_steps_add", args=[self.made.pk])
        self.client.post(add, {"key": "aggregate_period", "lane": "", "at": "1"})
        self.assertEqual(self.ids(), ["load", "aggregate_period", "season", "reduce"])
        self.client.post(self.url, {"action": "down:aggregate_period"})
        self.assertEqual(self.ids(), ["load", "season", "aggregate_period", "reduce"])
        self.client.post(self.url, {"action": "up:aggregate_period"})
        self.assertEqual(self.ids(), ["load", "aggregate_period", "season", "reduce"])
        self.client.post(self.url, {"action": "remove:season"})
        self.assertEqual(self.ids(), ["load", "aggregate_period", "reduce"])

    def test_steps_move_and_are_removed_while_another_value_is_wrong(self):
        add = reverse("products_steps_add", args=[self.made.pk])
        self.client.post(add, {"key": "aggregate_period", "lane": "", "at": "1"})
        wrong = {"steps_form": "1", "season": "months", "season__months": "13"}
        response = self.client.post(
            self.url, {**wrong, "aggregate_period__period": "month", "action": "down:aggregate_period"}
        )
        self.assertEqual(self.ids(), ["load", "season", "aggregate_period", "reduce"])
        self.assertIn("Some values were not kept", " ".join(_said(response)))
        # A good value posted beside a wrong one is kept.
        self.made.refresh_from_db()
        self.assertEqual(workflow.nodes(self.made.graph)["aggregate_period"]["arguments"]["period"], "month")
        self.client.post(self.url, {**wrong, "action": "remove:aggregate_period"})
        self.assertEqual(self.ids(), ["load", "season", "reduce"])
        response = self.client.post(self.url, {**wrong, "action": "add::1"})
        self.assertRedirects(response, f"{add}?lane=&at=1", fetch_redirect_response=False)
        # Save still refuses the wrong value.
        self.assertContains(self.client.post(self.url, {**wrong, "action": "save"}), "Write months by number, 1 to 12")

    def test_what_is_wrong_with_a_field_out_of_sight_stops_nothing(self):
        saved = self.client.post(self.url, {"season": "DJF", "season__months": "13", "action": "save"})
        self.assertEqual(saved.status_code, 302)

        self.made.refresh_from_db()
        self.assertEqual(products.edited(self.made).arguments["season"], "DJF")

    def test_months_are_asked_when_these_months_is_chosen(self):
        wrapper = self.soup(self.url).select_one('input[name="season__months"]').find_parent(class_="w-field__wrapper")
        self.assertEqual(json.loads(wrapper["data-w-rules"]), {"season": ["months"]})

    def test_a_save_that_changes_nothing_rebuilds_nothing(self):
        """Whatever is left in the fields out of sight."""
        products.publish(self.made)
        self.made.refresh_from_db()
        digest = workflow.digest(self.made.graph, self.made.arguments)
        form = self.soup(self.url).select_one("form.gr-product-builder")
        posted = {field["name"]: field.get("value", "") for field in form.select("input[name]")}
        for select in form.select("select[name]"):
            chosen = select.select_one("option[selected]") or select.select_one("option")
            posted[select["name"]] = "" if select.has_attr("multiple") else chosen["value"]
        posted |= {name: "5" for name in posted if name.endswith(("__months", "__from", "__to", "__values"))}

        self.client.post(self.url, {**posted, "action": "save"})

        self.made.refresh_from_db()
        self.assertFalse(products.has_draft(self.made))
        self.assertEqual(workflow.digest(self.made.graph, self.made.arguments), digest)

    def test_a_published_products_steps_change_in_its_draft(self):
        products.publish(self.made)
        self.client.post(self.url, {"action": "remove:season"})
        self.made.refresh_from_db()
        self.assertTrue(products.has_draft(self.made))
        self.assertIn("season", workflow.nodes(self.made.graph))
        self.assertNotIn("season", workflow.nodes(self.made.draft["graph"]))

    def test_a_steps_values_are_asked_by_its_process_and_kept_where_they_live(self):
        add = reverse("products_steps_add", args=[self.made.pk])
        self.client.post(add, {"key": "aggregate_period", "lane": "", "at": "1"})
        soup = self.soup(self.url)
        fields = soup.select("#step-aggregate_period .gr-product-step__fields select")
        self.assertEqual([f["name"] for f in fields], ["aggregate_period__period", "aggregate_period__reducer"])
        self.assertIn("Choose period for Aggregate to a period.", self.text(soup, "#step-aggregate_period"))
        self.client.post(
            self.url,
            {
                "steps_form": "1",
                "aggregate_period__period": "month",
                "aggregate_period__reducer": "sum",
                "season": "JJA",
            },
        )
        self.made.refresh_from_db()
        node = workflow.nodes(self.made.graph)["aggregate_period"]
        self.assertEqual((node["arguments"]["period"], node["arguments"]["reducer"]), ("month", "sum"))
        # The template's season is the product's argument, asked at its step.
        self.assertEqual(self.made.arguments["season"], "JJA")

    def test_the_season_is_a_season_or_months_by_number(self):
        soup = self.soup(self.url)
        seasons = [o["value"] for o in soup.select('#step-season select[name="season"] option')]
        self.assertEqual(seasons, ["annual", "DJF", "MAM", "JJA", "SON", "months"])
        self.client.post(self.url, {"steps_form": "1", "season": "months", "season__months": "10, 11, 12"})
        self.made.refresh_from_db()
        self.assertEqual(self.made.arguments["season"], [10, 11, 12])
        response = self.client.post(self.url, {"steps_form": "1", "season": "months", "season__months": "13"})
        self.assertContains(response, "Write months by number, 1 to 12")

    def test_the_wrong_order_is_said_in_words(self):
        add = reverse("products_steps_add", args=[self.made.pk])
        self.client.post(add, {"key": "contour_areas", "lane": "", "at": "3"})
        self.client.post(self.url, {"action": "up:contour_areas"})
        soup = self.soup(self.url)
        self.assertIn(
            "Mean over time takes a field, and step 3, Areas above or below thresholds, gives areas.",
            self.text(soup, "#step-reduce .gr-product-step__problems"),
        )
        self.made.refresh_from_db()
        with self.assertRaises(ValidationError) as refused:
            products.publish(self.made)
        self.assertIn("gives areas", str(refused.exception))

    def test_how_areas_are_outlined_is_asked_with_when_to_use_each(self):
        add = reverse("products_steps_add", args=[self.made.pk])
        self.client.post(add, {"key": "contour_areas", "lane": "", "at": "3"})
        soup = self.soup(self.url)
        options = soup.select('#step-contour_areas select[name="contour_areas__outline"] option')
        self.assertEqual([o["value"] for o in options], ["smooth", "cells"])
        self.assertIn("alert classes", self.text(soup, "#step-contour_areas .gr-product-step__fields"))
        self.client.post(self.url, {"steps_form": "1", "contour_areas__outline": "cells"})
        self.made.refresh_from_db()
        self.assertEqual(workflow.nodes(self.made.graph)["contour_areas"]["arguments"]["outline"], "cells")
        # Smooth again, said in the step this time: a value once written may be changed back.
        self.client.post(self.url, {"steps_form": "1", "contour_areas__outline": "smooth"})
        self.made.refresh_from_db()
        self.assertEqual(workflow.nodes(self.made.graph)["contour_areas"]["arguments"]["outline"], "smooth")

    def test_saving_a_steps_defaults_untouched_writes_nothing_into_it(self):
        """A value a step never had, kept at its process's default, is not a change: the product is not rebuilt."""
        add = reverse("products_steps_add", args=[self.made.pk])
        self.client.post(add, {"key": "contour_areas", "lane": "", "at": "3"})
        self.client.post(self.url, {"steps_form": "1", "contour_areas__levels": "30"})
        self.made.refresh_from_db()
        before = self.made.digest()
        self.client.post(self.url, {"steps_form": "1", "contour_areas__outline": "smooth"})
        self.made.refresh_from_db()
        self.assertNotIn("outline", workflow.nodes(self.made.graph)["contour_areas"]["arguments"])
        self.assertEqual(self.made.digest(), before)

    def test_a_palette_entry_that_does_not_fit_says_why(self):
        soup = self.soup(reverse("products_steps_add", args=[self.made.pk]), lane="", at="3")
        unfit = soup.select_one(".gr-product-palette__entry--unfit .gr-product-palette__why")
        self.assertIn("takes areas", soup.get_text(" ", strip=True))
        self.assertIsNotNone(unfit)


class AnomalySettingsTests(AdminTestCase):
    def test_the_baseline_is_asked_as_years(self):
        made = products.from_template(
            template_catalogue.get("core:anomaly"),
            organisation=self.organisation,
            name="Anomaly",
            slug="t2m-anomaly",
            inputs={"load": self.variable},
            arguments={"range": RANGE},
            output_catalog=self.catalog,
        )
        url = reverse("products_settings_step", args=[made.pk, "steps"])
        soup = self.soup(url)
        self.assertEqual(soup.select_one('#step-baseline_load input[name="baseline__from"]')["value"], "1991")
        self.assertEqual(soup.select_one('#step-baseline_load input[name="baseline__to"]')["value"], "2020")
        self.client.post(
            url, {"steps_form": "1", "baseline": "years", "baseline__from": "1981", "baseline__to": "2010"}
        )
        made.refresh_from_db()
        self.assertEqual(made.arguments["baseline"], ["1981-01-01T00:00:00Z", "2011-01-01T00:00:00Z"])
        # The lane is changed the same way: a step added inside it.
        add = reverse("products_steps_add", args=[made.pk])
        self.client.post(add, {"key": "aggregate_period", "lane": "anomaly", "at": "1"})
        made.refresh_from_db()
        lane = step_list.parse(made.graph)[-1].lane
        self.assertEqual([s.node_id for s in lane], ["baseline_load", "aggregate_period", "baseline_season", "normal"])


class GridTests(AdminTestCase, PublishedForecastRainfall):
    def test_a_combine_steps_fields_must_share_a_grid(self):
        graph, subtract = step_list.add(reduce_over_t(), "subtract")
        graph, load = step_list.add(graph, "load_collection", lane_key=subtract)
        graph["process_graph"][load]["arguments"].update({"id": "ecmwf/aifs-tp", "bands": ["tp"], "units": "mm"})
        graph, _mean = step_list.add(graph, "reduce:mean", lane_key=subtract)
        made = products.new_product(
            organisation=self.organisation,
            name="Odd one",
            slug="odd",
            graph=graph,
            arguments={"range": RANGE},
            output_variable="t2m",
            output_catalog=self.catalog,
        )
        soup = self.soup(reverse("products_settings_step", args=[made.pk, "steps"]))
        self.assertIn(
            "Subtract combines two fields on one grid, but Daily and AIFS total precipitation are on different grids.",
            self.text(soup, f"#step-{subtract} .gr-product-step__problems"),
        )
        # Said by a status chip in its header, and its lane under a quiet heading: no coloured border.
        # Core's critical status (core/css/status.css): Wagtail defines no w-status--critical, it drew grey.
        chip = soup.select_one(f"#step-{subtract} > .gr-product-step__head .gr-status.gr-status--critical")
        self.assertEqual(chip.get_text(strip=True), "Does not fit")
        self.assertIsNone(soup.select_one(".w-status--critical"))
        self.assertIsNotNone(soup.select_one('link[href$="core/css/status.css"]'))
        self.assertEqual(self.text(soup, f"#step-{subtract} .gr-product-step__lane-intro"), "Combined with")


class NotAListTests(AdminTestCase):
    def setUp(self):
        super().setUp()
        graph = reduce_over_t()
        graph["process_graph"]["twice"] = {
            "process_id": "subtract",
            "arguments": {"x": {"from_node": "reduce"}, "y": {"from_node": "load"}},
            "result": True,
        }
        del graph["process_graph"]["reduce"]["result"]
        self.made = products.new_product(
            organisation=self.organisation,
            name="Tangled",
            slug="tangled",
            graph=graph,
            arguments={"range": RANGE},
            output_variable="t2m",
            output_catalog=self.catalog,
        )
        self.url = reverse("products_settings_step", args=[self.made.pk, "steps"])

    def test_it_opens_read_only_and_says_why(self):
        soup = self.soup(self.url)
        self.assertIn("not a simple list of steps", self.text(soup, ".gr-product-not-a-list"))
        self.assertIn("Load dataset is read by more than one step", self.text(soup, ".gr-product-not-a-list"))
        self.assertEqual(len(soup.select(".gr-product-step")), 3)
        self.assertIsNone(soup.select_one('button[value^="remove:"]'))
        self.assertIsNone(soup.select_one('button[value^="add:"]'))

    def test_with_no_values_to_choose_it_offers_no_save(self):
        soup = self.soup(self.url)
        self.assertIsNone(soup.select_one(".gr-settings-tab__actions"))

    def test_its_steps_are_not_changed(self):
        before = self.made.graph
        response = self.client.post(self.url, {"action": "remove:twice"})
        self.assertIn("These steps cannot be changed here: the workflow is not a list.", _said(response))
        self.made.refresh_from_db()
        self.assertEqual(self.made.graph, before)
        add = reverse("products_steps_add", args=[self.made.pk])
        self.assertRedirects(self.client.get(add, {"lane": "", "at": "1"}), self.url)
        self.client.post(add, {"key": "filter_season", "lane": "", "at": "1"})
        self.made.refresh_from_db()
        self.assertEqual(self.made.graph, before)


class PermissionTests(AdminTestCase):
    def setUp(self):
        super().setUp()
        self.made = self.product()
        self.url = reverse("products_settings_step", args=[self.made.pk, "steps"])

    def test_the_json_is_shown_to_who_may_see_it_only(self):
        self.member("view_derivedproduct", "change_derivedproduct")
        self.assertIsNone(self.soup(self.url).select_one(".gr-product-json"))
        self.assertIsNone(self.soup(reverse("products_workflow", args=[self.made.pk])).select_one(".gr-product-json"))
        self.member("view_derivedproduct", "change_derivedproduct", "view_json_derivedproduct")
        self.assertIn('"process_graph"', self.text(self.soup(self.url), ".gr-product-json pre"))
        workflow_tab = self.soup(reverse("products_workflow", args=[self.made.pk]))
        self.assertIsNotNone(workflow_tab.select_one(".gr-product-json"))

    def test_a_viewer_reads_the_steps_and_changes_none(self):
        self.member("view_derivedproduct")
        soup = self.soup(self.url)
        self.assertIsNone(soup.select_one('button[value^="remove:"]'))
        self.assertTrue(all(f.has_attr("disabled") for f in soup.select(".gr-product-step__fields select")))
        self.assertRefused(self.client.post(self.url, {"action": "remove:season"}))
        self.assertRefused(self.client.get(reverse("products_steps_add", args=[self.made.pk])))
        self.made.refresh_from_db()
        self.assertIn("season", workflow.nodes(self.made.graph))


class AddressTests(AdminTestCase):
    def test_the_steps_form_posts_to_its_page_without_an_anchor(self):
        # Its action carries no "#step-…": Next would keep it on the step after.
        self.walk_to_publish()
        form = self.soup(STEPS).select_one("form.gr-product-builder")
        self.assertEqual(form["action"], STEPS)


class WordsTests(AdminTestCase):
    def test_a_yes_or_no_is_said_in_words_on_a_card(self):
        from georiva.processing.views.steps import text

        self.assertEqual((text(True, {}), text(False, {}), text([False, True], {})), ("yes", "no", "no, yes"))
