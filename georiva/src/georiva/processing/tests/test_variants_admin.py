"""Variants set in the admin (ADR 0066 §10, §24): a step's value made a variant — an Item for each calendar
slot, or a collection for each value — changed or taken away on the Steps page of Settings and of the
wizard. Publishing then runs the units added and retracts those removed, and rebuilds no other."""

import json

from bs4 import BeautifulSoup
from django.urls import reverse

from georiva.geoprocessing import slots
from georiva.processing import products
from georiva.processing.models import DerivedProduct
from georiva.processing.workflows import run as workflow

from .test_products_admin import AdminTestCase
from .workflow_data import BASELINE_RANGE, DEKAD_16, DEKAD_17, PublishedDekadalRainfall, slot_normal_graph

STEPS = reverse("products_wizard", args=["steps"])
ADD = reverse("products_wizard_steps_add")


def _hand_made_normal_graph():
    """A Calendar normal as the step list adds it: its slot the step's own value, one slot."""
    graph = slot_normal_graph()
    arguments = graph["process_graph"]["normal"]["arguments"]
    arguments["slot"] = DEKAD_16
    arguments["min_count"] = 1
    return graph


class VariantTestCase(AdminTestCase, PublishedDekadalRainfall):
    def normal(self, graph=None, **kwargs):
        return products.new_product(
            organisation=self.organisation,
            name="Dekadal normal",
            slug="dekadal-normal",
            graph=graph or _hand_made_normal_graph(),
            arguments={"range": BASELINE_RANGE, **kwargs.pop("arguments", {})},
            output_variable="precip",
            **kwargs,
        )

    def url(self, product):
        return reverse("products_settings_step", args=[product.pk, "steps"])


class SettingsVariantTests(VariantTestCase):
    def test_a_hand_added_calendar_normal_gets_an_item_for_each_slot(self):
        product = self.normal()
        soup = self.soup(self.url(product))
        offered = [o["value"] for o in soup.select('select[name="normal__slot__variant"] option')]
        self.assertEqual(offered, ["", "items", "collections"])

        self.client.post(
            self.url(product),
            {
                "normal__slot__variant": "items",
                "normal__slot__values": ["dekad:16", "dekad:17"],
                "normal__min_count": 1,
            },
        )

        product.refresh_from_db()
        self.assertEqual(product.variants, {"slot": "items"})
        self.assertEqual(product.arguments["slot"], [DEKAD_16, DEKAD_17])
        self.assertEqual(workflow.nodes(product.graph)["normal"]["arguments"]["slot"], {"from_parameter": "slot"})
        products.validate(product)
        self.assertEqual(len(products.units(product)), 2)

    def test_the_slots_are_shown_many_at_once(self):
        product = self.normal()
        chooser = self.soup(self.url(product)).select_one('select[name="normal__slot__values"]')
        self.assertGreaterEqual(int(chooser["size"]), 12)

    def test_every_slot_of_a_resolution_is_one_choice(self):
        product = self.normal()
        self.client.post(self.url(product), {"normal__slot__variant": "items", "normal__slot__values": ["dekad:*"]})
        product.refresh_from_db()
        self.assertEqual(len(product.arguments["slot"]), 36)

    def test_a_variant_is_shown_with_its_values_and_taken_away(self):
        product = self.normal(
            graph=slot_normal_graph(),
            arguments={"slot": [DEKAD_16, DEKAD_17], "min_count": 1},
            variants={"slot": products.VARIANT_ITEMS},
        )
        soup = self.soup(self.url(product))
        self.assertEqual(soup.select_one('select[name="slot__variant"] option[selected]')["value"], "items")
        chosen = [o["value"] for o in soup.select('select[name="slot__values"] option[selected]')]
        self.assertEqual(chosen, ["dekad:16", "dekad:17"])
        summary = soup.select_one(".gr-product-step__variants summary").get_text(" ", strip=True)
        self.assertIn(slots.label(DEKAD_16), summary)

        self.client.post(self.url(product), {"slot__variant": "", "slot": "dekad:17", "min_count": 1})

        product.refresh_from_db()
        self.assertEqual(product.variants, {})
        self.assertEqual(product.arguments["slot"], DEKAD_17)

    def test_removing_the_step_a_variant_is_of_takes_the_variant_with_it(self):
        product = self.normal(
            graph=slot_normal_graph(),
            arguments={"slot": [DEKAD_16, DEKAD_17], "min_count": 1},
            variants={"slot": products.VARIANT_ITEMS},
        )
        self.client.post(self.url(product), {"action": "remove:normal"})
        add = reverse("products_steps_add", args=[product.pk])
        self.client.post(add, {"key": "reduce:mean", "lane": "", "at": "1"})

        product.refresh_from_db()
        self.assertEqual((product.variants, product.arguments), ({}, {"range": BASELINE_RANGE}))
        products.validate(product)
        self.assertEqual(products.units(product), [{"product": product.pk}])

    def test_saving_the_steps_takes_away_a_variant_none_of_them_reads(self):
        # As a product was left by a step removed before this was done (#1078).
        graph = _hand_made_normal_graph()
        product = self.normal(
            graph=graph,
            arguments={"slot": [DEKAD_16, DEKAD_17]},
            variants={"slot": products.VARIANT_ITEMS},
        )
        self.client.post(self.url(product), {"action": "save"})

        product.refresh_from_db()
        self.assertEqual((product.variants, product.arguments), ({}, {"range": BASELINE_RANGE}))

    def test_a_calendar_normal_offers_several_values_of_its_slot_only(self):
        product = self.normal()
        soup = self.soup(self.url(product))
        offered = [s["name"] for s in soup.select("#step-normal select[name$='__variant']")]
        self.assertEqual(offered, ["normal__slot__variant"])
        self.assertEqual(len(soup.select("#step-normal .gr-product-step__variants")), 1)

    def aggregating(self):
        product = self.product()
        add = reverse("products_steps_add", args=[product.pk])
        self.client.post(add, {"key": "aggregate_period", "lane": "", "at": "1"})
        return product

    def test_a_value_becomes_a_collection_for_each_of_several(self):
        product = self.aggregating()
        soup = self.soup(self.url(product))
        offered = [s["name"] for s in soup.select("#step-aggregate_period select[name$='__variant']")]
        self.assertEqual(offered, ["aggregate_period__period__variant"])
        self.client.post(
            self.url(product),
            {
                "aggregate_period__period__variant": "collections",
                "aggregate_period__period__values": "month, dekad",
                "aggregate_period__reducer": "sum",
            },
        )
        product.refresh_from_db()
        # Named after the argument, but not the period a product run per arrival is given.
        self.assertEqual(product.variants, {"aggregate_period_period": "collections"})
        self.assertEqual(product.arguments["aggregate_period_period"], ["month", "dekad"])

    def test_values_that_are_not_of_the_steps_kind_are_refused(self):
        product = self.aggregating()
        response = self.client.post(
            self.url(product),
            {"aggregate_period__period__variant": "collections", "aggregate_period__period__values": "month, often"},
        )
        self.assertEqual(response.status_code, 200)
        product.refresh_from_db()
        self.assertEqual(product.variants, {})
        # Unfolded, so that what is wrong is seen.
        soup = BeautifulSoup(response.content, "html.parser")
        variants = soup.select_one("#step-aggregate_period .gr-product-step__variants")
        self.assertTrue(variants.has_attr("open"))
        self.assertIn("is not one of the values this step takes", variants.get_text())

    def test_the_one_value_and_the_several_are_tied_for_the_page_to_show_one(self):
        product = self.normal()
        soup = self.soup(self.url(product))
        choice = soup.select_one('select[name="normal__slot__variant"]')
        self.assertIsNotNone(choice)
        for field, shown_for in (("normal__slot", [""]), ("normal__slot__values", ["items", "collections"])):
            wrapper = soup.select_one(f'select[name="{field}"]').find_parent(class_="w-field__wrapper")
            self.assertEqual(json.loads(wrapper["data-w-rules"]), {"normal__slot__variant": shown_for})
        self.assertIn("Make several values", soup.select_one("#step-normal .gr-product-step__variants summary").text)

    def test_a_variants_values_are_said_in_words(self):
        product = self.aggregating()
        product.refresh_from_db()
        node = workflow.nodes(product.graph)["aggregate_period"]
        node["arguments"]["reducer"] = {"from_parameter": "reducer"}
        product.arguments = {**product.arguments, "reducer": ["sum", "mean"]}
        product.variants = {"reducer": "collections"}
        product.save()
        soup = self.soup(self.url(product))
        summary = soup.select_one("#step-aggregate_period .gr-product-step__variants summary").get_text(" ", strip=True)
        self.assertIn("sum, mean", summary)


class PublishedVariantTests(VariantTestCase):
    def test_a_slot_added_to_a_live_product_runs_that_unit_only(self):
        product = self.normal(
            graph=slot_normal_graph(),
            arguments={"slot": [DEKAD_16], "min_count": 1},
            variants={"slot": products.VARIANT_ITEMS},
        )
        products.publish(product)
        products.run_units(product, dispatch=False)

        self.client.post(self.url(product), {"slot__variant": "items", "slot__values": ["dekad:16", "dekad:17"]})

        product.refresh_from_db()
        self.assertEqual(product.variants, {"slot": "items"})
        self.assertEqual(product.arguments["slot"], [DEKAD_16], "the live version runs as published")
        self.assertEqual(products.edited(product).arguments["slot"], [DEKAD_16, DEKAD_17])
        planned = products.plan(product)
        self.assertEqual((planned.rebuild, [u["slot"] for u in planned.run]), (False, [DEKAD_17]))

    def test_a_variant_taken_away_is_a_draft_too(self):
        product = self.normal(
            graph=slot_normal_graph(),
            arguments={"slot": [DEKAD_16, DEKAD_17], "min_count": 1},
            variants={"slot": products.VARIANT_ITEMS},
        )
        products.publish(product)

        self.client.post(self.url(product), {"slot__variant": "", "slot": "dekad:16", "min_count": 1})

        product.refresh_from_db()
        self.assertEqual(product.variants, {"slot": "items"})
        self.assertEqual(products.edited(product).variants, {})
        products.publish(product)
        product.refresh_from_db()
        self.assertEqual((product.variants, product.arguments["slot"]), ({}, DEKAD_16))


class WizardVariantTests(VariantTestCase):
    def test_a_variant_set_in_the_wizard_is_the_products(self):
        self.client.post(reverse("products_new"), {"blank": DerivedProduct.RunMode.FIXED})
        self.client.post(ADD, {"key": "load_collection", "lane": "", "at": "0"})
        self.client.post(STEPS, {"action": "save", "load__id": self.precip.pk, "load__temporal_extent": "given"})
        self.client.post(ADD, {"key": "slot_normal", "lane": "", "at": "1"})
        self.client.post(
            STEPS,
            {
                "action": "save",
                "slot_normal__slot__variant": "items",
                "slot_normal__slot__values": ["dekad:16", "dekad:17"],
                "slot_normal__min_count": 1,
            },
        )
        self.client.post(STEPS, {"action": "next"})
        self.client.post(reverse("products_wizard", args=["schedule"]), {"start": "1991-01-01", "end": "2021-01-01"})
        self.client.post(
            reverse("products_wizard", args=["outputs"]),
            {"name": "Dekadal normal", "slug": "dekadal-normal", "catalog": self.chirps.pk},
        )
        self.client.post(reverse("products_wizard", args=["publish"]), {"action": "draft"})

        made = DerivedProduct.objects.get(slug="dekadal-normal")
        self.assertEqual(made.variants, {"slot": "items"})
        self.assertEqual(made.arguments["slot"], [DEKAD_16, DEKAD_17])
        products.validate(made)
