"""Products that run but could not be published, and one that cannot run but was not said so (#1078, bugs 17 to 19)."""

from datetime import timedelta

import numpy as np
from django.core.exceptions import ValidationError
from django.urls import reverse

from georiva.core import values
from georiva.core.models import Asset, Item, Variable
from georiva.processing import products
from georiva.processing.models import DerivedProduct
from georiva.processing.workflows.templates import template_catalogue

from .test_products_admin import AdminTestCase
from .workflow_data import MEAN_DEGC, RANGE, reduce_over_t


class RunsWithoutAForecastTests(AdminTestCase):
    """A reanalysis or hindcast: its Items are of runs, and it is not marked a forecast."""

    def setUp(self):
        super().setUp()
        for item in Item.objects.filter(collection=self.collection):
            Item.objects.filter(pk=item.pk).update(reference_time=item.time - timedelta(hours=6))

    def make(self, run_mode, span, **arguments):
        return products.new_product(
            organisation=self.organisation,
            name="Reader",
            slug="reader",
            graph=reduce_over_t("mean", temporal_extent={"from_parameter": span}, units="degC"),
            arguments=arguments,
            run_mode=run_mode,
            output_variable="t2m",
        )

    def test_the_publish_page_of_a_product_per_arrival_says_why_it_cannot_be(self):
        product = self.make(DerivedProduct.RunMode.PER_ARRIVAL, "period")

        page = self.soup(reverse("products_publish", args=[product.pk]))

        self.assertIn("Daily holds model runs", page.get_text(" ", strip=True))

    def test_so_does_its_preview_page(self):
        product = self.make(DerivedProduct.RunMode.PER_ARRIVAL, "period")

        page = self.soup(reverse("products_preview", args=[product.pk]))

        self.assertIn("Daily holds model runs", page.get_text(" ", strip=True))

    def test_a_product_over_a_range_is_refused_too(self):
        product = self.make(DerivedProduct.RunMode.FIXED, "range", range=RANGE)

        with self.assertRaises(ValidationError) as refused:
            products.validate(product)

        self.assertIn("Daily holds model runs", " ".join(refused.exception.messages))


class NumberTests(AdminTestCase):
    """``subtract`` and ``divide`` by a number."""

    def make(self, process, slug="arithmetic", **given):
        graph = reduce_over_t("mean", units="degC")
        nodes = graph["process_graph"]
        nodes["reduce"].pop("result")
        sides = {side: {"from_node": "reduce"} if value == "field" else value for side, value in given.items()}
        nodes["number"] = {"process_id": process, "arguments": sides, "result": True}
        return products.new_product(
            organisation=self.organisation,
            name=slug.title(),
            slug=slug,
            graph=graph,
            arguments={"range": RANGE},
            output_variable="t2m",
        )

    def assertMakes(self, product, expected, units):
        said = products.output_units(product)
        products.publish(product)
        products.run_units(product, dispatch=False)
        item = Item.objects.get(collection__derived_by=product.engine_type)
        made = Variable.objects.get(collection=item.collection)
        self.assertEqual((said, made.unit.symbol), (units, units))
        np.testing.assert_allclose(values.field(Asset.objects.get(item=item)).data, expected, rtol=1e-4)

    def test_a_number_subtracted(self):
        self.assertMakes(self.make("subtract", x="field", y=10), MEAN_DEGC - 10, "degC")

    def test_a_field_subtracted_from_a_number(self):
        self.assertMakes(self.make("subtract", x=100, y="field"), 100 - MEAN_DEGC, "degC")

    def test_a_field_divided_by_a_number(self):
        self.assertMakes(self.make("divide", x="field", y=10), MEAN_DEGC / 10, "degC")

    def test_a_number_divided_by_a_field_is_read_in_its_own_unit(self):
        self.assertEqual(products.output_units(self.make("divide", x=10, y="field")), "1/degC")

    def test_its_card_shows_the_number_and_asks_for_no_dataset(self):
        product = self.make("subtract", x="field", y=273.15)

        page = self.soup(reverse("products_settings_step", args=[product.pk, "steps"]))

        text = page.get_text(" ", strip=True)
        self.assertIn("273.15", text)
        self.assertNotIn("Combined with", text)


class ReadingAnAnomalyNotRunYetTests(AdminTestCase):
    """The unit of what a product will make is followed from its workflow, whichever side its data is on."""

    def test_a_product_reads_an_anomaly_that_has_made_nothing_yet(self):
        anomaly = products.from_template(
            template_catalogue.get("core:anomaly"),
            organisation=self.organisation,
            name="Anomaly",
            slug="anomaly",
            inputs={"load": self.variable},
            arguments={"range": RANGE, "baseline": RANGE},
            output_catalog=self.catalog,
        )
        self.assertEqual(products.output_units(anomaly), "delta_degC")

        reader = products.from_template(
            template_catalogue.get("core:mean-over-range"),
            organisation=self.organisation,
            name="Reader",
            slug="reader",
            inputs={"load": anomaly},
            arguments={"range": RANGE},
            output_catalog=self.catalog,
        )

        products.validate(reader)
        self.assertEqual(reader.graph["process_graph"]["load"]["arguments"]["units"], "delta_degC")
