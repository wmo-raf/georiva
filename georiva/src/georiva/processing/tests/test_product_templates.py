"""Product templates (ADR 0066 §1, §5): ready-made products core and plugins offer, copied into a product a
user owns when accepted."""

from django.test import override_settings

from georiva.processing import products
from georiva.processing.models import DerivedProduct
from georiva.processing.workflows import run
from georiva.processing.workflows.templates import TemplateCatalogue, template_catalogue

from .workflow_data import RANGE, PublishedDailyTemperature

PLUGIN = "georiva.processing.tests.plugin_with_templates"


class CatalogueTests(PublishedDailyTemperature):
    def test_core_offers_mean_over_a_range(self):
        template = template_catalogue.get("core:mean-over-range")
        self.assertEqual(template.name, "Mean over a range")
        self.assertEqual([i.node for i in template.inputs], ["load"])

    def test_a_plugins_product_templates_module_is_discovered(self):
        with override_settings(GEORIVA_PLUGIN_NAMES=[PLUGIN]):
            catalogue = TemplateCatalogue()
            ids = [t.id for t in catalogue.all()]
        self.assertIn("test-plugin:maximum", ids)
        # The plugin may not take core's id: core's template stays core's.
        self.assertEqual(catalogue.get("core:mean-over-range").name, "Mean over a range")

    def test_a_plugin_without_one_contributes_nothing(self):
        with override_settings(GEORIVA_PLUGIN_NAMES=["georiva.processing.tests"]):
            ids = [t.id for t in TemplateCatalogue().all()]
        self.assertEqual(
            ids,
            [
                "core:anomaly",
                "core:areas-above-or-below-thresholds",
                "core:areas-above-or-below-thresholds-per-period",
                "core:mean-over-range",
                "core:relative-anomaly",
                "core:linear-trend",
            ],
        )


class AcceptTests(PublishedDailyTemperature):
    def accept(self, **kwargs):
        return products.from_template(
            template_catalogue.get("core:mean-over-range"),
            organisation=self.organisation,
            name="Mean temperature",
            slug="t2m-mean",
            inputs={"load": self.variable},
            arguments={"range": RANGE},
            **kwargs,
        )

    def test_accepting_a_template_makes_a_draft_the_organisation_owns(self):
        product = self.accept()
        self.assertEqual(
            (product.organisation, product.state, product.template, product.output_variable),
            (self.organisation, DerivedProduct.State.DRAFT, "core:mean-over-range", "t2m"),
        )

    def test_its_input_reads_the_chosen_variable_in_its_served_unit(self):
        product = self.accept()
        load = run.load_nodes(product.graph, product.arguments)["load"]
        self.assertEqual((load["id"], load["bands"], load["units"]), ("models/daily", ["t2m"], "degC"))

    def test_the_product_is_a_copy_a_later_template_cannot_change(self):
        template = template_catalogue.get("core:mean-over-range")
        product = self.accept()
        template.workflow["process_graph"]["reduce"]["arguments"]["dimension"] = "x"
        try:
            product.refresh_from_db()
            self.assertEqual(product.graph["process_graph"]["reduce"]["arguments"]["dimension"], "t")
        finally:
            template.workflow["process_graph"]["reduce"]["arguments"]["dimension"] = "t"

    def test_an_accepted_template_publishes_and_runs(self):
        product = self.accept(output_catalog=self.catalog)
        products.publish(product)
        results = products.run_units(product, dispatch=False)
        self.assertEqual([r.status for r in results], ["completed"])
