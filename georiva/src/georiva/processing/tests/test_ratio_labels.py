"""A product dividing by a unit of several terms, published before such a divisor was put in brackets (#1079).

Its output Variable was made in "K/kg m-2", which reads as K per kg, per m2: the values were right and the label was
not. The label can be corrected on no page (the two units measure different things), so the product keeps running
under it and says so, rather than stop.
"""

from georiva.core.models import Variable
from georiva.core.unit_utils import Conversion, ConversionRefused
from georiva.processing import products
from georiva.processing.testing import unit

from .workflow_data import RANGE, PublishedDailyTemperature, publish_daily, reduce_over_t


class RatioLabelTests(PublishedDailyTemperature):
    def setUp(self):
        super().setUp()
        # The same three days' numbers, held in kg m-2: a column mass, to divide by.
        _, column, _ = publish_daily(self.materializer, self.catalog, "column")
        mass = unit("kg m-2")
        Variable.objects.filter(pk=column.pk).update(source_unit=mass, unit=mass, scale=1, offset=0)

        graph = reduce_over_t("mean", units="K")
        nodes = graph["process_graph"]
        divisor = reduce_over_t("mean", collection_id="models/column", units="kg m-2")["process_graph"]
        nodes["column"], nodes["column_mean"] = divisor["load"], divisor["reduce"]
        nodes["column_mean"]["arguments"]["data"] = {"from_node": "column"}
        del nodes["reduce"]["result"], nodes["column_mean"]["result"]
        nodes["ratio"] = {
            "process_id": "divide",
            "arguments": {"x": {"from_node": "reduce"}, "y": {"from_node": "column_mean"}},
            "result": True,
        }
        self.product = products.new_product(
            organisation=self.organisation,
            name="Ratio",
            slug="ratio",
            graph=graph,
            arguments={"range": RANGE},
            output_variable="ratio",
        )
        products.publish(self.product)

    def run_product(self):
        result = products.run_units(self.product, dispatch=False, rebuild=True)[0]
        self.product.refresh_from_db()
        return result

    def output(self):
        return Variable.objects.get(collection=self.product.output_collection)

    def label(self, symbol):
        Variable.objects.filter(pk=self.output().pk).update(source_unit=unit(symbol), unit=unit(symbol))

    def test_a_new_output_is_in_the_unit_its_values_are_in(self):
        self.assertEqual(self.run_product().status, "completed")
        self.assertEqual(self.output().source_unit.symbol, "K/(kg m-2)")

    def test_an_output_labelled_before_keeps_running_and_says_its_label_is_wrong(self):
        self.run_product()
        self.label("K/kg m-2")
        with self.assertRaises(ConversionRefused):  # why no page can correct it
            Conversion.between("K/(kg m-2)", "K/kg m-2")

        with self.assertLogs("georiva.processing.products.engine_adapter", "WARNING") as logs:
            self.assertEqual(self.run_product().status, "completed")

        self.assertIn("K/(kg m-2)", logs.output[0])
        self.assertEqual(self.output().source_unit.symbol, "K/kg m-2")

    def test_an_output_in_another_unit_is_still_refused(self):
        self.run_product()
        self.label("K/kg")

        with self.assertRaisesRegex(ValueError, r"holds K/kg; the workflow gives K/\(kg m-2\)"):
            self.run_product()
