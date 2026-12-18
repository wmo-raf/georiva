"""How products feed each other, both ways (ADR 0066 §23; #1026).

``kenya`` publishes ``models/daily``. "Mean temperature" reads it; "Maximum of the mean"
reads what the mean makes; "Range of the maximum" reads what the maximum makes. A product
whose input is another product's output is an edge of the chain, whether that output was
made yet or not, and a publish that would close a cycle is refused.
"""

from django.core.exceptions import ValidationError

from georiva.processing import lineage, products

from .workflow_data import RANGE, PublishedDailyTemperature, reduce_over_t


class ChainTestCase(PublishedDailyTemperature):
    def setUp(self):
        super().setUp()
        self.mean = self.product("Mean temperature", "t2m-mean", "models/daily")
        self.maximum = self.product("Maximum of the mean", "max-of-mean", "models/t2m-mean")
        self.spread = self.product("Range of the maximum", "range-of-max", "models/max-of-mean")

    def product(self, name, slug, reads, reducer="mean"):
        return products.new_product(
            organisation=self.organisation,
            name=name,
            slug=slug,
            graph=reduce_over_t(reducer, collection_id=reads, units="degC"),
            arguments={"range": RANGE},
            output_catalog=self.catalog,
            output_variable="t2m",
        )

    def made(self, product):
        """``product`` published and run, its output there."""
        products.publish(product)
        products.run_units(product, dispatch=False)
        product.refresh_from_db()
        return product


class NeighbourTests(ChainTestCase):
    def test_a_product_reading_an_output_not_made_yet_is_derived_from_its_maker(self):
        self.assertEqual(lineage.upstream(self.maximum), [self.mean])
        self.assertEqual(lineage.downstream(self.mean), [self.maximum])

    def test_once_the_output_is_made_the_neighbours_are_the_same(self):
        self.made(self.mean)
        self.assertEqual(lineage.upstream(self.maximum), [self.mean])
        self.assertEqual(lineage.downstream(self.mean), [self.maximum])

    def test_a_product_reading_only_published_data_is_derived_from_no_product(self):
        self.assertEqual(lineage.upstream(self.mean), [])
        self.assertEqual(lineage.downstream(self.spread), [])


class WholeChainTests(ChainTestCase):
    def names(self, stage):
        return [node.name for node in stage]

    def test_the_chain_runs_from_the_data_to_the_last_product_whichever_product_it_is_built_from(self):
        for product in (self.mean, self.maximum, self.spread):
            with self.subTest(product=product.name):
                chain = lineage.chain(product)
                self.assertEqual(
                    [self.names(stage) for stage in chain.stages],
                    [["Daily"], ["Mean temperature"], ["Maximum of the mean"], ["Range of the maximum"]],
                )

    def test_the_product_it_is_built_from_is_marked(self):
        chain = lineage.chain(self.maximum)
        current = [node.name for stage in chain.stages for node in stage if node.current]
        self.assertEqual(current, ["Maximum of the mean"])

    def test_each_product_names_what_it_reads(self):
        chain = lineage.chain(self.maximum)
        reads = {node.name: node.reads for stage in chain.stages for node in stage if node.product}
        self.assertEqual(reads["Mean temperature"], ["Daily"])
        self.assertEqual(reads["Maximum of the mean"], ["Mean temperature"])

    def test_two_products_reading_one_output_are_side_by_side(self):
        other = self.product("Mean of the maximum", "mean-of-max", "models/max-of-mean")
        chain = lineage.chain(self.maximum)
        self.assertEqual(
            [self.names(stage) for stage in chain.stages],
            [["Daily"], ["Mean temperature"], ["Maximum of the mean"], ["Mean of the maximum", "Range of the maximum"]],
        )
        self.assertNotIn(other.name, [node.name for stage in lineage.chain(self.spread).stages for node in stage])

    def test_the_chain_is_what_a_product_is_built_on_and_what_is_built_on_it(self):
        lonely = self.product("Maximum temperature", "t2m-max", "models/daily", reducer="max")
        chain = lineage.chain(lonely)
        self.assertEqual([self.names(stage) for stage in chain.stages], [["Daily"], ["Maximum temperature"]])

    def test_a_product_reading_two_datasets_starts_from_both(self):
        both = products.new_product(
            organisation=self.organisation,
            name="Mean minus its maximum",
            slug="mean-minus-max",
            graph=_difference("models/t2m-mean", "models/daily"),
            arguments={"range": RANGE},
            output_catalog=self.catalog,
            output_variable="t2m",
        )
        chain = lineage.chain(both)
        self.assertEqual(
            [self.names(stage) for stage in chain.stages],
            [["Daily"], ["Mean temperature"], ["Mean minus its maximum"]],
        )
        node = chain.stages[-1][0]
        self.assertEqual(node.reads, ["Mean temperature", "Daily"])


def _difference(first, second):
    """A graph subtracting what ``second`` holds from what ``first`` does."""

    def load(collection_id):
        arguments = {"id": collection_id, "temporal_extent": {"from_parameter": "range"}, "bands": ["t2m"]}
        return {"process_id": "load_collection", "arguments": {**arguments, "units": "degC"}}

    return {
        "process_graph": {
            "a": load(first),
            "b": load(second),
            "minus": {
                "process_id": "subtract",
                "arguments": {"x": {"from_node": "a"}, "y": {"from_node": "b"}},
                "result": True,
            },
        }
    }


class CycleTests(ChainTestCase):
    def test_publishing_a_product_that_would_read_what_it_feeds_is_refused_saying_why(self):
        products.edit(self.mean, graph=reduce_over_t("mean", collection_id="models/range-of-max", units="degC"))
        with self.assertRaises(ValidationError) as refused:
            products.publish(self.mean)
        message = " ".join(refused.exception.messages)
        self.assertIn("cycle", message)
        self.assertIn("Mean temperature reads Range of the maximum", message)
        self.assertIn("Range of the maximum reads Maximum of the mean", message)
        self.assertIn("Maximum of the mean reads Mean temperature", message)

    def test_a_product_reading_its_own_output_is_refused(self):
        self.made(self.mean)
        products.edit(self.mean, graph=reduce_over_t("mean", collection_id="models/t2m-mean", units="degC"))
        with self.assertRaises(ValidationError) as refused:
            products.publish(self.mean)
        self.assertIn("Mean temperature reads what it makes", " ".join(refused.exception.messages))

    def test_a_chain_with_no_cycle_publishes(self):
        products.publish(self.mean)
        products.publish(self.maximum)
        self.maximum.refresh_from_db()
        self.assertEqual(self.maximum.state, self.maximum.State.LIVE)
        self.assertEqual(lineage.cycle(self.maximum), [])


class ItemLineageTests(ChainTestCase):
    def test_an_output_item_was_made_from_the_items_it_read(self):
        self.made(self.mean)
        output = self.mean.output_collection.items.get()
        self.assertEqual(
            sorted(item.time for item in lineage.made_from(output)),
            sorted(item.time for item in self.items[:3]),
        )

    def test_an_input_item_names_the_items_made_from_it(self):
        self.made(self.mean)
        output = self.mean.output_collection.items.get()
        self.assertEqual(list(lineage.used_to_make(self.items[0])), [output])
        self.assertEqual(list(lineage.used_to_make(output)), [])
