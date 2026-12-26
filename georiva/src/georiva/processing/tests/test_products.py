"""A derived product, end to end from the command line (ADR 0066; #1019).

A 'mean over a range' product of ``kenya``'s published daily temperature is
created, published and run with ``run_product``, through the Derivation Engine
on small real rasters.
"""

from datetime import UTC, datetime
from io import StringIO
from unittest import mock

import numpy as np
from django.core.exceptions import ValidationError
from django.core.management import CommandError, call_command

from georiva.core import values
from georiva.core.models import Asset, Catalog, Collection, Item, Unit
from georiva.events.models import EventIndex
from georiva.organisations.testing import make_organisation
from georiva.processing import products
from georiva.processing.models import (
    DerivationAttemptFinished,
    DerivationLink,
    DerivationRun,
    DerivedProduct,
    ProductOutputPublished,
    ProductOutputRetracted,
)
from georiva.processing.workflows import run

from .workflow_data import (
    MAX_DEGC,
    MEAN_DEGC,
    RANGE,
    PublishedDailyTemperature,
    publish_daily,
    reduce_over_t,
)


class ProductTestCase(PublishedDailyTemperature):
    def setUp(self):
        super().setUp()
        self.product = products.new_product(
            organisation=self.organisation,
            name="Mean temperature",
            slug="t2m-mean",
            graph=reduce_over_t("mean"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )

    def run_product(self, *args, product=None):
        out = StringIO()
        call_command("run_product", f"kenya/{(product or self.product).slug}", "--sync", *args, stdout=out)
        return out.getvalue()

    def output_item(self):
        self.product.refresh_from_db()
        return Item.objects.get(collection=self.product.output_collection)


class NewProductTests(ProductTestCase):
    def test_a_new_product_is_a_draft_of_its_organisation(self):
        self.assertEqual(
            (self.product.organisation, self.product.state, self.product.run_mode),
            (self.organisation, DerivedProduct.State.DRAFT, DerivedProduct.RunMode.FIXED),
        )

    def test_each_load_is_given_the_unit_its_variable_is_served_in_when_it_is_created(self):
        self.assertEqual(run.load_nodes(self.product.graph, {"range": RANGE})["load"]["units"], "degC")

    def test_a_later_served_unit_change_leaves_the_product_as_it_was(self):
        self.variable.unit = Unit.objects.get(symbol="K")
        self.variable.save()
        self.product.refresh_from_db()

        self.assertEqual(run.load_nodes(self.product.graph, {"range": RANGE})["load"]["units"], "degC")

    def test_its_digest_covers_its_graph_and_arguments(self):
        self.assertEqual(self.product.digest(), run.digest(self.product.graph, {"range": RANGE}))


class PublishTests(ProductTestCase):
    def test_publishing_makes_it_live_and_records_its_digest(self):
        products.publish(self.product)

        self.product.refresh_from_db()
        self.assertEqual(self.product.state, DerivedProduct.State.LIVE)
        self.assertEqual(self.product.published_digest, self.product.digest())

    def test_a_product_calling_an_unknown_process_is_not_published(self):
        self.product.graph = reduce_over_t("median", units="degC")
        self.product.save()
        with self.assertRaisesMessage(ValidationError, "median"):
            products.publish(self.product)

    def test_a_product_reading_a_collection_its_organisation_cannot_see_is_not_published(self):
        uganda = make_organisation("uganda")
        catalog = Catalog.objects.create(organisation=uganda, name="Models", slug="models", file_format="geotiff")
        publish_daily(self.materializer, catalog, "closed", visibility=Collection.Visibility.PRIVATE)
        self.product.graph = reduce_over_t(collection_id="uganda/models/closed", units="degC")
        self.product.save()

        with self.assertRaisesMessage(ValidationError, "uganda/models/closed"):
            products.publish(self.product)

    def test_outputs_of_another_organisations_data_need_a_catalog_of_its_own(self):
        uganda = make_organisation("uganda")
        catalog = Catalog.objects.create(organisation=uganda, name="Models", slug="models", file_format="geotiff")
        publish_daily(self.materializer, catalog, "open", visibility=Collection.Visibility.PUBLIC)
        self.product.graph = reduce_over_t(collection_id="uganda/models/open", units="degC")
        self.product.save()

        with self.assertRaisesMessage(ValidationError, "catalog"):
            products.publish(self.product)

    def test_a_load_naming_no_unit_is_not_published(self):
        self.product.graph = reduce_over_t()
        self.product.save()
        with self.assertRaisesMessage(ValidationError, "unit"):
            products.publish(self.product)

    def test_a_fixed_product_names_its_range(self):
        self.product.arguments = {}
        self.product.save()
        with self.assertRaisesMessage(ValidationError, "range"):
            products.publish(self.product)


class RunProductTests(ProductTestCase):
    def test_a_draft_is_not_run(self):
        with self.assertRaisesMessage(CommandError, "publish"):
            self.run_product()

    def test_a_run_writes_one_item_in_a_provisioned_private_collection(self):
        self.run_product("--publish")

        self.product.refresh_from_db()
        output = self.product.output_collection
        self.assertEqual(
            (output.catalog, output.slug, output.visibility),
            (self.catalog, "t2m-mean", Collection.Visibility.PRIVATE),
        )
        item = self.output_item()
        self.assertEqual(item.time, datetime(2026, 1, 1, tzinfo=UTC))
        asset = Asset.objects.get(item=item)
        self.assertEqual(asset.format, Asset.Format.COG)
        self.assertEqual((asset.variable.slug, asset.variable.unit.symbol), ("t2m", "degC"))
        np.testing.assert_allclose(values.field(asset).data, MEAN_DEGC, atol=1e-4)

    def test_its_output_collection_says_which_product_writes_it_so_its_variables_need_no_files(self):
        self.run_product("--publish")

        self.product.refresh_from_db()
        output = self.product.output_collection
        self.assertEqual(output.derived_by, self.product.engine_type)
        self.assertFalse(output.reads_variables_from_files)
        self.assertEqual(products.producer_of(output), self.product)

    def test_the_item_is_linked_to_the_items_it_was_read_from(self):
        self.run_product("--publish")

        links = DerivationLink.objects.filter(derived_item=self.output_item())
        sources = set(links.values_list("source_item", flat=True))
        self.assertEqual(sources, {item.pk for item in self.items})

    def test_publishing_the_output_is_an_event_with_a_summary(self):
        self.run_product("--publish")

        event = ProductOutputPublished.objects.get()
        item = self.output_item()
        self.assertEqual(
            (event.product, event.product_slug, event.produced_item_id, event.organisation),
            (self.product, "t2m-mean", item.pk, self.organisation),
        )
        run_row = DerivationRun.objects.get()
        self.assertEqual((event.unit_hash, event.unit_key), (run_row.unit_hash, run_row.unit_key))
        expected = float(MEAN_DEGC[0, 0])
        self.assertAlmostEqual(event.output_summary["min"], expected, places=4)
        self.assertAlmostEqual(event.output_summary["max"], expected, places=4)
        self.assertAlmostEqual(event.output_summary["mean"], expected, places=4)
        self.assertEqual(event.output_summary["valid_cells"], MEAN_DEGC.size)
        self.assertTrue(EventIndex.objects.filter(event_id=event.pk).exists())

    def test_an_unchanged_unit_is_not_computed_again(self):
        self.run_product("--publish")

        with mock.patch.object(run, "run_graph", side_effect=AssertionError("computed again")):
            self.run_product()

        self.assertEqual(
            list(DerivationAttemptFinished.objects.order_by("occurred_at").values_list("outcome", flat=True)),
            ["completed", "skipped"],
        )
        self.assertEqual(ProductOutputPublished.objects.count(), 1)

    def test_rebuild_computes_an_unchanged_unit_again(self):
        self.run_product("--publish")

        self.run_product("--rebuild")

        self.assertEqual(
            list(DerivationAttemptFinished.objects.order_by("occurred_at").values_list("outcome", flat=True)),
            ["completed", "completed"],
        )
        self.assertEqual(ProductOutputPublished.objects.count(), 2)
        self.output_item()  # still the one

    def test_a_changed_digest_rebuilds_the_output(self):
        self.run_product("--publish")
        self.product.graph = reduce_over_t("max", units="degC")
        self.product.save()

        self.run_product("--publish")

        np.testing.assert_allclose(values.field(Asset.objects.get(item=self.output_item())).data, MAX_DEGC, atol=1e-4)

    def test_a_product_changed_since_it_was_published_is_not_run(self):
        self.run_product("--publish")
        self.product.graph = reduce_over_t("max", units="degC")
        self.product.save()

        with self.assertRaisesMessage(CommandError, "publish"):
            self.run_product()

    def test_a_paused_product_is_not_run(self):
        products.publish(self.product)
        DerivedProduct.objects.filter(pk=self.product.pk).update(state=DerivedProduct.State.PAUSED)

        with self.assertRaisesMessage(CommandError, "paused"):
            self.run_product()

    def test_units_are_chosen_by_their_hash(self):
        products.publish(self.product)
        (unit,) = products.units(self.product)

        self.run_product("--units", products.unit_label(unit))

        chosen = DerivationRun.objects.filter(status=DerivationRun.Status.COMPLETED)
        self.assertEqual(chosen.count(), 1)
        with self.assertRaisesMessage(CommandError, "no unit"):
            self.run_product("--units", "ffffffff")

    def test_an_output_whose_inputs_are_gone_is_retracted_with_an_event(self):
        self.run_product("--publish")
        item_id = self.output_item().pk
        for item in self.items:
            item.delete()

        self.run_product()

        self.assertFalse(Item.objects.filter(pk=item_id).exists())
        event = ProductOutputRetracted.objects.get()
        self.assertEqual((event.product, event.produced_item_id), (self.product, item_id))
        self.assertAlmostEqual(event.output_summary["mean"], float(MEAN_DEGC[0, 0]), places=4)

    def test_without_sync_each_unit_is_sent_to_the_processing_queue(self):
        products.publish(self.product)
        with mock.patch("georiva.processing.tasks.run_unit_task.delay") as delay:
            call_command("run_product", "kenya/t2m-mean", stdout=StringIO())

        (call,) = delay.call_args_list
        self.assertEqual(call.kwargs["engine_type"], products.engine_type(self.product))

    def test_all_rebuilds_every_live_product_and_no_other(self):
        self.run_product("--publish")
        other = products.new_product(
            organisation=self.organisation,
            name="Max temperature",
            slug="t2m-max",
            graph=reduce_over_t("max", units="degC"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )
        self.run_product("--publish", product=other)
        draft = products.new_product(
            organisation=self.organisation,
            name="Min temperature",
            slug="t2m-min",
            graph=reduce_over_t("min", units="degC"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )

        out = StringIO()
        call_command("run_product", "--all", "--rebuild", "--sync", stdout=out)

        completed = DerivationAttemptFinished.objects.filter(outcome="completed")
        self.assertEqual(completed.filter(engine_type=self.product.engine_type).count(), 2)
        self.assertEqual(completed.filter(engine_type=other.engine_type).count(), 2)
        self.assertFalse(DerivationRun.objects.filter(engine_type=draft.engine_type).exists())

    def test_a_product_or_all_is_named(self):
        with self.assertRaisesMessage(CommandError, "--all"):
            call_command("run_product", stdout=StringIO())
        with self.assertRaisesMessage(CommandError, "--all"):
            call_command("run_product", "kenya/t2m-mean", "--all", stdout=StringIO())

    def test_the_engine_finds_a_live_product_by_its_type_and_no_other(self):
        self.assertIsNone(products.product_units(products.engine_type(self.product)), "a draft runs nothing")
        products.publish(self.product)

        self.assertIsNotNone(products.product_units(products.engine_type(self.product)))


class OtherOrganisationsDataTests(ProductTestCase):
    def test_another_organisations_public_collection_is_read(self):
        uganda = make_organisation("uganda")
        catalog = Catalog.objects.create(organisation=uganda, name="Models", slug="models", file_format="geotiff")
        publish_daily(self.materializer, catalog, "open", visibility=Collection.Visibility.PUBLIC)
        product = products.new_product(
            organisation=self.organisation,
            name="Their mean",
            slug="their-mean",
            graph=reduce_over_t(collection_id="uganda/models/open"),
            arguments={"range": RANGE},
            output_variable="t2m",
            output_catalog=self.catalog,
        )

        self.run_product("--publish", product=product)

        product.refresh_from_db()
        self.assertEqual(product.output_collection.catalog, self.catalog)
        asset = Asset.objects.get(item__collection=product.output_collection)
        np.testing.assert_allclose(values.field(asset).data, MEAN_DEGC, atol=1e-4)
