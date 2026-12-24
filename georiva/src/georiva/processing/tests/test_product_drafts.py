"""Draft beside live, publishing what changed, and deleting a product (ADR 0066 §12, §14; #1022).

Editing a published product makes a draft and leaves the live version running.
Publishing a draft that changes the digest rebuilds every output; one that changes
only a variant's values runs the new units and retracts the outputs of the removed
ones. Deleting a product keeps its outputs as plain data, or retracts them.
"""

from datetime import UTC, datetime
from unittest import mock

from georiva.core.models import Collection, Item
from georiva.processing import products
from georiva.processing.models import DerivationAttemptFinished, DerivationRun, DerivedProduct, ProductOutputRetracted
from georiva.processing.units import unit_hash

from .workflow_data import RANGE, PublishedDailyTemperature, reduce_over_t

LATER = ["2026-01-02T00:00:00Z", "2026-01-04T00:00:00Z"]


class DraftTestCase(PublishedDailyTemperature):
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

    def make_live(self, product=None):
        product = product or self.product
        products.publish(product)
        products.run_units(product, dispatch=False)
        product.refresh_from_db()
        return product

    def start(self, product):
        """Publish and run ``product``, its unit tasks run where they are queued."""
        from georiva.events.context import ensure_context
        from georiva.processing.tasks import run_unit_task

        def inline_products_only(**kwargs):
            if kwargs["engine_type"].startswith(DerivedProduct.ORIGIN_PREFIX):
                run_unit_task.apply(kwargs=kwargs)

        inline = mock.patch.object(run_unit_task, "delay", side_effect=inline_products_only)
        with inline, ensure_context(actor="test", organisation_id=product.organisation_id):
            return products.start(product)

    def outcomes(self):
        return list(DerivationAttemptFinished.objects.order_by("occurred_at").values_list("outcome", flat=True))


class DraftTests(DraftTestCase):
    def test_a_product_never_published_is_changed_as_it_stands(self):
        products.edit(self.product, arguments={"range": LATER})

        self.product.refresh_from_db()
        self.assertEqual((self.product.arguments["range"], self.product.draft), (LATER, None))

    def test_editing_a_live_product_makes_a_draft_and_the_live_version_keeps_running(self):
        product = self.make_live()
        live_digest = product.digest()

        products.edit(product, arguments={"range": LATER})

        product.refresh_from_db()
        self.assertTrue(products.has_draft(product))
        self.assertEqual((product.arguments["range"], product.digest()), (RANGE, live_digest))
        self.assertEqual(products.edited(product).arguments["range"], LATER)
        self.assertEqual(product.state, DerivedProduct.State.LIVE)
        products.run_units(product, dispatch=False, rebuild=True)
        self.assertEqual(self.outcomes(), ["completed", "completed"])

    def test_discarding_a_draft_leaves_the_live_version_as_it_was(self):
        product = self.make_live()
        products.edit(product, arguments={"range": LATER})

        products.discard_draft(product)

        product.refresh_from_db()
        self.assertFalse(products.has_draft(product))
        self.assertFalse(products.changed_since_published(product))
        self.assertEqual(product.arguments["range"], RANGE)

    def test_a_draft_edited_back_to_the_live_version_is_no_draft(self):
        product = self.make_live()
        products.edit(product, arguments={"range": LATER})

        products.edit(product, arguments={"range": RANGE})

        product.refresh_from_db()
        self.assertFalse(products.has_draft(product))

    def test_publishing_a_draft_makes_it_the_live_version(self):
        product = self.make_live()
        products.edit(product, graph=reduce_over_t("max", units="degC"))

        products.publish(product)

        product.refresh_from_db()
        self.assertFalse(products.has_draft(product))
        self.assertEqual(product.published_digest, product.digest())
        reducer = product.graph["process_graph"]["reduce"]["arguments"]["reducer"]["process_graph"]["r"]
        self.assertEqual(reducer["process_id"], "max")


class EditedWhilePublishedTests(DraftTestCase):
    """A product changed and published at the same moment, each by a request that read it before the other
    saved: neither undoes the other (#1078)."""

    def setUp(self):
        super().setUp()
        self.make_live()
        products.edit(self.product, graph=reduce_over_t("max", units="degC"))
        self.maximum = products.edited(self.product).graph

    def other(self):
        """The product as another request read it."""
        return DerivedProduct.objects.get(pk=self.product.pk)

    def test_an_edit_saved_after_a_publish_it_did_not_see_is_a_draft_beside_the_new_live_version(self):
        editor = self.other()
        products.publish(self.product)

        products.edit(editor, arguments={"range": LATER})

        product = self.other()
        self.assertEqual((product.graph, product.arguments), (self.maximum, {"range": RANGE}))
        self.assertEqual(product.digest(), product.published_digest)
        self.assertEqual((product.draft["graph"], product.draft["arguments"]), (self.maximum, {"range": LATER}))
        self.assertEqual(editor.published_digest, product.published_digest)

    def test_a_publish_makes_an_edit_it_did_not_see_live_too(self):
        publisher = self.other()
        products.edit(self.product, arguments={"range": LATER})

        products.publish(publisher)

        product = self.other()
        self.assertEqual((product.graph, product.arguments), (self.maximum, {"range": LATER}))
        self.assertEqual(product.digest(), product.published_digest)

    def test_a_later_process_version_is_not_followed_over_a_publish_not_seen(self):
        worker = self.other()
        products.publish(self.product)
        published = self.other().published_digest

        with mock.patch("georiva.processing.products.drafts._only_versions_changed", side_effect=[True, False]):
            self.assertFalse(products.adopt_process_versions(worker))

        self.assertEqual(self.other().published_digest, published)

    def test_the_wizard_does_not_write_over_a_draft_published_meanwhile(self):
        draft = products.new_product(
            organisation=self.organisation,
            name="Other",
            slug="other",
            graph=reduce_over_t("mean"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )
        wizard = DerivedProduct.objects.get(pk=draft.pk)
        products.publish(draft)

        with self.assertRaisesMessage(ValueError, "Other is published"):
            products.new_product(
                organisation=self.organisation,
                name="Other",
                slug="other",
                graph=reduce_over_t("max"),
                arguments={"range": RANGE},
                output_variable="t2m",
                into=wizard,
            )


class PublishPlanTests(DraftTestCase):
    def test_a_first_publish_runs_every_unit(self):
        plan = products.plan(self.product)

        self.assertEqual(
            (plan.first, plan.rebuild, plan.run, plan.retract), (True, False, [{"product": self.product.pk}], [])
        )

    def test_a_changed_digest_rebuilds_every_output(self):
        product = self.make_live()
        products.edit(product, graph=reduce_over_t("max", units="degC"))

        plan = products.plan(product)
        self.assertEqual((plan.first, plan.rebuild, len(plan.run)), (False, True, 1))

        self.start(product)
        self.assertEqual(self.outcomes(), ["completed", "completed"])

    def test_a_changed_range_retracts_the_output_it_no_longer_makes(self):
        product = self.make_live()
        first = Item.objects.get(collection=product.output_collection)
        products.edit(product, arguments={"range": LATER})

        self.start(product)

        self.assertFalse(Item.objects.filter(pk=first.pk).exists())
        self.assertEqual(ProductOutputRetracted.objects.get().produced_item_id, first.pk)
        self.assertEqual(Item.objects.get(collection=product.output_collection).time, datetime(2026, 1, 2, tzinfo=UTC))

    def test_publishing_with_nothing_changed_runs_nothing(self):
        product = self.make_live()

        self.assertEqual(products.plan(product).run, [])


def dekad(index):
    return {"resolution": "dekad", "index": index}


def daily_slot_normal():
    """The normal of the daily temperature for the calendar slot ``slot``."""
    graph = reduce_over_t(units="degC")
    graph["process_graph"]["reduce"] = {
        "process_id": "slot_normal",
        "arguments": {"data": {"from_node": "load"}, "slot": {"from_parameter": "slot"}, "min_count": 1},
        "result": True,
    }
    return graph


class VariantTests(DraftTestCase):
    """A variant's values are not in the digest: changing them adds and retracts units only."""

    def setUp(self):
        super().setUp()
        self.product.graph = daily_slot_normal()
        self.product.variants = {"slot": products.VARIANT_ITEMS}
        self.product.arguments = {"range": RANGE, "slot": [dekad(1), dekad(2)]}
        self.product.save()
        products.publish(self.product)
        self.collection = Collection.objects.create(catalog=self.catalog, name="Out", slug="out")
        DerivedProduct.objects.filter(pk=self.product.pk).update(output_collection=self.collection)
        self.product.refresh_from_db()
        self.made = {index: self.made_by(self.unit(index)) for index in (1, 2)}

    def unit(self, index):
        return {"product": self.product.pk, "slot": dekad(index)}

    def made_by(self, unit):
        """An output Item of ``unit``, as the engine leaves one: a completed run naming it."""
        item = Item.objects.create(collection=self.collection, time=products.unit_list._output_time(self.product, unit))
        DerivationRun.objects.create(
            engine_type=self.product.engine_type,
            digest=self.product.published_digest,
            unit_key=unit,
            unit_hash=unit_hash(unit),
            status=DerivationRun.Status.COMPLETED,
            produced_item=item,
            origin=self.product.engine_type,
        )
        return item

    def test_each_variant_value_is_a_unit(self):
        self.assertEqual(products.units(self.product), [self.unit(1), self.unit(2)])

    def test_a_variants_values_are_not_in_the_digest(self):
        before = self.product.digest()
        self.product.arguments = {"range": RANGE, "slot": [dekad(2), dekad(3)]}

        self.assertEqual(self.product.digest(), before)

    def test_changing_a_variants_values_adds_the_new_units_and_retracts_the_removed(self):
        products.edit(self.product, arguments={"range": RANGE, "slot": [dekad(2), dekad(3)]})

        plan = products.plan(self.product)
        self.assertEqual(plan.rebuild, False)
        self.assertEqual(plan.run, [self.unit(3)])
        self.assertEqual(plan.retract, [self.unit(1)])

        with mock.patch("georiva.processing.tasks.run_unit_task.delay") as delay:
            products.start(self.product)

        self.assertEqual([c.kwargs["unit"] for c in delay.call_args_list], [self.unit(3)])
        self.assertFalse(Item.objects.filter(pk=self.made[1].pk).exists())
        self.assertTrue(Item.objects.filter(pk=self.made[2].pk).exists())
        self.assertEqual(ProductOutputRetracted.objects.get().unit_key, self.unit(1))
        self.assertFalse(DerivationRun.objects.filter(unit_hash=unit_hash(self.unit(1))).exists())

    def test_a_variant_with_no_values_is_not_published(self):
        products.edit(self.product, arguments={"range": RANGE, "slot": []})

        with self.assertRaisesMessage(Exception, "slot"):
            products.plan(self.product)


class DeleteTests(DraftTestCase):
    def test_kept_outputs_stay_as_plain_data(self):
        product = self.make_live()
        collection, item = product.output_collection, Item.objects.get(collection=product.output_collection)

        products.delete(product, keep_outputs=True)

        self.assertFalse(DerivedProduct.objects.filter(pk=product.pk).exists())
        collection.refresh_from_db()
        self.assertEqual(collection.derived_by, "")
        self.assertTrue(Item.objects.filter(pk=item.pk).exists())
        self.assertFalse(DerivationRun.objects.filter(engine_type=f"product:{product.pk}").exists())

    def test_retracted_outputs_are_withdrawn_with_their_collection(self):
        product = self.make_live()
        collection, item = product.output_collection, Item.objects.get(collection=product.output_collection)

        products.delete(product, keep_outputs=False)

        self.assertFalse(Collection.objects.filter(pk=collection.pk).exists())
        self.assertFalse(Item.objects.filter(pk=item.pk).exists())
        self.assertEqual(ProductOutputRetracted.objects.get().produced_item_id, item.pk)
