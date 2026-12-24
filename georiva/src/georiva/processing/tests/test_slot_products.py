"""A normal per calendar slot as a product: slot variants are Items in one collection (ADR 0066 §10, §17; #1021).

``kenya``'s dekadal rainfall over 1991–2020 is averaged per dekad by a fixed product
whose ``slot`` argument is a variant: one unit, and one output Item, per slot.
"""

from datetime import UTC, datetime
from unittest import mock

import numpy as np
from django.core.exceptions import ValidationError
from django.test import SimpleTestCase

from georiva.core import values
from georiva.core.models import Asset, Item
from georiva.geoprocessing import slots
from georiva.processing import products
from georiva.processing.engine import run_unit
from georiva.processing.invocation import resurrect_not_ready_units
from georiva.processing.models import (
    DerivationAttemptFinished,
    DerivationLink,
    DerivationRun,
    ProductOutputRetracted,
)
from georiva.processing.testing import run_queued_unit
from georiva.processing.units import unit_hash
from georiva.processing.views import steps
from georiva.processing.workflows import run

from .workflow_data import (
    BASELINE_RANGE,
    CHIRPS_REFERENCE,
    DEKAD_16,
    DEKAD_17,
    PublishedDekadalRainfall,
    reduce_over_t,
    slot_normal_graph,
)


class SlotProductTestCase(PublishedDekadalRainfall):
    def setUp(self):
        super().setUp()
        self.product = products.new_product(
            organisation=self.organisation,
            name="Dekadal normal",
            slug="dekadal-normal",
            graph=slot_normal_graph(),
            arguments={"range": BASELINE_RANGE, "slot": [DEKAD_16, DEKAD_17], "min_count": 25},
            variants={"slot": products.VARIANT_ITEMS},
            output_variable="precip",
        )

    def run_product(self):
        products.run_units(self.product, dispatch=False)
        self.product.refresh_from_db()

    def output(self, slot):
        return Item.objects.get(collection=self.product.output_collection, **{"properties__georiva:slot": slot})

    def normal(self, slot):
        return values.field(Asset.objects.get(item=self.output(slot))).data


class SlotUnitTests(SlotProductTestCase):
    def test_each_slot_is_a_unit(self):
        self.assertEqual(
            [unit.get("slot") for unit in products.units(self.product)],
            [DEKAD_16, DEKAD_17],
        )

    def test_the_slots_are_not_in_the_digest_but_which_arguments_are_variants_is(self):
        before = self.product.digest()
        self.product.arguments["slot"] = [DEKAD_17]
        self.assertEqual(self.product.digest(), before)
        self.product.arguments["min_count"] = 20
        self.assertNotEqual(self.product.digest(), before)
        self.product.arguments["min_count"] = 25
        self.product.variants = {}
        self.assertNotEqual(self.product.digest(), before)


class SlotRunTests(SlotProductTestCase):
    def setUp(self):
        super().setUp()
        products.publish(self.product)
        self.run_product()

    def test_each_slot_is_an_item_of_the_one_output_collection(self):
        items = Item.objects.filter(collection=self.product.output_collection).order_by("time")
        self.assertEqual(
            [(i.time, i.properties["georiva:slot"], i.properties["georiva:baseline"]) for i in items],
            [
                (datetime(1991, 6, 1, tzinfo=UTC), DEKAD_16, [1991, 2020]),
                (datetime(1991, 6, 11, tzinfo=UTC), DEKAD_17, [1991, 2020]),
            ],
        )

    def test_the_normal_matches_the_old_climatology_recipe(self):
        # The one place with 22 years of 30 is below min_count 25: masked, where the old recipe was not.
        expected = CHIRPS_REFERENCE["normal"].copy()
        expected[1, 2] = np.nan
        np.testing.assert_allclose(self.normal(DEKAD_17), expected, rtol=1e-5, equal_nan=True)
        np.testing.assert_allclose(self.normal(DEKAD_16), expected * 10, rtol=1e-5, equal_nan=True)

    def test_a_slots_normal_is_linked_to_its_slots_baseline_items_only(self):
        sources = DerivationLink.objects.filter(derived_item=self.output(DEKAD_17)).values_list(
            "source_item__time", flat=True
        )
        self.assertEqual(sorted(sources), [datetime(y, 6, 11, tzinfo=UTC) for y in range(1991, 2021)])

    def test_slots_dropped_from_the_variant_are_retracted_and_the_others_kept(self):
        kept = self.output(DEKAD_17).pk
        self.product.arguments["slot"] = [DEKAD_17]
        self.product.save()

        with mock.patch.object(run, "run_graph", side_effect=AssertionError("computed again")):
            with mock.patch("georiva.core.tasks.recalculate_extents.delay") as delay:
                with self.captureOnCommitCallbacks(execute=True):
                    products.publish(self.product)
            self.run_product()

        delay.assert_called_once_with([self.product.output_collection_id])
        self.assertEqual(
            list(Item.objects.filter(collection=self.product.output_collection).values_list("pk", flat=True)), [kept]
        )
        self.assertEqual(ProductOutputRetracted.objects.get().unit_key.get("slot"), DEKAD_16)
        self.assertEqual(DerivationAttemptFinished.objects.filter(outcome="skipped").count(), 1)


DEKAD_20 = {"resolution": "dekad", "index": 20}


class RemovedSlotTests(SlotProductTestCase):
    """A slot taken from the variant leaves nothing that could make its output (#1078): no parked, failed or
    running unit, and no task queued for it."""

    def setUp(self):
        super().setUp()
        self.product.arguments = {"range": BASELINE_RANGE, "slot": [DEKAD_17, DEKAD_20], "min_count": 1}
        self.product.save()
        products.publish(self.product)
        self.run_product()
        self.parked = products.units(self.product)[1]

    def remove_the_slot(self):
        products.edit(self.product, arguments={**self.product.arguments, "slot": [DEKAD_17]})
        products.publish(self.product)

    def publish_dekad_20(self):
        moment = datetime(1995, 7, 11, tzinfo=UTC)
        bounds = [30.0, -6.0, 37.0, 0.0]
        item = Item.objects.create(collection=self.rainfall, time=moment, bounds=bounds, width=7, height=6)
        self.materializer.materialize_variable(
            item=item,
            variable=self.precip,
            data=CHIRPS_REFERENCE["value"],
            bounds=bounds,
            crs="EPSG:4326",
            timestamp=moment,
        )

    def slots_there(self, model=Item):
        if model is Item:
            found = Item.objects.filter(collection=self.product.output_collection)
            return sorted(item.properties["georiva:slot"]["index"] for item in found)
        runs = DerivationRun.objects.filter(engine_type=self.product.engine_type)
        return sorted(row.unit_key["slot"]["index"] for row in runs)

    def test_its_parked_unit_is_forgotten_and_no_sweep_makes_it(self):
        self.assertEqual(self.slots_there(DerivationRun), [17, 20])

        self.remove_the_slot()
        self.publish_dekad_20()

        self.assertEqual(self.slots_there(DerivationRun), [17])
        self.assertEqual(resurrect_not_ready_units(dispatch=False), 0)
        self.assertEqual(self.slots_there(), [17])

    def test_its_failed_unit_is_forgotten(self):
        DerivationRun.objects.filter(unit_hash=unit_hash(self.parked)).update(status=DerivationRun.Status.FAILED)

        self.remove_the_slot()

        self.assertEqual(self.slots_there(DerivationRun), [17])

    def test_a_task_queued_for_it_makes_nothing(self):
        self.remove_the_slot()
        self.publish_dekad_20()

        run_queued_unit(engine_type=self.product.engine_type, unit=self.parked)

        self.assertEqual((self.slots_there(), self.slots_there(DerivationRun)), ([17], [17]))

    def test_its_unit_running_as_it_is_removed_makes_nothing(self):
        self.publish_dekad_20()
        engine = products.product_units(self.product.engine_type)
        compute = run.run_graph

        def removed_meanwhile(*args, **kwargs):
            result = compute(*args, **kwargs)
            self.remove_the_slot()
            return result

        with mock.patch.object(run, "run_graph", side_effect=removed_meanwhile):
            result = run_unit(engine, self.parked)

        self.assertEqual(result.status, "dropped")
        self.assertEqual((self.slots_there(), self.slots_there(DerivationRun)), ([17], [17]))

    def test_a_slot_that_stays_keeps_its_parked_unit(self):
        products.edit(self.product, arguments={**self.product.arguments, "slot": [DEKAD_16, DEKAD_20]})
        products.publish(self.product)

        self.assertEqual(self.slots_there(DerivationRun), [20])


class SlotAddedTests(SlotProductTestCase):
    def test_a_slot_added_to_the_variant_is_computed_alone(self):
        self.product.arguments["slot"] = [DEKAD_17]
        self.product.save()
        products.publish(self.product)
        self.run_product()
        first = self.output(DEKAD_17).pk

        self.product.arguments["slot"] = [DEKAD_16, DEKAD_17]
        self.product.save()
        products.publish(self.product)
        self.run_product()

        self.assertEqual(self.output(DEKAD_16).time, datetime(1991, 6, 1, tzinfo=UTC))
        self.assertEqual(self.output(DEKAD_17).pk, first)
        self.assertEqual(
            sorted(DerivationAttemptFinished.objects.values_list("outcome", flat=True)),
            ["completed", "completed", "skipped"],
        )


class SlotValidationTests(SlotProductTestCase):
    def assertRefused(self, message):
        with self.assertRaisesMessage(ValidationError, message):
            products.validate(self.product)

    def test_a_variant_names_a_list_valued_argument(self):
        self.product.variants = {"levels": products.VARIANT_ITEMS}
        self.assertRefused("levels")
        self.product.variants = {"min_count": products.VARIANT_ITEMS}
        self.assertRefused("min_count")

    def test_a_variant_no_step_reads_is_refused(self):
        # Each slot would be the same field, stored as a different dekad's (#1078).
        self.product.graph = reduce_over_t(collection_id="chirps/chirps-dekadal", units="mm")
        self.product.graph["process_graph"]["load"]["arguments"]["bands"] = ["precip"]
        self.assertRefused("No step reads the variant 'slot'")

    def test_a_variant_of_items_in_one_collection_is_a_calendar_slot(self):
        self.product.arguments["slot"] = [DEKAD_17, 3]
        self.assertRefused("calendar slot")

    def test_its_slots_are_of_one_resolution(self):
        self.product.arguments["slot"] = [DEKAD_17, {"resolution": "month", "index": 6}]
        self.assertRefused("one resolution")

    def test_a_variant_of_separate_collections_makes_one_address_name_per_value(self):
        self.product.arguments["region"] = ["Lake Victoria", "lake-victoria"]
        self.product.variants = {"slot": products.VARIANT_ITEMS, "region": products.VARIANT_COLLECTIONS}
        self.assertRefused("one address name")


class SlotStepTests(SimpleTestCase):
    def test_a_slot_variant_reads_as_its_slots(self):
        self.assertEqual(steps.text(slots.every("dekad"), {}), "each dekad of the year, 36 Items")
        self.assertEqual(steps.text([DEKAD_16, DEKAD_17], {}), "Dekad 16 (Jun 1); Dekad 17 (Jun 11)")
