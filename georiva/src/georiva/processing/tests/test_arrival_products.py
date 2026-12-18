"""A product run for each arriving period (``per_arrival``), and variants that are separate collections
(ADR 0066 §9, §10; #1025).

``kenya``'s dekadal normal (dekads 16 and 17 over 1991–2020) is made by a fixed
product. The anomaly product compares each newly arrived dekad with the normal of its
slot, as an absolute and a relative anomaly: its ``relative`` variant makes two
collections, one in mm and one without a unit.
"""

from datetime import UTC, datetime
from unittest import mock

import numpy as np
from django.core.exceptions import ValidationError

from georiva.core import values
from georiva.core.models import Asset, Collection, Item
from georiva.events.context import ensure_context
from georiva.processing import products
from georiva.processing.models import DerivationLink, DerivationRun, DerivedProduct, ProductOutputRetracted

from .workflow_data import (
    ARRIVING,
    BASELINE_RANGE,
    CHIRPS_REFERENCE,
    DEKAD_16,
    DEKAD_17,
    PublishedDekadalRainfall,
    arrive,
    slot_anomaly_graph,
    slot_normal_graph,
)


def _run_inline(**kwargs):
    """A product's unit task, run where it is queued; another recipe's (an installed plugin's) is not run."""
    from georiva.processing.tasks import run_unit_task

    if kwargs["recipe_type"].startswith(DerivedProduct.ORIGIN_PREFIX):
        with ensure_context(actor="test"):
            return run_unit_task.apply(kwargs=kwargs)
    return None


class ArrivalTestCase(PublishedDekadalRainfall):
    def setUp(self):
        super().setUp()
        dispatching = mock.patch("georiva.processing.tasks.run_unit_task.delay", side_effect=_run_inline)
        dispatching.start()
        self.addCleanup(dispatching.stop)
        self.normal = products.new_product(
            organisation=self.organisation,
            name="Dekadal normal",
            slug="dekadal-normal",
            graph=slot_normal_graph(),
            arguments={"range": BASELINE_RANGE, "slot": [DEKAD_16, DEKAD_17], "min_count": 1},
            variants={"slot": products.VARIANT_ITEMS},
            output_variable="precip",
        )
        self.anomaly = products.new_product(
            organisation=self.organisation,
            name="Dekadal anomaly",
            slug="dekadal-anomaly",
            graph=slot_anomaly_graph(),
            arguments={"relative": [False, True]},
            run_mode=DerivedProduct.RunMode.PER_ARRIVAL,
            variants={"relative": products.VARIANT_COLLECTIONS},
            output_catalog=self.chirps,
            output_variable="precip",
        )

    def make_normal(self):
        products.publish(self.normal)
        products.run(self.normal, dispatch=False)

    def outputs(self, slug="dekadal-anomaly"):
        return Item.objects.filter(collection__catalog=self.chirps, collection__slug=slug)

    def field(self, item):
        return values.field(Asset.objects.get(item=item)).data


class ArrivalTests(ArrivalTestCase):
    def setUp(self):
        super().setUp()
        self.make_normal()
        products.publish(self.anomaly)
        self.value = arrive(self.materializer, self.rainfall, self.precip)

    def test_an_arriving_period_makes_its_absolute_and_relative_anomaly(self):
        (absolute,) = self.outputs()
        (relative,) = self.outputs("dekadal-anomaly-relative")
        self.assertEqual((absolute.time, relative.time), (ARRIVING, ARRIVING))
        np.testing.assert_allclose(self.field(absolute), CHIRPS_REFERENCE["anomaly"], rtol=1e-5, equal_nan=True)
        np.testing.assert_allclose(
            self.field(relative), CHIRPS_REFERENCE["relative_anomaly"], rtol=1e-5, equal_nan=True
        )

    def test_each_variant_is_its_own_collection_with_its_own_unit(self):
        absolute = Collection.objects.get(catalog=self.chirps, slug="dekadal-anomaly")
        relative = Collection.objects.get(catalog=self.chirps, slug="dekadal-anomaly-relative")
        self.assertEqual(absolute.variables.get().unit.symbol, "mm")
        self.assertEqual(relative.variables.get().unit.symbol, "dimensionless")
        self.assertEqual((absolute.name, relative.name), ("Dekadal anomaly", "Dekadal anomaly (relative)"))
        self.assertEqual(relative.visibility, Collection.Visibility.PRIVATE)
        self.assertEqual(list(products.output_collections(self.anomaly)), [absolute, relative])
        self.assertEqual(products.producer_of(relative), self.anomaly)

    def test_an_anomaly_is_linked_to_its_period_and_its_slots_normal_only(self):
        (absolute,) = self.outputs()
        normal_17 = Item.objects.get(collection__slug="dekadal-normal", **{"properties__georiva:slot": DEKAD_17})
        self.assertEqual(
            set(DerivationLink.objects.filter(derived_item=absolute).values_list("source_item", flat=True)),
            {self.value.pk, normal_17.pk},
        )

    def test_another_collections_arrival_runs_nothing(self):
        runs = DerivationRun.objects.count()
        arrive(self.materializer, self.collection, self.variable, datetime(2026, 2, 1, tzinfo=UTC), np.ones((4, 5)))
        self.assertEqual(DerivationRun.objects.count(), runs)

    def test_a_paused_product_runs_nothing_for_an_arrival(self):
        products.pause(self.anomaly)
        arrive(self.materializer, self.rainfall, self.precip, datetime(2022, 6, 1, tzinfo=UTC))
        self.assertFalse(self.outputs().filter(time=datetime(2022, 6, 1, tzinfo=UTC)).exists())

    def test_a_variant_value_taken_away_retracts_its_collections_outputs_only(self):
        self.anomaly.arguments["relative"] = [False]
        self.anomaly.save()
        products.publish(self.anomaly)
        self.assertEqual(self.outputs().count(), 1)
        self.assertFalse(self.outputs("dekadal-anomaly-relative").exists())
        self.assertEqual(ProductOutputRetracted.objects.get().unit_key.get("relative"), True)


class ArrivalBeforeItsNormalTests(ArrivalTestCase):
    def test_a_period_arriving_before_its_normal_waits_and_runs_once_the_normal_is_made(self):
        products.publish(self.anomaly)
        arrive(self.materializer, self.rainfall, self.precip)
        self.assertFalse(self.outputs().exists())
        self.assertEqual(
            set(DerivationRun.objects.filter(origin=self.anomaly.engine_type).values_list("status", flat=True)),
            {DerivationRun.Status.NOT_READY},
        )

        products.publish(self.normal)
        # Each normal made is announced once its attempt is committed.
        with self.captureOnCommitCallbacks(execute=True):
            products.run(self.normal)

        (absolute,) = self.outputs()
        np.testing.assert_allclose(self.field(absolute), CHIRPS_REFERENCE["anomaly"], rtol=1e-5, equal_nan=True)


class ArrivalUnitTests(ArrivalTestCase):
    def test_its_units_are_each_arrived_period_times_its_variants(self):
        units = products.units(self.anomaly)
        self.assertEqual(len(units), 62 * 2)
        self.assertIn(
            {"product": self.anomaly.pk, "period": "2020-06-11T00:00:00+00:00", "relative": True},
            units,
        )

    def test_a_product_run_per_arrival_reads_one_dataset_by_the_period(self):
        self.anomaly.graph = slot_normal_graph()
        with self.assertRaisesMessage(ValidationError, "period"):
            products.validate(self.anomaly)

    def test_its_items_are_its_periods_so_no_variant_makes_items(self):
        self.anomaly.variants = {"relative": products.VARIANT_ITEMS}
        with self.assertRaisesMessage(ValidationError, "relative"):
            products.validate(self.anomaly)
