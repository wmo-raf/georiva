"""A process changing what it computes rebuilds every live product calling it (ADR 0066 §11).

A process's ``version`` is bumped when what it computes changes. A live product whose
graph and arguments are as published, but which calls such a process, makes all its
outputs again by itself — whatever its run mode — rather than waiting to be published
again. A draft waiting beside it changes nothing of that: the live version is what is rebuilt.
"""

import dataclasses
from contextlib import contextmanager
from unittest import mock

from georiva.core.models import Item
from georiva.ingestion.models import RunIngestion
from georiva.processing import products
from georiva.processing.models import DerivationAttemptFinished, DerivationRun
from georiva.processing.tasks import sweep_derivations
from georiva.processing.workflows.processes import process_registry

from .test_arrival_products import ArrivalTestCase
from .test_products import ProductTestCase
from .test_threshold_products import ThresholdProductTestCase, inline_unit_tasks
from .workflow_data import reduce_over_t


@contextmanager
def changed(process_id):
    """``process_id`` as a later version of it, computing something new."""
    entry = process_registry.get(process_id)
    later = dataclasses.replace(entry, version=f"{entry.version}.1")
    with mock.patch.dict(process_registry._entries, {process_id: later}):
        yield


def made(product) -> int:
    """How many times an output of ``product`` was computed."""
    return DerivationAttemptFinished.objects.filter(engine_type=product.engine_type, outcome="completed").count()


class FollowsProcessVersions:
    """What each run mode shares: ``self.product`` is live with its outputs made, calling ``self.process``."""

    def sweep(self):
        with inline_unit_tasks():
            sweep_derivations()
        self.product.refresh_from_db()

    def test_a_changed_process_rebuilds_every_output_by_itself(self):
        before = made(self.product)
        outputs = DerivationRun.objects.filter(engine_type=self.product.engine_type, produced_item__isnull=False)
        outputs = outputs.count()
        self.assertTrue(outputs)
        with changed(self.process):
            self.sweep()

            self.assertEqual(self.product.published_digest, self.product.digest())
            self.assertFalse(products.changed_since_published(self.product))
        self.assertEqual(made(self.product), before + outputs)

    def test_a_product_whose_own_steps_changed_waits_for_them_to_be_published(self):
        before = made(self.product)
        published = self.product.published_digest
        # Changed as it stands, not in a draft: its live version is no longer what was published.
        self.product.arguments = {**self.product.arguments, "unused": 1}
        self.product.save()
        with changed(self.process):
            self.sweep()
        self.assertEqual((made(self.product), self.product.published_digest), (before, published))


class FixedTests(FollowsProcessVersions, ProductTestCase):
    process = "mean"

    def setUp(self):
        super().setUp()
        self.product.graph = reduce_over_t("mean", units="degC")
        self.product.save()
        self.run_product("--publish")
        self.product.refresh_from_db()


class PerRunTests(FollowsProcessVersions, ThresholdProductTestCase):
    process = "clean_polygons"

    def setUp(self):
        super().setUp()
        self.run.close(RunIngestion.Closer.MANUAL)
        self.start()


class PerArrivalTests(FollowsProcessVersions, ArrivalTestCase):
    process = "slot_anomaly"

    def setUp(self):
        from .workflow_data import arrive

        super().setUp()
        # Two years of dekads, to run few units: the sweep makes each period that has no output.
        Item.objects.filter(collection=self.rainfall, time__year__lt=2020).delete()
        self.make_normal()
        products.start(self.anomaly)
        arrive(self.materializer, self.rainfall, self.precip)
        self.product = self.anomaly
        self.product.refresh_from_db()

    def sweep(self):
        sweep_derivations()
        self.product.refresh_from_db()

    def test_an_arrival_after_the_change_rebuilds_too(self):
        from datetime import UTC, datetime

        from .workflow_data import arrive

        before = made(self.product)
        with changed(self.process):
            arrive(self.materializer, self.rainfall, self.precip, datetime(2022, 6, 1, tzinfo=UTC))
            self.product.refresh_from_db()
            self.assertEqual(self.product.published_digest, self.product.digest())
        # Every output already made, once, made again, and the two of the period that arrived.
        self.assertEqual(made(self.product), before + before + 2)
