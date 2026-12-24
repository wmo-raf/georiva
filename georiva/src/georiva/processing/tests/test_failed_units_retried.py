"""A failed unit is run again by the sweep: a few times, ever further apart, and at once when its inputs
or its product change (#1078, bug 8)."""

from datetime import timedelta
from unittest import mock

import numpy as np
from django.utils import timezone

from georiva.events.models import SweepIntervened
from georiva.processing.constants import FAILED_UNIT_RETRY_AFTER_SECONDS
from georiva.processing.models import DerivationRun
from georiva.processing.tasks import run_unit_task, sweep_derivations
from georiva.processing.testing import run_queued_unit, run_units_inline

from .workflow_data import BOUNDS, DAYS, HEIGHT, WIDTH, LiveMeanTemperature

QUEUE = "georiva.processing.tasks.run_unit_task.delay"
COMPUTE = "georiva.processing.workflows.run.run_graph"


class FailedUnitTests(LiveMeanTemperature):
    def setUp(self):
        super().setUp()
        run_units_inline(self)

    def fail(self, error=None):
        with mock.patch(COMPUTE, side_effect=error or OSError("storage did not answer")):
            return run_queued_unit(engine_type=self.engine_type, unit=self.unit)

    def run_row(self):
        return DerivationRun.objects.get(engine_type=self.engine_type)

    def later(self, seconds):
        """As if ``seconds`` had passed since the unit last failed."""
        found = self.run_row()
        DerivationRun.objects.filter(pk=found.pk).update(completed_at=found.completed_at - timedelta(seconds=seconds))

    def sweep(self):
        return sweep_derivations.apply().get()["retried"]

    def correct(self):
        self.materializer.materialize_variable(
            item=self.items[2],
            variable=self.variable,
            data=np.full((HEIGHT, WIDTH), 276.0, dtype="float32"),
            bounds=BOUNDS,
            crs="EPSG:4326",
            timestamp=DAYS[2],
        )

    def test_a_fault_that_passed_is_repaired_by_the_sweep(self):
        self.assertEqual(self.fail().state, "FAILURE")
        self.assertEqual(self.sweep(), 0)
        self.later(FAILED_UNIT_RETRY_AFTER_SECONDS[0])

        self.assertEqual(self.sweep(), 1)

        found = self.run_row()
        self.assertEqual((found.status, found.last_retry_reason), ("completed", "failed_retry"))
        self.assertEqual((found.failures, found.failed_inputs), (0, ""))
        self.assertEqual(SweepIntervened.objects.get().reason, "failed_retried")

    def test_one_that_fails_every_time_is_tried_ever_later_and_then_left_failed(self):
        self.fail()
        with mock.patch(COMPUTE, side_effect=ValueError("the workflow is wrong")):
            for wait in FAILED_UNIT_RETRY_AFTER_SECONDS:
                self.later(wait - 60)
                self.assertEqual(self.sweep(), 0)
                self.later(60)
                self.assertEqual(self.sweep(), 1)
            self.later(365 * 24 * 3600)
            self.assertEqual(self.sweep(), 0)

        found = self.run_row()
        self.assertEqual((found.status, found.attempts), ("failed", 1 + len(FAILED_UNIT_RETRY_AFTER_SECONDS)))

    def test_one_left_failed_runs_at_once_when_its_input_is_corrected(self):
        self.fail()
        DerivationRun.objects.update(failures=99)
        self.assertEqual(self.sweep(), 0)
        self.correct()

        self.assertEqual(self.sweep(), 1)
        self.assertEqual(self.run_row().status, "completed")

    def test_its_tries_start_again_with_other_inputs(self):
        self.fail()
        DerivationRun.objects.update(failures=99)
        self.correct()
        self.fail()

        self.assertEqual(self.run_row().failures, 1)

    def test_one_left_failed_runs_when_its_product_is_published_with_a_later_process(self):
        """Following a process version makes again what has an output; this unit never had one."""
        self.fail()
        DerivationRun.objects.update(failures=99)
        type(self.product).objects.filter(pk=self.product.pk).update(published_digest="f" * 64)

        with mock.patch("georiva.processing.products.follow_every_process_version", return_value=0):
            self.assertEqual(self.sweep(), 1)

    def test_a_failed_recompute_is_tried_again_and_its_output_replaced(self):
        run_queued_unit(engine_type=self.engine_type, unit=self.unit)
        self.correct()
        self.fail()
        made = self.run_row()
        self.assertEqual(made.status, "failed")
        self.assertIsNotNone(made.produced_item_id)
        self.later(FAILED_UNIT_RETRY_AFTER_SECONDS[0])

        self.assertEqual(self.sweep(), 1)
        self.assertEqual(self.run_row().status, "completed")

    def test_one_waiting_on_the_queue_is_not_queued_again(self):
        self.fail()
        self.later(FAILED_UNIT_RETRY_AFTER_SECONDS[0])
        with mock.patch(QUEUE) as delay:
            self.assertEqual(self.sweep(), 1)
            self.assertEqual(self.sweep(), 0)
        self.assertEqual(delay.call_count, 1)

    def test_one_that_killed_its_worker_each_time_is_not_tried_on_the_same_inputs(self):
        run = DerivationRun.acquire(
            engine_type=self.engine_type,
            digest=self.product.published_digest,
            unit_key=self.unit,
            unit_hash=self._hash(),
        )
        past = timezone.now() - DerivationRun.LOCK_TIMEOUT - timedelta(minutes=1)
        DerivationRun.objects.filter(pk=run.pk).update(locked_at=past, workers_lost=2)

        self.assertEqual(sweep_derivations.apply().get()["reclaimed"], 0)
        self.assertEqual(self.run_row().status, "failed")
        self.later(365 * 24 * 3600)
        self.assertEqual(self.sweep(), 0)

        self.correct()
        self.assertEqual(self.sweep(), 1)

    def test_a_paused_products_failed_unit_is_left(self):
        from georiva.processing import products

        self.fail()
        self.later(FAILED_UNIT_RETRY_AFTER_SECONDS[0])
        products.pause(self.product)

        self.assertEqual(self.sweep(), 0)

    def test_celery_retries_nothing_itself(self):
        self.assertEqual(run_unit_task.max_retries, 0)

    def _hash(self):
        from georiva.processing.units import unit_hash

        return unit_hash(self.unit)
