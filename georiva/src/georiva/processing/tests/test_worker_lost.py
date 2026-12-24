"""A unit that kills its worker every time ends failed (ADR 0071, #1076)."""

from datetime import timedelta
from unittest.mock import patch

from django.utils import timezone as dj_timezone

from georiva.events.models import SweepIntervened
from georiva.processing.invocation import reclaim_stale_running
from georiva.processing.models import DerivationAttemptFinished, DerivationRun
from georiva.processing.units import unit_hash

from .workflow_data import LiveMeanTemperature


class WorkerLostTests(LiveMeanTemperature):
    def _attempt_and_die(self):
        """An attempt that takes the lock and never releases it, its lock since expired."""
        run = DerivationRun.acquire(
            engine_type=self.engine_type,
            digest=self.product.published_digest,
            unit_key=self.unit,
            unit_hash=unit_hash(self.unit),
        )
        self.assertIsNotNone(run)
        past = dj_timezone.now() - DerivationRun.LOCK_TIMEOUT - timedelta(minutes=1)
        DerivationRun.objects.filter(pk=run.pk).update(locked_at=past)

    def _sweep(self):
        """How many units the sweep sent out again."""
        with patch("georiva.processing.tasks.run_unit_task.delay") as delay:
            reclaim_stale_running(sweep="derivations")
        return delay.call_count

    def test_a_unit_whose_worker_is_lost_three_times_in_a_row_ends_failed(self):
        self._attempt_and_die()
        self.assertEqual(self._sweep(), 1)
        self._attempt_and_die()
        self.assertEqual(self._sweep(), 1)
        self._attempt_and_die()
        self.assertEqual(self._sweep(), 0)

        run = DerivationRun.objects.get()
        self.assertEqual(run.status, DerivationRun.Status.FAILED)
        self.assertIn("worker was lost 3 times in a row", run.error)
        # What the Failures page lists.
        failure = DerivationAttemptFinished.objects.get()
        self.assertEqual((failure.outcome, failure.attempt_number), ("failed", 3))
        self.assertEqual(failure.actor, "sweep:derivations")
        self.assertEqual(failure.caused_by_id, SweepIntervened.objects.get(reason="worker_lost_too_often").pk)
        self.assertEqual(self._sweep(), 0)

    def test_an_attempt_that_ends_starts_the_count_again(self):
        self._attempt_and_die()
        self._attempt_and_die()
        self.run_unit()
        self._attempt_and_die()

        self.assertEqual(self._sweep(), 1)

    def test_a_failed_unit_run_again_has_all_its_tries(self):
        for _ in range(3):
            self._attempt_and_die()
        self._sweep()
        self._attempt_and_die()

        self.assertEqual(self._sweep(), 1)
