"""
DerivationRun retry story (issue #209).

`acquire()` is the single claim site, so it is where the retry bookkeeping
lives: every transition into RUNNING bumps `attempts` and records why the run
(re)fired (`last_retry_reason` / `last_retry_at`). These tests drive `acquire`
directly — the highest seam — plus the synchronous `dispatch=False` paths that
thread a reason down to it, so no Celery broker is needed.
"""

from datetime import timedelta

from django.test import TestCase
from django.utils import timezone as dj_timezone

from georiva.events.testing import event_context
from georiva.processing.models import DerivationRun
from georiva.processing.units import unit_hash

from .workflow_data import LiveMeanTemperature


def _acquire(**overrides):
    kwargs = dict(
        engine_type="climatology",
        digest="1",
        unit_key={"period": "1991-2020"},
        unit_hash="a" * 64,
    )
    kwargs.update(overrides)
    return DerivationRun.acquire(**kwargs)


class AcquireRetryTrackingTests(TestCase):
    def test_a_fresh_acquire_is_attempt_one_with_the_initial_reason(self):
        run = _acquire()

        self.assertEqual(run.attempts, 1)
        self.assertEqual(run.last_retry_reason, DerivationRun.RetryReason.INITIAL)

    def test_reacquiring_after_a_terminal_status_counts_and_restamps_the_reason(self):
        run = _acquire()
        run.mark_failed("boom")  # release the lock into a terminal status

        again = _acquire(reason=DerivationRun.RetryReason.MANUAL_RERUN)

        self.assertEqual(again.attempts, 2)
        self.assertEqual(again.last_retry_reason, DerivationRun.RetryReason.MANUAL_RERUN)
        self.assertIsNotNone(again.last_retry_at)

    def test_a_refused_live_lock_does_not_count_as_an_attempt(self):
        first = _acquire()  # takes the lock, leaves it RUNNING (not released)

        refused = _acquire(reason=DerivationRun.RetryReason.CELERY_RETRY)

        self.assertIsNone(refused)
        first.refresh_from_db()
        self.assertEqual(first.attempts, 1)
        self.assertEqual(first.last_retry_reason, DerivationRun.RetryReason.INITIAL)


class ReclaimReasonTests(LiveMeanTemperature):
    def test_reclaiming_a_stale_running_unit_records_the_reclaim_reason(self):
        from georiva.processing.invocation import reclaim_stale_running

        DerivationRun.objects.create(
            engine_type=self.engine_type,
            digest=self.product.published_digest,
            unit_key=self.unit,
            unit_hash=unit_hash(self.unit),
            status=DerivationRun.Status.RUNNING,
            locked_by="dead-worker",
            locked_at=dj_timezone.now() - (DerivationRun.LOCK_TIMEOUT + timedelta(minutes=1)),
        )

        reclaim_stale_running(dispatch=False)

        run = DerivationRun.objects.get(unit_hash=unit_hash(self.unit))
        self.assertEqual(run.last_retry_reason, DerivationRun.RetryReason.STALE_RUNNING_RECLAIM)
        self.assertEqual(run.attempts, 1)


class InputStaleReasonTests(LiveMeanTemperature):
    def test_recomputing_an_input_stale_unit_records_the_input_stale_reason(self):
        from georiva.processing.invocation import sweep_stale_units

        # A completed run whose recorded input_hash no longer matches its inputs.
        DerivationRun.objects.create(
            engine_type=self.engine_type,
            digest=self.product.published_digest,
            unit_key=self.unit,
            unit_hash=unit_hash(self.unit),
            input_hash="STALE",
            status=DerivationRun.Status.COMPLETED,
            produced_item=self.other_item,
        )

        sweep_stale_units(dispatch=False)

        run = DerivationRun.objects.get(unit_hash=unit_hash(self.unit))
        self.assertEqual(run.last_retry_reason, DerivationRun.RetryReason.INPUT_STALE)


class CeleryRetryReasonTests(TestCase):
    """A Celery auto-retry re-runs the same task; from the operator's view the
    most recent trigger is the retry itself, so it overrides whatever reason the
    original dispatch carried."""

    def test_a_celery_auto_retry_overrides_the_dispatch_reason(self):
        from unittest.mock import MagicMock, patch

        from georiva.processing.tasks import run_unit_task

        with (
            patch("georiva.processing.products.product_units", return_value=MagicMock()),
            patch("georiva.processing.engine.run_unit") as run_unit,
        ):
            run_unit.return_value = MagicMock(status="failed", item_id=None)
            # retries=1 → this is a Celery-driven retry, not the first attempt.
            with event_context():
                run_unit_task.apply(
                    kwargs={"engine_type": "x", "unit": {"n": 1}, "reason": "input_stale"},
                    retries=1,
                )

        self.assertEqual(
            run_unit.call_args.kwargs["reason"],
            DerivationRun.RetryReason.CELERY_RETRY,
        )
