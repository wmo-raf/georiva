"""
Not-ready resurrection (ADR-0020).

A unit whose required input was absent parks its DerivationRun as NOT_READY.
`resurrect_not_ready_units` is the revival primitive both recovery paths share:
the periodic sweep (all parked runs) and the completion wake-up (scoped by
origin). It is readiness-gated — a unit whose inputs still don't resolve stays
parked instead of churning the queue.
"""

from unittest.mock import patch

from georiva.core.models import Item
from georiva.processing.invocation import resurrect_not_ready_units
from georiva.processing.models import DerivationRun
from georiva.processing.units import unit_hash

from .workflow_data import LiveMeanTemperature


class _Parked(LiveMeanTemperature):
    """A live product whose units are parked: its inputs are there unless a test takes them away."""

    def parked(self, n=1, *, engine_type=None, origin="", status=DerivationRun.Status.NOT_READY):
        unit = {**self.unit, "n": n}
        DerivationRun.objects.create(
            recipe_type=engine_type or self.engine_type,
            recipe_version=self.product.published_digest,
            unit_key=unit,
            unit_hash=unit_hash(unit),
            status=status,
            origin=origin,
        )
        return unit

    def take_its_inputs_away(self):
        Item.objects.filter(collection=self.collection).delete()


class ResurrectNotReadyTests(_Parked):
    def test_a_still_unready_unit_stays_parked(self):
        self.parked()
        self.take_its_inputs_away()

        with patch("georiva.processing.tasks.run_unit_task") as task:
            revived = resurrect_not_ready_units()

        self.assertEqual(revived, 0)
        self.assertEqual(task.delay.call_count, 0)

    def test_a_now_ready_unit_is_redispatched_with_the_sweep_reason(self):
        unit = self.parked()

        with patch("georiva.processing.tasks.run_unit_task") as task:
            revived = resurrect_not_ready_units()

        self.assertEqual(revived, 1)
        self.assertEqual(task.delay.call_count, 1)
        kwargs = task.delay.call_args.kwargs
        self.assertEqual(kwargs["unit"], unit)
        self.assertEqual(kwargs["reason"], DerivationRun.RetryReason.NOT_READY_SWEEP)

    def test_origins_scopes_the_scan_to_the_named_products(self):
        self.parked(1, origin="product:other")
        unit = self.parked(2, origin=self.engine_type)

        with patch("georiva.processing.tasks.run_unit_task") as task:
            revived = resurrect_not_ready_units(origins=[self.engine_type])

        self.assertEqual(revived, 1)
        self.assertEqual(task.delay.call_args.kwargs["unit"], unit)

    def test_an_empty_origins_list_revives_nothing(self):
        self.parked()

        with patch("georiva.processing.tasks.run_unit_task") as task:
            self.assertEqual(resurrect_not_ready_units(origins=[]), 0)
        self.assertEqual(task.delay.call_count, 0)

    def test_a_unit_of_no_live_product_is_skipped_not_fatal(self):
        self.parked(1, engine_type="product:999999")
        unit = self.parked(2)

        with patch("georiva.processing.tasks.run_unit_task") as task:
            revived = resurrect_not_ready_units()

        self.assertEqual(revived, 1)
        self.assertEqual(task.delay.call_args.kwargs["unit"], unit)

    def test_a_wakeup_reason_override_is_threaded_to_dispatch(self):
        self.parked()

        with patch("georiva.processing.tasks.run_unit_task") as task:
            resurrect_not_ready_units(
                reason=DerivationRun.RetryReason.INPUT_ARRIVED,
            )

        self.assertEqual(
            task.delay.call_args.kwargs["reason"],
            DerivationRun.RetryReason.INPUT_ARRIVED,
        )

    def test_terminal_and_running_runs_are_never_touched(self):
        for status in (
            DerivationRun.Status.COMPLETED,
            DerivationRun.Status.FAILED,
            DerivationRun.Status.RUNNING,
            DerivationRun.Status.PENDING,
        ):
            self.parked(str(status), status=status)

        with patch("georiva.processing.tasks.run_unit_task") as task:
            self.assertEqual(resurrect_not_ready_units(), 0)
        self.assertEqual(task.delay.call_count, 0)
