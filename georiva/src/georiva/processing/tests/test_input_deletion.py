"""
A derived item follows its inputs out (ADR 0041, issue #495).

Two seams:

- **Deleting an input Item** re-dispatches, once
  the delete commits, every unit whose produced item was derived from it — with
  the ``input_deleted`` reason. The lineage is read *before* the cascade removes
  the ``DerivationLink`` rows that name it.
- **The engine** re-runs such a unit like any other. Ready on the remaining
  inputs → it recomputes. Not ready → the item it produced earlier is retracted
  (deleted; its files follow via ADR 0032), and the run parks as ``not_ready``.

The product here is a live mean of three days of temperature: a unit of many
inputs, which tolerates losing some of them.
"""

from unittest.mock import patch

from django.db import transaction
from django.utils import timezone

from georiva.core.models import Item
from georiva.events.testing import event_context
from georiva.processing.engine import run_unit
from georiva.processing.models import DerivationAttemptFinished, DerivationLink, DerivationRun
from georiva.processing.products import product_units

from .workflow_data import LiveMeanTemperature

#: A unit of another product, built on this one's output.
DOWNSTREAM = "product:0"


class _Fixture(LiveMeanTemperature):
    def made(self):
        """Run the unit; its output Item."""
        return Item.objects.get(pk=self.run_unit().item_id)

    def built_on(self, item):
        """A unit of another product derived from ``item``: its run."""
        downstream = Item.objects.create(collection=item.collection, time=self.items[2].time)
        DerivationLink.objects.create(
            derived_item=downstream, source_item=item, engine_type=DOWNSTREAM, digest="1", input_hash="h"
        )
        return DerivationRun.objects.create(
            engine_type=DOWNSTREAM,
            digest="1",
            unit_key={"product": 0},
            unit_hash="u",
            status=DerivationRun.Status.COMPLETED,
            produced_item=downstream,
        )

    def delete_inputs(self, *items):
        """Delete ``items`` (every day in the collection when none is named), dispatches caught."""
        with patch("georiva.processing.tasks.run_unit_task") as task:
            with self.captureOnCommitCallbacks(execute=True):
                if items:
                    for item in items:
                        item.delete()
                else:
                    Item.objects.filter(collection=self.collection).delete()
        return task.delay


class DeletingAnInputRedispatchesItsDerivedUnitsTests(_Fixture):
    def test_deleting_an_input_redispatches_the_unit_with_input_deleted(self):
        self.made()

        delay = self.delete_inputs(self.items[0])

        delay.assert_called_once_with(engine_type=self.engine_type, unit=self.unit, reason="input_deleted")

    def test_deleting_a_derived_input_redispatches_the_units_derived_from_it(self):
        output = self.made()
        run_rec = self.built_on(output)

        delay = self.delete_inputs(output)

        delay.assert_called_once_with(engine_type=DOWNSTREAM, unit=run_rec.unit_key, reason="input_deleted")

    def test_one_unit_fed_by_several_deleted_inputs_is_dispatched_once(self):
        self.made()

        delay = self.delete_inputs()

        delay.assert_called_once_with(engine_type=self.engine_type, unit=self.unit, reason="input_deleted")

    def test_an_input_with_no_dependents_dispatches_nothing(self):
        delay = self.delete_inputs(self.items[0])

        delay.assert_not_called()

    def test_a_rolled_back_delete_dispatches_nothing(self):
        self.made()
        item_pk = self.items[0].pk

        with patch("georiva.processing.tasks.run_unit_task") as task:
            with self.captureOnCommitCallbacks(execute=True):
                try:
                    with transaction.atomic():
                        self.items[0].delete()
                        raise RuntimeError("roll back")
                except RuntimeError:
                    pass

        task.delay.assert_not_called()
        self.assertTrue(DerivationLink.objects.filter(source_item_id=item_pk).exists())

    def test_a_derived_item_deleted_with_its_input_is_not_redispatched(self):
        output = self.made()

        with patch("georiva.processing.tasks.run_unit_task") as task:
            with self.captureOnCommitCallbacks(execute=True):
                with transaction.atomic():
                    Item.objects.filter(collection=self.collection).delete()
                    output.delete()

        task.delay.assert_not_called()


class TheEngineRetractsWhatIsNoLongerReadyTests(_Fixture):
    def test_a_unit_whose_inputs_are_gone_retracts_its_item(self):
        output = self.made()
        Item.objects.filter(collection=self.collection).delete()

        with event_context():
            outcome = self.run_unit(reason="input_deleted")

        self.assertEqual(outcome.status, "retracted")
        self.assertFalse(Item.objects.filter(pk=output.pk).exists())
        run_rec = DerivationRun.objects.get(engine_type=self.engine_type)
        self.assertEqual(run_rec.status, DerivationRun.Status.NOT_READY)
        self.assertIsNone(run_rec.produced_item_id)
        self.assertEqual(run_rec.last_retry_reason, "input_deleted")

        attempt = DerivationAttemptFinished.objects.order_by("-occurred_at").first()
        self.assertEqual(attempt.outcome, "retracted")
        self.assertEqual(attempt.produced_item_id, output.pk)  # names what was withdrawn

    def test_the_output_collections_extent_is_asked_for_again(self):
        output = self.made()
        self.delete_inputs()

        with patch("georiva.core.tasks.recalculate_extents.delay") as delay:
            with event_context(), self.captureOnCommitCallbacks(execute=True):
                self.run_unit(reason="input_deleted")

        delay.assert_called_once_with([output.collection_id])

    def test_a_unit_that_tolerates_the_loss_recomputes_on_what_remains(self):
        first = self.run_unit()
        Item.objects.filter(pk=self.items[2].pk).delete()

        outcome = self.run_unit(reason="input_deleted")

        self.assertEqual(outcome.status, "completed")
        self.assertEqual(outcome.item_id, first.item_id)  # overwritten in place
        self.assertNotEqual(outcome.input_hash, first.input_hash)
        links = DerivationLink.objects.filter(derived_item_id=outcome.item_id)
        self.assertEqual(sorted(link.source_item_id for link in links), [self.items[0].pk, self.items[1].pk])

    def test_a_unit_never_produced_parks_as_not_ready(self):
        Item.objects.filter(collection=self.collection).delete()

        outcome = self.run_unit()

        self.assertEqual(outcome.status, "not_ready")
        self.assertEqual(DerivationRun.objects.get().status, DerivationRun.Status.NOT_READY)


class RetractionCascadesForwardTests(_Fixture):
    """Retracting an output is itself the deletion of an input, so the units built on it are
    re-dispatched in turn."""

    def test_deleting_its_inputs_retracts_its_output_then_reaches_the_next_unit(self):
        output = self.made()
        self.built_on(output)
        dispatched = []

        def inline(engine_type, unit, reason):
            dispatched.append(engine_type)
            if engine_type == self.engine_type:
                run_unit(product_units(engine_type), unit, reason=reason)

        with patch("georiva.processing.tasks.run_unit_task") as task:
            task.delay.side_effect = inline
            with self.captureOnCommitCallbacks(execute=True):
                Item.objects.filter(collection=self.collection).delete()

        self.assertFalse(Item.objects.filter(pk=output.pk).exists())
        self.assertEqual(dispatched, [self.engine_type, DOWNSTREAM])


class RetractionNeedsChangedInputsTests(_Fixture):
    def test_a_unit_whose_inputs_are_unchanged_is_not_retracted_by_its_readiness(self):
        # A readiness that turns false with nothing deleted (a forecast window not yet
        # covered, say) leaves the item it published: only lost inputs retract.
        first = self.run_unit()
        self.engine.readiness = lambda unit, resolved: False

        outcome = self.run_unit()

        self.assertEqual(outcome.status, "skipped")
        self.assertTrue(Item.objects.filter(pk=first.item_id).exists())


class TheSweepCatchesARedispatchThatLostTheLockTests(_Fixture):
    """A unit RUNNING when its input is deleted refuses the re-dispatch's lock;
    the running attempt then fails on the vanished input. The sweep's pass over
    failed units finds it."""

    def test_a_failed_run_whose_item_lost_its_inputs_is_retracted_by_the_sweep(self):
        from georiva.processing.invocation import retry_failed_units

        output = self.made()
        self.delete_inputs()
        # The delete's re-dispatch was taken up and refused the lock: it no longer waits.
        DerivationRun.objects.filter(engine_type=self.engine_type).update(
            status=DerivationRun.Status.FAILED, queued_at=None
        )

        swept = retry_failed_units(dispatch=False)

        self.assertEqual(swept, 1)
        self.assertFalse(Item.objects.filter(pk=output.pk).exists())
        run_rec = DerivationRun.objects.get(engine_type=self.engine_type)
        self.assertEqual((run_rec.status, run_rec.last_retry_reason), ("not_ready", "input_deleted"))

    def test_a_failed_run_whose_inputs_still_resolve_waits_for_its_retry(self):
        from georiva.processing.invocation import retry_failed_units

        self.made()
        DerivationRun.objects.filter(engine_type=self.engine_type).update(
            status=DerivationRun.Status.FAILED, failures=1, completed_at=timezone.now()
        )

        with patch("georiva.processing.tasks.run_unit_task") as task:
            swept = retry_failed_units()

        self.assertEqual(swept, 0)
        task.delay.assert_not_called()
