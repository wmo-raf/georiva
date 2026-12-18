"""
The sweeps and the redispatch of known units (issue #125, ADR 0020), for derived products.

``sweep_derivations`` recomputes units whose inputs changed since they ran,
reclaims units a dead worker left RUNNING, and revives parked ones; a changed
input invalidates what was derived from it, transitively, through ``DerivationLink``.
"""

from datetime import UTC, datetime, timedelta
from unittest.mock import patch

from django.test import TestCase
from django.utils import timezone

from georiva.core.models import Catalog, Collection, Item
from georiva.organisations.testing import make_organisation
from georiva.processing.invocation import current_input_hash
from georiva.processing.models import DerivationLink, DerivationRun
from georiva.processing.units import unit_hash

from .workflow_data import LiveMeanTemperature


class SweepStalenessTests(LiveMeanTemperature):
    def _completed_run(self, recorded_hash, **fields):
        return DerivationRun.objects.create(
            recipe_type=self.engine_type,
            recipe_version=self.product.published_digest,
            unit_key=self.unit,
            unit_hash=unit_hash(self.unit),
            input_hash=recorded_hash,
            status=DerivationRun.Status.COMPLETED,
            **fields,
        )

    def test_stale_unit_is_recomputed_without_an_event(self):
        from georiva.processing.tasks import sweep_derivations

        # Recorded hash differs from current → the input changed.
        self._completed_run(recorded_hash="STALE")

        with patch("georiva.processing.tasks.run_unit_task") as task:
            sweep_derivations.apply()

        task.delay.assert_called_once()
        self.assertEqual(task.delay.call_args.kwargs["recipe_type"], self.engine_type)
        self.assertEqual(task.delay.call_args.kwargs["unit"], self.unit)

    def test_current_unit_is_not_recomputed(self):
        from georiva.processing.tasks import sweep_derivations

        # Recorded hash equals current → nothing to do.
        self._completed_run(recorded_hash=current_input_hash(self.engine, self.unit))

        with patch("georiva.processing.tasks.run_unit_task") as task:
            sweep_derivations.apply()

        task.delay.assert_not_called()

    def test_a_unit_of_no_live_product_is_left_alone(self):
        from georiva.processing import products
        from georiva.processing.tasks import sweep_derivations

        self._completed_run(recorded_hash="STALE")
        products.pause(self.product)

        with patch("georiva.processing.tasks.run_unit_task") as task:
            sweep_derivations.apply()

        task.delay.assert_not_called()

    def test_sweep_propagates_downstream(self):
        """A stale unit's recompute also invalidates items derived from its
        output — in one pass, before it has recomputed."""
        b = self.run_unit().item_id
        DerivationRun.objects.filter(recipe_type=self.engine_type).update(input_hash="STALE")
        from georiva.processing.tasks import sweep_derivations

        # C is derived from B (a further product). Its own input (B) hasn't
        # changed yet, so only the forward walk reaches it.
        c = Item.objects.create(collection=self.collection, time=datetime(2020, 1, 1, tzinfo=UTC))
        c_unit = {"id": "C"}
        DerivationRun.objects.create(
            recipe_type="product:0",
            recipe_version="1",
            unit_key=c_unit,
            unit_hash=unit_hash(c_unit),
            input_hash="hc",
            status=DerivationRun.Status.COMPLETED,
            produced_item=c,
        )
        DerivationLink.objects.create(
            derived_item=c, source_item_id=b, recipe_id="product:0", recipe_version="1", input_hash="hc"
        )

        with patch("georiva.processing.tasks.run_unit_task") as task:
            sweep_derivations.apply()

        dispatched = [(call.kwargs["recipe_type"], call.kwargs["unit"]) for call in task.delay.call_args_list]
        self.assertIn((self.engine_type, self.unit), dispatched)  # the stale unit
        self.assertIn(("product:0", c_unit), dispatched)  # propagated downstream


class ReclaimStaleRunningTests(LiveMeanTemperature):
    """A worker that dies mid-unit leaves a RUNNING DerivationRun with no live
    task; the sweep's second pass re-dispatches it once the lock has timed out,
    while a still-fresh RUNNING lock is left alone."""

    def _running_run(self, *, age):
        return DerivationRun.objects.create(
            recipe_type=self.engine_type,
            recipe_version=self.product.published_digest,
            unit_key=self.unit,
            unit_hash=unit_hash(self.unit),
            status=DerivationRun.Status.RUNNING,
            locked_by="dead-worker",
            locked_at=timezone.now() - age,
        )

    def test_stale_running_unit_is_reclaimed(self):
        from georiva.processing.tasks import sweep_derivations

        self._running_run(age=DerivationRun.LOCK_TIMEOUT + timedelta(minutes=1))

        with patch("georiva.processing.tasks.run_unit_task") as task:
            result = sweep_derivations.apply().get()

        task.delay.assert_called_once()
        self.assertEqual(task.delay.call_args.kwargs["recipe_type"], self.engine_type)
        self.assertEqual(task.delay.call_args.kwargs["unit"], self.unit)
        self.assertEqual(result["reclaimed"], 1)

    def test_fresh_running_unit_is_not_reclaimed(self):
        from georiva.processing.tasks import sweep_derivations

        # Locked a minute ago — well within the timeout, so a live task may still own it.
        self._running_run(age=timedelta(minutes=1))

        with patch("georiva.processing.tasks.run_unit_task") as task:
            sweep_derivations.apply()

        task.delay.assert_not_called()


class ForwardInvalidationTests(TestCase):
    """A changed input invalidates its derived items transitively — walking
    DerivationLink forward through intermediates (A → B → C)."""

    def setUp(self):
        t = datetime(2020, 1, 1, tzinfo=UTC)
        catalog = Catalog.objects.create(organisation=make_organisation(), name="C", slug="c", file_format="geotiff")

        # A: a raw input.
        acol = Collection.objects.create(catalog=catalog, slug="a", name="a")
        self.A = Item.objects.create(collection=acol, time=t)

        # B: internal intermediate derived from A.
        bcol = Collection.objects.create(
            catalog=catalog,
            slug="b",
            name="b",
            visibility=Collection.Visibility.INTERNAL,
        )
        self.B = Item.objects.create(collection=bcol, time=t)
        DerivationRun.objects.create(
            recipe_type="product:2",
            recipe_version="1",
            unit_key={"id": "B"},
            unit_hash=unit_hash({"id": "B"}),
            status=DerivationRun.Status.COMPLETED,
            produced_item=self.B,
        )
        DerivationLink.objects.create(
            derived_item=self.B,
            source_item=self.A,
            recipe_id="product:2",
            recipe_version="1",
            input_hash="hb",
        )

        # C: product derived from B.
        ccol = Collection.objects.create(catalog=catalog, slug="cc", name="cc")
        self.C = Item.objects.create(collection=ccol, time=t)
        DerivationRun.objects.create(
            recipe_type="product:3",
            recipe_version="1",
            unit_key={"id": "C"},
            unit_hash=unit_hash({"id": "C"}),
            status=DerivationRun.Status.COMPLETED,
            produced_item=self.C,
        )
        DerivationLink.objects.create(
            derived_item=self.C,
            source_item=self.B,
            recipe_id="product:3",
            recipe_version="1",
            input_hash="hc",
        )

    def test_changed_input_recomputes_downstream_transitively(self):
        from georiva.processing.invocation import invalidate_downstream

        with patch("georiva.processing.tasks.run_unit_task") as task:
            invalidate_downstream(self.A)

        dispatched = {(c.kwargs["recipe_type"], c.kwargs["unit"]["id"]) for c in task.delay.call_args_list}
        self.assertEqual(dispatched, {("product:2", "B"), ("product:3", "C")})

    def test_invalidating_intermediate_recomputes_only_below_it(self):
        from georiva.processing.invocation import invalidate_downstream

        # Changing B (not A) should recompute C only.
        with patch("georiva.processing.tasks.run_unit_task") as task:
            invalidate_downstream(self.B)

        dispatched = {(c.kwargs["recipe_type"], c.kwargs["unit"]["id"]) for c in task.delay.call_args_list}
        self.assertEqual(dispatched, {("product:3", "C")})
