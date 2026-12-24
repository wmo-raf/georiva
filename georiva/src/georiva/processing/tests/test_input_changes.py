"""An input added, removed or corrected makes what was derived from it again (#1078, bugs 1 and 3).

The inputs are published as ingestion publishes them: no Asset of theirs has a checksum.
"""

import hashlib

import numpy as np

from georiva.core import values
from georiva.core.models import Asset, Item
from georiva.processing.engine import _transform
from georiva.processing.invocation import sweep_stale_units
from georiva.processing.models import DerivationLink, DerivationRun

from .workflow_data import BOUNDS, DAYS, HEIGHT, WIDTH, LiveMeanTemperature


class _Fixture(LiveMeanTemperature):
    def publish(self, n, kelvin):
        """Day ``n`` (0-based) published at ``kelvin`` everywhere — again, if it is there."""
        item, _ = Item.objects.get_or_create(
            collection=self.collection, time=DAYS[n], defaults={"bounds": BOUNDS, "width": WIDTH, "height": HEIGHT}
        )
        self.materializer.materialize_variable(
            item=item,
            variable=self.variable,
            data=np.full((HEIGHT, WIDTH), kelvin, dtype="float32"),
            bounds=BOUNDS,
            crs="EPSG:4326",
            timestamp=DAYS[n],
        )
        return item

    def mean(self):
        """The output's value, in °C, at a place no day misses."""
        asset = Asset.objects.get(item__collection__derived_by=self.engine_type)
        with values.session() as session:
            return float(session.field(asset).data[2, 2])


class InputsNoticedTests(_Fixture):
    def test_the_inputs_have_no_checksum(self):
        self.assertEqual(set(Asset.objects.filter(item__in=self.items).values_list("checksum", flat=True)), {""})

    def test_a_deleted_input_is_taken_out_of_the_output(self):
        self.run_unit()
        self.items[2].delete()

        self.assertEqual(self.run_unit(reason="input_deleted").status, "completed")
        self.assertAlmostEqual(self.mean(), 271.5 - 273.15, places=3)

    def test_an_output_whose_inputs_are_all_deleted_is_retracted(self):
        made = self.run_unit()
        Item.objects.filter(collection=self.collection).delete()

        self.assertEqual(self.run_unit(reason="input_deleted").status, "retracted")
        self.assertFalse(Item.objects.filter(pk=made.item_id).exists())

    def test_the_sweep_adds_an_input_that_came_late(self):
        self.items[2].delete()
        self.run_unit()
        self.publish(2, 273.0)

        self.assertEqual(sweep_stale_units(dispatch=False), 1)
        self.assertAlmostEqual(self.mean(), 272.0 - 273.15, places=3)
        self.assertEqual(sweep_stale_units(dispatch=False), 0)

    def test_the_sweep_takes_up_a_corrected_input(self):
        self.run_unit()
        self.publish(2, 276.0)

        self.assertEqual(sweep_stale_units(dispatch=False), 1)
        self.assertAlmostEqual(self.mean(), 273.0 - 273.15, places=3)

    def test_an_input_deleted_and_brought_back_is_read_again(self):
        self.run_unit()
        self.items[2].delete()
        back = self.publish(2, 276.0)

        self.assertEqual(self.run_unit().status, "completed")
        self.assertAlmostEqual(self.mean(), 273.0 - 273.15, places=3)
        self.assertTrue(DerivationLink.objects.filter(source_item=back).exists())

    def test_nothing_changed_is_nothing_to_do(self):
        self.run_unit()

        self.assertEqual(self.run_unit().status, "skipped")
        self.assertEqual(sweep_stale_units(dispatch=False), 0)

    def test_an_output_deleted_on_its_own_is_not_made_again_by_the_sweep(self):
        """Retention deletes a past output while its inputs may stay; an admin's delete re-runs its unit itself."""
        made = self.run_unit()
        Item.objects.filter(pk=made.item_id).delete()
        self.publish(2, 276.0)

        self.assertEqual(sweep_stale_units(dispatch=False), 0)


class CorrectedWhileRunningTests(_Fixture):
    def test_a_correction_arriving_while_its_unit_runs_is_taken_up_by_the_sweep(self):
        from unittest import mock

        from georiva.processing.products import mark_linked_outputs_stale

        self.run_unit()
        self.publish(0, 274.0)
        refused = []

        def corrected_once_read(product, unit, resolved):
            """The third day is corrected once this attempt has read it: its own unit is refused the lock."""
            made = _transform(product, unit, resolved)
            mark_linked_outputs_stale([self.publish(2, 276.0)])
            refused.append(self.run_unit(reason="input_stale").status)
            return made

        with mock.patch("georiva.processing.engine._transform", side_effect=corrected_once_read):
            self.assertEqual(self.run_unit(reason="input_stale").status, "completed")
        self.assertEqual(refused, ["locked"])
        self.assertAlmostEqual(self.mean(), (274 + 272 + 273) / 3 - 273.15, places=3)

        self.assertEqual(sweep_stale_units(dispatch=False), 1)
        self.assertAlmostEqual(self.mean(), 274.0 - 273.15, places=3)
        self.assertEqual(DerivationRun.objects.get().status, DerivationRun.Status.COMPLETED)


class MadeBeforeInputsWereTrackedTests(_Fixture):
    """An output whose hash is of its inputs' checksums, as every one was before #1078: of a COG, of nothing."""

    def setUp(self):
        super().setUp()
        self.made = Item.objects.get(pk=self.run_unit().item_id)
        self.product.refresh_from_db()
        self.old = hashlib.sha256(f"|{self.product.published_digest}".encode()).hexdigest()
        self.made.properties["derivation"]["input_hash"] = self.old
        self.made.save()
        DerivationRun.objects.update(input_hash=self.old)
        DerivationLink.objects.update(input_hash=self.old)

    def swept(self):
        attempts = DerivationRun.objects.get().attempts
        sweep_stale_units(dispatch=False)
        return DerivationRun.objects.get().attempts - attempts

    def test_one_its_lineage_shows_is_current_is_not_made_again(self):
        self.assertEqual(self.swept(), 0)

        recorded = DerivationRun.objects.get().input_hash
        self.assertNotEqual(recorded, self.old)
        self.made.refresh_from_db()
        self.assertEqual(self.made.properties["derivation"]["input_hash"], recorded)
        self.assertEqual(set(DerivationLink.objects.values_list("input_hash", flat=True)), {recorded})
        self.assertEqual(self.run_unit().status, "skipped")

    def test_one_an_input_was_added_to_is_made_again(self):
        self.items[2].delete()
        self.publish(2, 276.0)

        self.assertEqual(self.swept(), 1)
        self.assertAlmostEqual(self.mean(), 273.0 - 273.15, places=3)

    def test_one_an_input_of_was_corrected_is_made_again(self):
        self.publish(2, 276.0)

        self.assertEqual(self.swept(), 1)
        self.assertAlmostEqual(self.mean(), 273.0 - 273.15, places=3)

    def test_one_with_no_input_left_is_retracted(self):
        Item.objects.filter(collection=self.collection).delete()

        self.assertEqual(self.swept(), 1)
        self.assertFalse(Item.objects.filter(pk=self.made.pk).exists())

    def test_one_marked_stale_is_made_again(self):
        self.made.properties["derivation"]["input_hash"] = ""
        self.made.save()

        self.assertEqual(self.swept(), 1)
