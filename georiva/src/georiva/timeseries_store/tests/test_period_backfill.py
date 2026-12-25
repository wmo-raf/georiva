"""A period store backfills one Variable without touching what it holds of the others,
and stops when nothing is left to write (#1081, ADR 0058)."""

from datetime import UTC, datetime
from unittest import mock

from django.test import TestCase

from georiva.core.models import Item, Variable
from georiva.timeseries_store.tasks import update_timeseries_store

from .test_period_series import EVERY_VALUE, PeriodCollectionMixin
from .test_revision_and_retention import SWEPT, replace

MAY, JUNE, JULY = (datetime(2024, month, 1, tzinfo=UTC) for month in (5, 6, 7))


def make_humidity(test) -> Variable:
    """``rh``, beside ``t2``; left out of the store."""
    return Variable.objects.create(
        collection=test.collection,
        name="Humidity",
        slug="rh",
        source_unit=test.variable.source_unit,
        unit=test.variable.unit,
        value_min=0,
        value_max=100,
        in_timeseries_store=False,
    )


class PeriodBackfillTests(PeriodCollectionMixin, TestCase):
    """2024 and 2025 are committed with ``t2``; ``rh`` starts left out."""

    def setUp(self):
        super().setUp()
        self.rh = make_humidity(self)

    def keep_humidity(self):
        with mock.patch("django.utils.timezone.now", return_value=SWEPT):
            self.rh.in_timeseries_store = True
            with self.captureOnCommitCallbacks(execute=True):
                self.rh.save()
        self.opened.clear()

    def humidity(self):
        return self.values(self.point(variable="nwp/surface/rh"))

    def test_a_kept_variable_is_read_from_the_store_beside_the_others(self):
        self.add_step(JUNE, 1.0, variable=self.rh)
        self.sweep(SWEPT)

        self.keep_humidity()

        self.assertEqual(self.humidity(), [("2024-06-01T00", 4.0)])
        self.assertEqual(self.opened, [])
        self.assertEqual(self.values(self.point()), EVERY_VALUE)
        self.assertEqual(sorted(self.opened), self.cogs(2026))

    def test_a_step_replaced_before_the_backfill_is_not_answered_with_its_old_value(self):
        self.add_step(JUNE, 1.0, variable=self.rh)
        self.sweep(SWEPT)
        replace(self, self.steps[JUNE], 60.0)

        self.keep_humidity()

        self.assertEqual(self.values(self.point()), [("2024-06-01T00", 63.0), *EVERY_VALUE[1:]])
        self.assertEqual(sorted(self.opened), self.cogs(2026), "the revised period was rewritten")
        self.assertEqual(self.humidity(), [("2024-06-01T00", 4.0)])

    def test_a_step_arriving_late_before_the_backfill_shifts_no_other(self):
        self.add_step(JUNE, 1.0, variable=self.rh)
        self.sweep(SWEPT)
        self.add_step(MAY, 5.0)

        self.keep_humidity()

        self.assertEqual(self.values(self.point()), [("2024-05-01T00", 8.0), *EVERY_VALUE])

    def test_a_variable_with_steps_of_its_own_shifts_no_other(self):
        """Nothing is revised: ``rh``'s May was there when 2024 was committed, and has no slot in it."""
        self.add_step(MAY, 1.0, variable=self.rh)
        self.sweep(SWEPT)

        self.keep_humidity()

        self.assertEqual(self.values(self.point()), EVERY_VALUE)
        self.assertEqual(sorted(self.opened), self.cogs(2026))
        self.opened.clear()
        self.assertEqual(self.humidity(), [("2024-05-01T00", 4.0)])
        self.assertEqual(self.opened, [])

    def test_a_revision_undone_after_the_backfill_passed_it_over_loses_no_value(self):
        """2024 is back to the files it was committed over, but it was never written with ``rh``."""
        self.add_step(JUNE, 1.0, variable=self.rh)
        self.sweep(SWEPT)
        self.add_step(MAY, 5.0)
        with mock.patch("georiva.timeseries_store.periods.next_period", return_value=None):
            self.keep_humidity()  # the backfill alone: the update stops before it rewrites 2024
        with mock.patch.object(update_timeseries_store, "delay"), self.captureOnCommitCallbacks(execute=True):
            Item.objects.filter(collection=self.collection, time=MAY).delete()

        self.assertEqual(self.humidity(), [("2024-06-01T00", 4.0)])
