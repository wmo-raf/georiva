"""Switching a Collection's Timeseries route backfills or retires its store (#910, ADR 0058).

Over the Timeseries API: what it answers, and which COGs it opened to answer.
The store updates a switch dispatches are held in ``self.queued`` and run when
the test says so, one task at a time, as a bookkeeping worker would.
"""

import os
from unittest import mock

from django.test import TestCase

from georiva.analysis.timeseries.tests import at
from georiva.core.models import Collection
from georiva.events.context import ensure_context
from georiva.timeseries_store.models import TimeseriesStore, TimeseriesStoreBuildLog
from georiva.timeseries_store.tasks import update_timeseries_store

from .support import FullZarrCollectionMixin

RUN = at(1, 0)
NEXT = at(2, 0)
BOTH_RUNS = [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0), ("2026-03-02T00", 53.0), ("2026-03-02T06", 63.0)]


def files_under(root) -> list[str]:
    return [os.path.join(folder, name) for folder, _, names in os.walk(root) for name in names]


class SwitchingRouteMixin(FullZarrCollectionMixin):
    """Two closed runs of a Collection on Direct: no store yet."""

    def setUp(self):
        super().setUp()
        self.queued = []
        self.enterContext(
            mock.patch.object(update_timeseries_store, "delay", side_effect=lambda *args: self.queued.append(args))
        )
        self.switch(Collection.TimeseriesRoute.DIRECT)
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0})
        self.close_run(RUN)
        self.add_run(NEXT, {at(2, 0): 50.0, at(2, 6): 60.0})
        self.close_run(NEXT)
        self.opened.clear()

    def switch(self, route) -> None:
        """Save the Collection on ``route``, as its edit form would."""
        self.collection.refresh_from_db()
        self.collection.timeseries_route = route
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.save()

    def run_queued(self) -> int:
        """Run every queued store update, and any it queues in turn; how many ran."""
        ran = 0
        while self.queued:
            self.run_next()
            ran += 1
        return ran

    def run_next(self) -> None:
        """Run the first queued store update, in a chain of its own as a worker would."""
        with ensure_context(actor="test", organisation_id=self.organisation.pk):
            update_timeseries_store.apply(args=self.queued.pop(0), throw=False)


class SwitchingOnTests(SwitchingRouteMixin, TestCase):
    def test_closing_runs_on_direct_keeps_no_store(self):
        self.assertEqual(self.queued, [])
        self.assertFalse(TimeseriesStore.objects.exists())

    def test_right_after_switching_on_series_are_read_directly(self):
        self.switch(Collection.TimeseriesRoute.FULL_ZARR)

        self.assertEqual(self.values(self.point()), BOTH_RUNS)
        self.assertEqual(len(self.opened), 4)

    def test_the_backfill_writes_one_run_per_task_then_series_come_from_the_store(self):
        self.switch(Collection.TimeseriesRoute.FULL_ZARR)

        self.assertEqual(self.run_queued(), 2)
        self.opened.clear()

        self.assertEqual(self.values(self.point()), BOTH_RUNS)
        self.assertEqual(self.opened, [])
        self.assertEqual(TimeseriesStore.objects.get().status, TimeseriesStore.Status.READY)

    def test_a_backfill_part_done_answers_from_the_store_and_cogs_together(self):
        self.switch(Collection.TimeseriesRoute.FULL_ZARR)
        self.run_next()
        self.opened.clear()

        self.assertEqual(self.values(self.point()), BOTH_RUNS)
        self.assertEqual(len(self.opened), 2)

    def test_a_failed_backfill_task_keeps_what_it_wrote_and_the_sweep_finishes_it(self):
        from georiva.timeseries_store import writer
        from georiva.timeseries_store.tasks import sweep_timeseries_stores

        self.switch(Collection.TimeseriesRoute.FULL_ZARR)
        self.run_next()
        with mock.patch.object(writer, "write_run", side_effect=OSError("disk full")):
            self.run_queued()
        self.assertEqual(TimeseriesStore.objects.get().status, TimeseriesStore.Status.FAILED)
        TimeseriesStore.objects.update(retry_after=None)

        with ensure_context(actor="test", organisation_id=self.organisation.pk):
            sweep_timeseries_stores.apply()
        self.run_queued()
        self.opened.clear()

        self.assertEqual(self.values(self.point()), BOTH_RUNS)
        self.assertEqual(self.opened, [])


class SwitchingOffTests(SwitchingRouteMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.switch(Collection.TimeseriesRoute.FULL_ZARR)
        self.run_queued()
        self.opened.clear()

    def test_series_are_read_directly_at_once(self):
        self.switch(Collection.TimeseriesRoute.DIRECT)

        self.assertEqual(self.values(self.point()), BOTH_RUNS)
        self.assertEqual(len(self.opened), 4)

    def test_the_store_is_kept_but_no_longer_updated(self):
        snapshot = TimeseriesStore.objects.get().committed_snapshot_id
        self.switch(Collection.TimeseriesRoute.DIRECT)

        later = at(3, 0)
        self.add_run(later, {at(3, 0): 70.0})
        self.close_run(later)
        self.run_queued()

        store = TimeseriesStore.objects.get()
        self.assertEqual(store.status, TimeseriesStore.Status.BLOCKED)
        self.assertEqual(store.committed_snapshot_id, snapshot)
        self.assertNotIn(later.isoformat(), store.committed_runs)
        self.assertNotEqual(files_under(self.zarr_root), [])

    def test_an_update_queued_before_the_switch_writes_nothing(self):
        later = at(3, 0)
        self.add_run(later, {at(3, 0): 70.0})
        self.close_run(later)
        self.assertEqual(len(self.queued), 1)

        self.switch(Collection.TimeseriesRoute.DIRECT)
        self.run_queued()

        store = TimeseriesStore.objects.get()
        self.assertEqual(store.status, TimeseriesStore.Status.BLOCKED)
        self.assertNotIn(later.isoformat(), store.committed_runs)


class SwitchingOnAgainTests(SwitchingRouteMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.switch(Collection.TimeseriesRoute.FULL_ZARR)
        self.run_queued()
        self.snapshot = TimeseriesStore.objects.get().committed_snapshot_id
        self.switch(Collection.TimeseriesRoute.DIRECT)

    def test_on_off_on_writes_no_run_twice(self):
        self.switch(Collection.TimeseriesRoute.FULL_ZARR)
        self.run_queued()
        self.opened.clear()

        store = TimeseriesStore.objects.get()
        self.assertEqual(store.status, TimeseriesStore.Status.READY)
        self.assertEqual(store.committed_snapshot_id, self.snapshot)
        self.assertEqual(sum(TimeseriesStoreBuildLog.objects.values_list("runs_written", flat=True)), 2)
        self.assertEqual(self.values(self.point()), BOTH_RUNS)
        self.assertEqual(self.opened, [])

    def test_switching_on_again_writes_only_the_runs_closed_while_off(self):
        later = at(3, 0)
        self.add_run(later, {at(3, 0): 70.0})
        self.close_run(later)

        self.switch(Collection.TimeseriesRoute.FULL_ZARR)
        self.assertEqual(self.run_queued(), 1)
        self.opened.clear()

        self.assertEqual(self.values(self.point()), [*BOTH_RUNS, ("2026-03-03T00", 73.0)])
        self.assertEqual(self.opened, [])
        self.assertEqual(sum(TimeseriesStoreBuildLog.objects.values_list("runs_written", flat=True)), 3)

    def test_after_the_store_was_deleted_switching_on_builds_it_afresh(self):
        TimeseriesStore.objects.get().discard()
        self.assertEqual(files_under(self.zarr_root), [])

        self.switch(Collection.TimeseriesRoute.FULL_ZARR)
        self.assertEqual(self.run_queued(), 2)
        self.opened.clear()

        self.assertEqual(self.values(self.point()), BOTH_RUNS)
        self.assertEqual(self.opened, [])
