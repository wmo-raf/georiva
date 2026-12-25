"""A Timeseries store holds exactly the runs that exist, whole, whatever changes meanwhile (#1081, ADR 0058).

Store updates are held and run one task at a time, as a bookkeeping worker would.
"""

from unittest import mock

import numpy as np
from django.test import TestCase
from django.utils import timezone

from georiva.analysis.timeseries.tests import at
from georiva.core.models import Item
from georiva.core.values.timeseries_store import REFERENCE_TIME, epoch_seconds, repository
from georiva.events.context import ensure_context
from georiva.ingestion.models import RunIngestion
from georiva.timeseries_store import writer
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import sweep_timeseries_stores, update_timeseries_store

from .support import FullZarrCollectionMixin
from .test_revision_and_retention import store_root

RUNS = [at(1, 0), at(2, 0), at(3, 0)]
SERIES = [("2026-03-01T00", 13.0), ("2026-03-02T00", 23.0), ("2026-03-03T00", 33.0)]


class HeldUpdatesMixin(FullZarrCollectionMixin):
    def setUp(self):
        super().setUp()
        self.queued = []
        self.enterContext(
            mock.patch.object(update_timeseries_store, "delay", side_effect=lambda *args: self.queued.append(args))
        )

    def drain(self, at_most: int = 15) -> int:
        """Run the queued store updates, and those they queue, up to ``at_most``; how many ran."""
        ran = 0
        while self.queued and ran < at_most:
            with ensure_context(actor="test", organisation_id=self.organisation.pk):
                update_timeseries_store.apply(args=self.queued.pop(0), throw=False)
            ran += 1
        self.opened.clear()
        return ran

    def save(self, instance, **fields) -> None:
        for name, value in fields.items():
            setattr(instance, name, value)
        with self.captureOnCommitCallbacks(execute=True):
            instance.save()

    def sweep(self) -> None:
        TimeseriesStore.objects.update(retry_after=None)  # past its backoff
        sweep_timeseries_stores.apply(throw=True)

    @property
    def store(self) -> TimeseriesStore:
        return TimeseriesStore.objects.get(collection=self.collection)


class ThreeRunsMixin(HeldUpdatesMixin):
    def setUp(self):
        super().setUp()
        for base, run in enumerate(RUNS, start=1):
            self.add_run(run, {run: 10.0 * base})
            self.close_run(run)
        self.drain()


class VariableLeftOutDuringARewriteTests(ThreeRunsMixin, TestCase):
    def test_left_out_and_kept_again_during_a_rewrite_it_misses_no_run(self):
        self.save(self.collection, timeseries_tile_height=5, timeseries_tile_width=4)
        self.drain(1)
        self.save(self.variable, in_timeseries_store=False)
        self.drain(1)
        self.save(self.variable, in_timeseries_store=True)
        self.drain()

        self.assertEqual(self.values(self.point()), SERIES)
        self.assertEqual(self.opened, [])
        self.assertEqual(self.store.chunk_shape, [1, 1, 5, 4])


class DeletedRunTests(ThreeRunsMixin, TestCase):
    def delete_run(self, run) -> None:
        """Delete the run's items as an admin does (``core.item_deletion``)."""
        with self.captureOnCommitCallbacks(execute=True):
            Item.objects.filter(collection=self.collection, reference_time=run).delete()
            RunIngestion.items_deleted(self.collection, [run])

    def assert_dropped(self, run) -> None:
        self.assertNotIn(run, self.store.committed())
        self.assertNotIn(run.isoformat(), self.store.committed_run_assets)
        root = store_root(self.collection)
        index = list(root[REFERENCE_TIME][:]).index(epoch_seconds(run))
        self.assertTrue(np.isnan(root["t2"][index]).all())

    def test_a_run_an_admin_deleted_is_dropped_from_the_store(self):
        self.delete_run(RUNS[0])
        self.assertEqual(self.drain(), 1)

        self.assert_dropped(RUNS[0])
        self.assertEqual(set(self.store.committed()), set(RUNS[1:]))
        self.assertEqual(self.values(self.point()), SERIES[1:])
        self.assertEqual(self.opened, [])

    def test_the_sweep_drops_a_run_whose_own_update_was_lost(self):
        self.delete_run(RUNS[0])
        self.queued.clear()
        TimeseriesStore.objects.update(status=TimeseriesStore.Status.READY, locked_by="", locked_at=None)

        self.sweep()
        self.drain()

        self.assert_dropped(RUNS[0])

    def test_a_deleted_run_ingested_again_is_written_again(self):
        self.delete_run(RUNS[0])
        self.drain()
        self.add_run(RUNS[0], {RUNS[0]: 50.0})
        self.close_run(RUNS[0])
        self.drain()

        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 53.0), *SERIES[1:]])
        self.assertEqual(self.opened, [])


class CrashFinishingARewriteTests(ThreeRunsMixin, TestCase):
    def crash_when(self, crashes):
        real = writer.update

        def update(store, fields):
            if fields.get("rewrite") == {}:
                crashes()
            return real(store, fields)

        return mock.patch.object(writer, "update", side_effect=update)

    def test_a_database_lost_as_a_rewrite_finishes_does_not_leave_the_store_failing(self):
        def lost():
            raise OSError("database went away")

        with self.crash_when(lost):
            self.save(self.collection, timeseries_tile_height=5, timeseries_tile_width=4)
            self.drain()
        self.assertEqual(self.store.status, TimeseriesStore.Status.FAILED)

        self.sweep()
        self.drain()

        self.assert_rewritten()

    def test_a_store_already_left_without_its_rewrite_branch_is_rewritten_afresh(self):
        self.save(self.collection, timeseries_tile_height=5, timeseries_tile_width=4)
        self.drain(1)
        repository(self.store.repo_path).delete_branch(writer.REWRITE_BRANCH)
        self.drain()
        self.sweep()
        self.drain()

        self.assert_rewritten()

    def test_a_branch_left_behind_by_a_finished_rewrite_is_collected(self):
        repo = repository(self.store.repo_path)
        repo.create_branch(writer.REWRITE_BRANCH, self.store.committed_snapshot_id)

        writer.collect_garbage(self.store, timezone.now())

        self.assertEqual(set(repository(self.store.repo_path).list_branches()), {"main"})
        self.assertEqual(self.values(self.point()), SERIES)

    def assert_rewritten(self) -> None:
        store = self.store
        self.assertEqual((store.status, store.error), (TimeseriesStore.Status.READY, ""))
        self.assertEqual(store.rewrite, {})
        self.assertEqual(store.chunk_shape, [1, 1, 5, 4])
        self.assertEqual(self.values(self.point()), SERIES)
        self.assertEqual(self.opened, [])
