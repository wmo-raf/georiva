"""Changing a Timeseries store's tile rewrites the store (#915, ADR 0058).

Over the Timeseries API: after the rewrite the store answers the same values
without opening a COG, in the new shape; a rewrite that has not landed leaves
the store answering from the snapshot it had. A rewrite writes one run (or
period) per update task, like a backfill (#910).
"""

from unittest import mock

import zarr
from django.test import TestCase

from georiva.analysis.timeseries.tests import at
from georiva.core.values.timeseries_store import repository
from georiva.timeseries_store import writer
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import sweep_timeseries_stores

from .support import FullZarrCollectionMixin

RUN = at(1, 0)
LATER = at(2, 0)
SERIES = [
    ("2026-03-01T00", 13.0),
    ("2026-03-01T06", 23.0),
    ("2026-03-01T12", 33.0),
    ("2026-03-02T00", 43.0),
    ("2026-03-02T06", 53.0),
    ("2026-03-02T12", 63.0),
]


class ChunkOverrideRewriteTests(FullZarrCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0, at(1, 12): 30.0})
        self.close_run(RUN)
        self.add_run(LATER, {at(2, 0): 40.0, at(2, 6): 50.0, at(2, 12): 60.0})
        self.close_run(LATER)
        self.store = TimeseriesStore.objects.get(collection=self.collection)
        self.dispatched.clear()
        self.opened.clear()

    def override(self, height, width):
        self.collection.timeseries_tile_height, self.collection.timeseries_tile_width = height, width
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.save()
        self.store.refresh_from_db()
        self.opened.clear()

    def chunks(self) -> tuple:
        session = repository(self.store.repo_path).readonly_session(snapshot_id=self.store.committed_snapshot_id)
        return zarr.open_group(session.store, mode="r")["t2"].chunks

    def test_before_any_override_the_store_has_the_automatic_shape(self):
        self.assertEqual(self.store.chunk_shape, [1, 3, 10, 10])
        self.assertEqual(self.values(self.point()), SERIES)

    def test_after_an_override_the_values_are_unchanged_and_the_new_shape_recorded(self):
        self.override(5, 4)

        self.assertEqual(len(self.dispatched), 2, "one update task per run")
        self.assertEqual(self.store.status, TimeseriesStore.Status.READY)
        self.assertEqual(self.store.chunk_shape, [1, 3, 5, 4])
        self.assertEqual(self.chunks(), (1, 3, 5, 4))
        self.assertEqual(self.store.committed(), {RUN: 0, LATER: 0})
        self.assertEqual(self.values(self.point()), SERIES)
        self.assertEqual(self.opened, [])

    def test_halfway_through_a_rewrite_the_store_answers_from_the_snapshot_it_had(self):
        from georiva.timeseries_store.tasks import update_timeseries_store

        snapshot = self.store.committed_snapshot_id
        first = []

        def first_task_only(*args):
            first.append(args)
            if len(first) == 1:
                update_timeseries_store.apply(args=args, throw=False)

        with mock.patch.object(update_timeseries_store, "delay", side_effect=first_task_only):
            self.override(5, 4)

        self.assertEqual(len(first), 2, "the first run's task queued the second")
        self.assertEqual(self.store.committed_snapshot_id, snapshot)
        self.assertEqual(self.store.chunk_shape, [1, 3, 10, 10])
        self.assertEqual(len(self.store.rewrite["done"]), 1)
        self.assertEqual(self.values(self.point()), SERIES)
        self.assertEqual(self.opened, [])

    def test_a_run_closing_during_a_rewrite_is_written_by_it(self):
        write = writer._write_run_into
        calls = []

        def fail_the_second(*args, **kwargs):
            calls.append(args)
            if len(calls) == 2:
                raise OSError("bucket went away")
            return write(*args, **kwargs)

        with mock.patch.object(writer, "_write_run_into", side_effect=fail_the_second):
            self.override(5, 4)
        self.assertEqual(len(self.store.rewrite["done"]), 1)
        third = at(3, 0)
        self.add_run(third, {at(3, 0): 70.0, at(3, 6): 80.0, at(3, 12): 90.0})
        self.close_run(third)
        self.store.refresh_from_db()
        self.opened.clear()

        self.assertEqual(self.store.chunk_shape, [1, 3, 5, 4])
        self.assertEqual(self.store.rewrite, {})
        self.assertEqual(self.values(self.point())[-1], ("2026-03-03T12", 93.0))
        self.assertEqual(self.opened, [])

    def test_clearing_the_override_goes_back_to_the_automatic_shape(self):
        self.override(5, 4)
        self.override(None, None)

        self.assertEqual(self.store.chunk_shape, [1, 3, 10, 10])
        self.assertEqual(self.chunks(), (1, 3, 10, 10))
        self.assertEqual(self.values(self.point()), SERIES)

    def test_saving_the_collection_without_changing_the_override_rewrites_nothing(self):
        snapshot = self.store.committed_snapshot_id
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.save()

        self.assertEqual(self.dispatched, [])
        self.store.refresh_from_db()
        self.assertEqual(self.store.committed_snapshot_id, snapshot)

    def test_a_run_closing_after_the_override_is_written_in_the_new_shape(self):
        self.override(5, 4)
        third = at(3, 0)
        self.add_run(third, {at(3, 0): 70.0, at(3, 6): 80.0, at(3, 12): 90.0})
        self.close_run(third)
        self.store.refresh_from_db()
        self.opened.clear()

        self.assertEqual(self.chunks(), (1, 3, 5, 4))
        self.assertEqual(self.values(self.point())[-1], ("2026-03-03T12", 93.0))
        self.assertEqual(self.opened, [])

    def test_a_rewrite_that_fails_leaves_the_store_answering_from_the_snapshot_it_had(self):
        snapshot = self.store.committed_snapshot_id
        with mock.patch.object(writer, "_write_run_into", side_effect=OSError("bucket went away")):
            self.override(5, 4)

        self.assertEqual(self.store.status, TimeseriesStore.Status.FAILED)
        self.assertEqual(self.store.committed_snapshot_id, snapshot)
        self.assertEqual(self.store.chunk_shape, [1, 3, 10, 10])
        self.assertEqual(self.values(self.point()), SERIES)
        self.assertEqual(self.opened, [])

    def test_the_sweep_finishes_a_rewrite_that_failed(self):
        with mock.patch.object(writer, "_write_run_into", side_effect=OSError("bucket went away")):
            self.override(5, 4)
        self.store.reset_backoff()  # past its backoff
        with self.captureOnCommitCallbacks(execute=True):
            sweep_timeseries_stores.apply()
        self.store.refresh_from_db()

        self.assertEqual(self.store.chunk_shape, [1, 3, 5, 4])
        self.assertEqual(self.values(self.point()), SERIES)
