"""A store deleted while a build writes it leaves nothing that stops the next one (#1081, ADR 0058 §16).

A build in flight goes on putting chunks for a while after its store is
deleted: after the admin's own delete, and after the task the record's delete
queues, whichever ran first.
"""

import os
from datetime import timedelta
from unittest import mock

from django.test import TestCase

from georiva.analysis.timeseries.tests import at
from georiva.core.models import Collection
from georiva.events.context import ensure_context
from georiva.timeseries_store import writer
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import delete_timeseries_store_repository, update_timeseries_store

from .support import FullZarrCollectionMixin

FIRST, SECOND = at(1, 0), at(2, 0)


def steps(run, base) -> dict:
    """Hourly steps enough that a chunk is an object of its own, not kept inside Icechunk's manifest."""
    return {run + timedelta(hours=hour): base + hour * 0.37 for hour in range(24)}


def files_under(root) -> list[str]:
    return [os.path.join(folder, name) for folder, _, names in os.walk(root) for name in names]


class DeletedWhileBuildingTests(FullZarrCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.add_run(FIRST, steps(FIRST, 10.0))
        self.close_run(FIRST)
        self.add_run(SECOND, steps(SECOND, 40.0))
        self.queued = []
        self.enterContext(
            mock.patch.object(
                delete_timeseries_store_repository, "delay", side_effect=lambda *args: self.queued.append(args)
            )
        )

    def set_route(self, route):
        self.collection.refresh_from_db()
        self.collection.timeseries_route = route
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.save()

    def run_queued_deletes(self):
        while self.queued:
            delete_timeseries_store_repository.apply(args=self.queued.pop(0), throw=True)

    def close_second_run(self, meanwhile):
        """Write the second run; ``meanwhile`` runs once, just before the build puts the run's chunks."""
        variable_array, pending = writer.variable_array, [meanwhile]

        def interrupted(*args, **kwargs):
            if pending:
                pending.pop()()
            return variable_array(*args, **kwargs)

        # Queued as the run closes, and run after: what is committed meanwhile runs its own callbacks, once.
        with mock.patch.object(update_timeseries_store, "delay") as queued:
            self.close_run(SECOND)
        with mock.patch.object(writer, "variable_array", interrupted), ensure_context(actor="system:test"):
            update_timeseries_store.apply(args=queued.call_args.args, throw=True)
        self.assertEqual(pending, [], "the build never got as far as writing")

    def discard(self):
        self.set_route(Collection.TimeseriesRoute.DIRECT)
        with self.captureOnCommitCallbacks(execute=True):
            TimeseriesStore.objects.get(collection=self.collection).discard()

    def assert_built_with_both_runs(self):
        store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertEqual((store.status, store.error), (TimeseriesStore.Status.READY, ""))
        self.assertEqual(set(store.committed()), {FIRST, SECOND})

    def test_the_store_is_built_again_though_the_queued_delete_ran_first(self):
        def discarded():
            self.discard()
            self.run_queued_deletes()

        self.close_second_run(discarded)
        self.set_route(Collection.TimeseriesRoute.FULL_ZARR)

        self.assert_built_with_both_runs()

    def test_what_the_build_left_behind_is_deleted(self):
        def discarded():
            self.discard()
            self.run_queued_deletes()

        self.close_second_run(discarded)
        self.run_queued_deletes()

        self.assertEqual(files_under(self.zarr_root), [])

    def test_what_the_build_left_behind_is_deleted_when_its_collection_was_deleted(self):
        def deleted():
            with self.captureOnCommitCallbacks(execute=True):
                TimeseriesStore.objects.get(collection=self.collection).delete()
            self.run_queued_deletes()

        self.close_second_run(deleted)
        self.run_queued_deletes()

        self.assertEqual(files_under(self.zarr_root), [])

    def test_a_store_made_while_the_old_build_still_writes_is_its_own(self):
        """Switched back at once: the old build's leavings and their delete never touch the new store."""

        def replaced():
            self.discard()
            self.set_route(Collection.TimeseriesRoute.FULL_ZARR)

        self.close_second_run(replaced)
        self.close_run(SECOND)
        self.run_queued_deletes()

        self.assert_built_with_both_runs()
        store = TimeseriesStore.objects.get(collection=self.collection)
        kept = os.path.join(self.zarr_root, store.repo_path)
        self.assertEqual([path for path in files_under(self.zarr_root) if not path.startswith(kept)], [])
        self.opened.clear()
        self.assertEqual(len(self.values(self.point())), 48)
        self.assertEqual(self.opened, [], "read from the store, whole")
