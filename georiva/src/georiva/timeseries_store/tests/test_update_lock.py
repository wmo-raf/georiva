"""Who may settle a Timeseries store as its update ends, and how long its lock is held (#1081)."""

import uuid
from datetime import timedelta
from unittest import mock

from django.test import TestCase
from django.utils import timezone

from georiva.analysis.timeseries.tests import at
from georiva.core.models import Collection
from georiva.core.values.timeseries_store import repository
from georiva.events.context import new_context
from georiva.events.tasks import context_to_headers
from georiva.timeseries_store import refusals, writer
from georiva.timeseries_store.models import TimeseriesStore, TimeseriesStoreBuildLog
from georiva.timeseries_store.tasks import collect_timeseries_store_garbage, update_timeseries_store

from .support import FullZarrCollectionMixin

RUN = at(1, 0)


class UpdateLockTests(FullZarrCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0})
        self.close_run(RUN)
        self.store = TimeseriesStore.objects.get()
        self.dispatched.clear()

    def run_update(self):
        """The update task as a worker runs it, claimed first."""
        TimeseriesStore.claim_for_build(self.store.pk, "sweep-1", force=True)
        return update_timeseries_store.apply(
            args=(self.store.pk, "sweep-1"),
            task_id=str(uuid.uuid4()),
            headers=context_to_headers(new_context(actor="system:test")),
            throw=False,
        )

    def lose_claim(self):
        """The sweep takes the quiet claim back, and a replacement starts."""
        TimeseriesStore.objects.filter(pk=self.store.pk).update(locked_at=timezone.now() - timedelta(minutes=5))
        TimeseriesStore.reset_stale_locks()
        TimeseriesStore.claim_for_build(self.store.pk, "sweep-2")
        TimeseriesStore.objects.get(pk=self.store.pk).refresh_build_lock("celery-2")

    def assertReplacementUntouched(self):
        self.store.refresh_from_db()
        self.assertEqual(self.store.status, TimeseriesStore.Status.BUILDING)
        self.assertEqual(self.store.locked_by, "celery-2")
        self.assertTrue(self.store.lock_is_live)
        self.assertEqual(self.dispatched, [])

    def test_an_update_that_lost_its_claim_leaves_the_store_to_its_replacement(self):
        with mock.patch.object(writer, "bring_up_to_date", side_effect=lambda *a, **k: self.lose_claim()):
            result = self.run_update()

        self.assertTrue(result.successful())
        self.assertReplacementUntouched()

    def test_an_update_that_fails_after_losing_its_claim_does_not_fail_its_replacement(self):
        def lose_and_fail(*args, **kwargs):
            self.lose_claim()
            raise RuntimeError("the commit conflicted")

        with mock.patch.object(writer, "bring_up_to_date", side_effect=lose_and_fail):
            self.run_update()

        self.assertReplacementUntouched()

    def lose_claim_while_writing(self):
        """The update loses its claim as it puts its first tiles; the record and the repository's branches before."""
        variable_array, pending = writer.variable_array, [self.lose_claim]

        def interrupted(*args, **kwargs):
            if pending:
                pending.pop()()
            return variable_array(*args, **kwargs)

        before = self.state()
        with mock.patch.object(writer, "variable_array", interrupted):
            result = self.run_update()
        self.assertEqual(pending, [], "the build never got as far as writing")
        self.assertTrue(result.successful())
        self.assertReplacementUntouched()
        return before

    def state(self):
        repo = repository(self.store.repo_path)
        fields = ("committed_runs", "committed_run_assets", "committed_snapshot_id", "chunk_shape", "refused")
        record = TimeseriesStore.objects.filter(pk=self.store.pk).values(*fields).get()
        return record, repo.lookup_branch("main")

    def test_an_update_that_loses_its_claim_while_writing_commits_and_records_nothing(self):
        self.add_run(at(2, 0), {at(2, 0): 30.0})
        with mock.patch.object(update_timeseries_store, "delay"):
            self.close_run(at(2, 0))
        TimeseriesStore.objects.filter(pk=self.store.pk).update(status="stale", locked_by="", locked_at=None)

        before = self.lose_claim_while_writing()

        self.assertEqual(self.state(), before)

    def test_nor_does_a_rewrite(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_tile_height=5, timeseries_tile_width=5)

        before = self.lose_claim_while_writing()

        self.assertEqual(self.state(), before)
        self.assertEqual(self.store.rewrite["done"], {})

    def test_one_that_cannot_read_a_file_after_losing_its_claim_notes_nothing(self):
        self.add_run(at(2, 0), {at(2, 0): 30.0})
        with mock.patch.object(update_timeseries_store, "delay"):
            self.close_run(at(2, 0))
        TimeseriesStore.objects.filter(pk=self.store.pk).update(status="stale", locked_by="", locked_at=None)
        before = self.state()

        def lose_and_fail(*args, **kwargs):
            self.lose_claim()
            raise refusals.Unwritable("a file is not in storage")

        with mock.patch.object(writer, "read_fields", side_effect=lose_and_fail):
            self.run_update()

        self.assertReplacementUntouched()
        self.assertEqual(self.state(), before)

    def test_the_store_is_settled_before_its_size_is_measured(self):
        """Measuring lists every object of the store, and nothing beats its lock meanwhile."""
        seen = []

        def measure(store):
            seen.append(TimeseriesStore.objects.get(pk=store.pk).status)
            return 1234

        with mock.patch.object(writer, "repo_size", side_effect=measure):
            self.run_update()

        self.assertEqual(seen, [TimeseriesStore.Status.READY])
        self.store.refresh_from_db()
        self.assertEqual(self.store.size_bytes, 1234)
        self.assertEqual(self.store.status, TimeseriesStore.Status.READY)

    def test_the_cleanup_deletes_build_attempts_past_their_retention(self):
        recent = TimeseriesStoreBuildLog.objects.get()
        old = TimeseriesStoreBuildLog.record(
            self.store,
            TimeseriesStoreBuildLog.Kind.BUILD,
            TimeseriesStoreBuildLog.Outcome.SUCCESS,
            timezone.now() - TimeseriesStoreBuildLog.RETENTION - timedelta(days=1),
        )

        collect_timeseries_store_garbage.apply(throw=True)

        kept = set(TimeseriesStoreBuildLog.objects.values_list("pk", flat=True))
        self.assertIn(recent.pk, kept)
        self.assertNotIn(old.pk, kept)
