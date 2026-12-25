"""Who may settle a Timeseries store as its update ends, and how long its lock is held (#1081)."""

import uuid
from datetime import timedelta
from unittest import mock

from django.test import TestCase
from django.utils import timezone

from georiva.analysis.timeseries.tests import at
from georiva.events.context import new_context
from georiva.events.tasks import context_to_headers
from georiva.timeseries_store import writer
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
