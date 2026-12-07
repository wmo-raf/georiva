"""Old Timeseries store snapshots expire and their chunks are collected (#913, ADR 0058).

A run written again leaves its old chunks referenced only by the snapshots
before the rewrite. The cleanup job expires snapshots older than the history
(``GEORIVA_TIMESERIES_STORE_SNAPSHOT_RETENTION_DAYS``) and deletes the chunks
nothing left references. What is observed: the objects holding the store's
values (on this small grid, inlined in its manifests), the store's history, and what the Timeseries API still answers.
"""

import os

from django.test import TestCase, override_settings
from django_celery_beat.models import PeriodicTask

from georiva.analysis.timeseries.tests import at
from georiva.config.celery import app
from georiva.core.values.timeseries_store import repository
from georiva.ingestion.models import RunIngestion
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import (
    collect_timeseries_store_garbage,
    setup_timeseries_store_periodic_tasks,
)

from .support import FullZarrCollectionMixin

RUN = at(1, 0)
EXPECTED = [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0)]


class SnapshotExpiryTests(FullZarrCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0})
        self.close_run(RUN)
        self.store = TimeseriesStore.objects.get()
        self.chunks_of_one_write = self.chunk_objects()
        # The run reopens and closes at a higher revision: written again, in new chunks.
        RunIngestion.record_file(self.collection, RUN)
        self.close_run(RUN)
        self.opened.clear()

    def chunk_objects(self) -> set[str]:
        """The objects holding the store's values: its chunks, and the manifests
        holding chunks too small to be objects of their own (as this grid's are)."""
        repo = os.path.join(self.zarr_root, TimeseriesStore.objects.get().repo_path)
        return {
            os.path.join(folder, name)
            for kind in ("chunks", "manifests")
            for folder, _, names in os.walk(os.path.join(repo, kind))
            for name in names
        }

    def history(self) -> list[str]:
        return [info.id for info in repository(self.store.repo_path).ancestry(branch="main")]

    def collect(self):
        collect_timeseries_store_garbage.apply(throw=True)

    @override_settings(GEORIVA_TIMESERIES_STORE_SNAPSHOT_RETENTION_DAYS=0)
    def test_after_a_rewrite_the_chunks_only_expired_snapshots_held_are_gone(self):
        before = self.chunk_objects()
        self.assertGreater(len(before), len(self.chunks_of_one_write))

        self.collect()

        after = self.chunk_objects()
        self.assertEqual(len(after), len(self.chunks_of_one_write))
        self.assertTrue(after < before)
        self.assertEqual(self.values(self.point()), EXPECTED)
        self.assertEqual(self.opened, [])

    def test_snapshots_within_the_history_survive(self):
        history, chunks = self.history(), self.chunk_objects()

        self.collect()

        self.assertEqual(self.history(), history)
        self.assertEqual(self.chunk_objects(), chunks)
        self.assertEqual(self.values(self.point()), EXPECTED)

    @override_settings(GEORIVA_TIMESERIES_STORE_SNAPSHOT_RETENTION_DAYS=0)
    def test_a_store_being_built_is_left_alone(self):
        chunks = self.chunk_objects()
        TimeseriesStore.claim_for_build(self.store.pk, "sweep-1234", force=True)

        self.collect()

        self.assertEqual(self.chunk_objects(), chunks)


class SnapshotExpiryScheduleTests(TestCase):
    def test_the_job_runs_on_the_default_queue_on_a_registered_schedule(self):
        name = "georiva.timeseries_store.tasks.collect_timeseries_store_garbage"
        self.assertEqual(app.tasks[name].queue, "georiva-default")

        setup_timeseries_store_periodic_tasks(sender=app)

        self.assertTrue(PeriodicTask.objects.filter(task=name, enabled=True).exists())
