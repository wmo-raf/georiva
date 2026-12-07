"""A forecast store's chunk holds one run's steps whole, whatever steps later runs bring (ADR 0058).

The chunk's step extent is chosen when the store is first written. A later run
with a step the store does not hold widens it: the store is rewritten (#915)
with every step in one chunk per run, in step order, and answers the same
values it did.
"""

import zarr
from django.test import TestCase

from georiva.analysis.timeseries.tests import at
from georiva.core.values.timeseries_store import STEP, repository
from georiva.timeseries_store.models import TimeseriesStore

from .support import FullZarrCollectionMixin

RUN = at(1, 0)
LATER = at(2, 0)
HOUR = 3600


class StepExtentTests(FullZarrCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0})
        self.close_run(RUN)
        self.store = TimeseriesStore.objects.get(collection=self.collection)

    def held(self):
        self.store.refresh_from_db()
        session = repository(self.store.repo_path).readonly_session(snapshot_id=self.store.committed_snapshot_id)
        root = zarr.open_group(session.store, mode="r")
        return [int(step) for step in root[STEP][:]], root["t2"].chunks

    def test_a_later_run_with_more_steps_widens_the_chunk_to_hold_them_all_in_order(self):
        self.assertEqual(self.held(), ([0, 6 * HOUR], (1, 2, 10, 10)))
        self.add_run(LATER, {at(2, 0): 40.0, at(2, 3): 50.0, at(2, 6): 60.0})
        direct = self.values(self.point())

        self.close_run(LATER)
        self.opened.clear()

        self.assertEqual(self.held(), ([0, 3 * HOUR, 6 * HOUR], (1, 3, 10, 10)))
        self.assertEqual(self.store.chunk_shape, [1, 3, 10, 10])
        self.assertEqual(self.store.committed(), {RUN: 0, LATER: 0})
        self.assertEqual(self.values(self.point()), direct)
        self.assertEqual(self.opened, [])

    def test_a_later_run_with_fewer_steps_leaves_the_chunk_as_it_is(self):
        snapshot_chunks = self.held()
        self.add_run(LATER, {at(2, 0): 40.0})

        self.close_run(LATER)

        self.assertEqual(self.held(), snapshot_chunks)
        self.assertEqual(self.store.committed(), {RUN: 0, LATER: 0})
