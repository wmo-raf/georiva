"""Revisions and retention keep a Timeseries store in line with the COGs (#912, ADR 0058).

The COGs are the source of truth. A run reopened, or a period whose steps
changed, is read directly until its chunks are written again; a run or period
whose COGs are removed is dropped from the store, and until then the store
does not answer for it. Over the Timeseries API: what it answers, and which
COGs it opened to answer. What the store still holds is read from its last
committed snapshot.
"""

import os
from datetime import UTC, datetime
from unittest import mock

import numpy as np
import rasterio
import zarr
from django.test import TestCase

from georiva.analysis.timeseries.tests import at, grid
from georiva.core import retention
from georiva.core.models import Collection, Item
from georiva.core.values.timeseries_store import NO_TIME, PERIOD, REFERENCE_TIME, TIME, epoch_seconds, repository
from georiva.ingestion.models import RunIngestion
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import update_timeseries_store

from .support import FullZarrCollectionMixin
from .test_period_series import EVERY_VALUE, PeriodCollectionMixin

RUN = at(1, 0)
NEWER = at(1, 12)


def replace(test, asset, base: float) -> None:
    """Rewrite ``asset``'s COG with ``base``, as a re-ingest replacing it in place would."""
    with rasterio.open(os.path.join(test.tmp, asset.href), "r+") as dst:
        dst.write(grid(base), 1)
    asset.save()


def store_root(collection):
    store = TimeseriesStore.objects.get(collection=collection)
    session = repository(store.repo_path).readonly_session(snapshot_id=store.committed_snapshot_id)
    return zarr.open_group(session.store, mode="r")


class RunRevisionTests(FullZarrCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 12): 20.0, at(2, 0): 30.0})
        self.close_run(RUN)
        RunIngestion.record_file(self.collection, RUN)  # a late file reopens it (ADR 0026)
        replace(self, self.assets[at(1, 12)], 40.0)
        self.opened.clear()

    @property
    def assets(self):
        return {asset.item.time: asset for asset in self.variable.assets.select_related("item")}

    def test_during_the_reopened_interval_the_revised_values_come_from_direct_read(self):
        response = self.point(reference_time=RUN.isoformat())

        self.assertEqual(
            self.values(response), [("2026-03-01T00", 13.0), ("2026-03-01T12", 43.0), ("2026-03-02T00", 33.0)]
        )
        self.assertEqual(len(self.opened), 3)

    def test_after_the_revision_closes_the_series_reflects_it_from_the_store(self):
        self.close_run(RUN)
        self.opened.clear()

        response = self.point(reference_time=RUN.isoformat())

        self.assertEqual(
            self.values(response), [("2026-03-01T00", 13.0), ("2026-03-01T12", 43.0), ("2026-03-02T00", 33.0)]
        )
        self.assertEqual(self.opened, [])


class RunRetentionTests(FullZarrCollectionMixin, TestCase):
    """RUN's step at 1 Mar 00Z has passed by 06Z; retention prunes it, and keeps the rest of the run."""

    NOW = at(1, 6)

    def setUp(self):
        super().setUp()
        Collection.objects.filter(pk=self.collection.pk).update(retain_past_forecasts=False)
        self.collection.refresh_from_db()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 12): 20.0, at(2, 0): 30.0})
        self.close_run(RUN)
        self.opened.clear()

    def prune(self, now=None):
        with self.captureOnCommitCallbacks(execute=True):
            retention.prune(self.collection, now or self.NOW)
        self.opened.clear()

    def test_until_the_store_has_dropped_them_a_pruned_runs_steps_are_read_directly(self):
        with mock.patch.object(update_timeseries_store, "delay"):
            self.prune()

        self.assertEqual(self.values(self.point()), [("2026-03-01T12", 23.0), ("2026-03-02T00", 33.0)])
        self.assertEqual(len(self.opened), 2)

    def test_after_retention_the_store_answers_only_for_what_it_kept(self):
        self.prune()

        self.assertEqual(self.values(self.point()), [("2026-03-01T12", 23.0), ("2026-03-02T00", 33.0)])
        self.assertEqual(self.opened, [])

    def test_after_retention_the_store_no_longer_holds_the_pruned_steps(self):
        self.prune()

        root = store_root(self.collection)
        run = list(root[REFERENCE_TIME][:]).index(epoch_seconds(RUN))
        self.assertTrue(np.isnan(root["t2"][run, 0]).all())  # step 0: 1 Mar 00Z, pruned
        self.assertEqual(float(root["t2"][run, 1, 0, 3]), 23.0)  # step 12 h: kept

    def test_a_run_retention_removes_whole_is_dropped_from_the_store(self):
        Collection.objects.filter(pk=self.collection.pk).update(retain_latest_run_only=True)
        self.collection.refresh_from_db()
        self.add_run(NEWER, {at(1, 12): 50.0, at(2, 0): 60.0})
        self.close_run(NEWER)

        self.prune()

        root = store_root(self.collection)
        runs = list(root[REFERENCE_TIME][:])
        self.assertTrue(np.isnan(root["t2"][runs.index(epoch_seconds(RUN))]).all())
        self.assertEqual(self.values(self.point()), [("2026-03-01T12", 53.0), ("2026-03-02T00", 63.0)])
        self.assertEqual(self.opened, [])


SWEPT = datetime(2026, 1, 10, tzinfo=UTC)


class PeriodRevisionTests(PeriodCollectionMixin, TestCase):
    """2024 and 2025 are committed; a step of 2024 is then replaced, or one arrives late."""

    def setUp(self):
        super().setUp()
        self.sweep(SWEPT)

    def test_a_replaced_step_is_read_directly_with_its_period_until_the_period_is_rewritten(self):
        replace(self, self.steps[datetime(2024, 6, 1, tzinfo=UTC)], 60.0)

        with mock.patch.object(update_timeseries_store, "delay"):
            self.sweep(SWEPT)
        response = self.point()

        self.assertEqual(self.values(response), [("2024-06-01T00", 63.0), *EVERY_VALUE[1:]])
        self.assertEqual(sorted(self.opened), self.cogs(2024, 2026))

    def test_after_a_revised_period_is_rewritten_it_is_read_from_the_store(self):
        replace(self, self.steps[datetime(2024, 6, 1, tzinfo=UTC)], 60.0)

        self.sweep(SWEPT)
        response = self.point()

        self.assertEqual(self.values(response), [("2024-06-01T00", 63.0), *EVERY_VALUE[1:]])
        self.assertEqual(sorted(self.opened), self.cogs(2026))

    def test_a_step_arriving_late_in_a_committed_period_is_written_into_it(self):
        late = self.add_step(datetime(2024, 8, 1, tzinfo=UTC), 50.0)

        self.sweep(SWEPT)
        response = self.point()

        self.assertEqual(self.values(response), [*EVERY_VALUE[:2], ("2024-08-01T00", 53.0), *EVERY_VALUE[2:]])
        self.assertNotIn(late.href, self.opened)
        self.assertEqual(sorted(self.opened), self.cogs(2026))


class PeriodRetentionTests(PeriodCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.sweep(SWEPT)

    def delete_items(self, **filters):
        with self.captureOnCommitCallbacks(execute=True):
            Item.objects.filter(collection=self.collection, **filters).delete()
        self.opened.clear()

    def test_until_the_store_has_dropped_it_a_period_losing_a_step_is_read_directly(self):
        with mock.patch.object(update_timeseries_store, "delay"):
            self.delete_items(time=datetime(2024, 6, 1, tzinfo=UTC))

        self.assertEqual(self.values(self.point()), EVERY_VALUE[1:])
        july = self.steps[datetime(2024, 7, 1, tzinfo=UTC)].href
        self.assertEqual(sorted(self.opened), sorted([july, *self.cogs(2026)]))

    def test_a_period_whose_items_are_deleted_is_dropped_from_the_store(self):
        self.delete_items(time__year=2024)

        self.assertEqual(self.values(self.point()), EVERY_VALUE[2:])
        self.assertEqual(sorted(self.opened), self.cogs(2026))
        store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertEqual(sorted(store.committed_periods), ["2025-01-01T00:00:00+00:00"])
        root = store_root(self.collection)
        period = list(root[PERIOD][:]).index(epoch_seconds(datetime(2024, 1, 1, tzinfo=UTC)))
        slots = store.chunk_shape[0]
        self.assertTrue(np.isnan(root["t2"][period * slots : (period + 1) * slots]).all())
        self.assertTrue((root[TIME][period * slots : (period + 1) * slots] == NO_TIME).all())

    def test_a_period_losing_one_step_is_rewritten_without_it(self):
        self.delete_items(time=datetime(2024, 6, 1, tzinfo=UTC))

        self.assertEqual(self.values(self.point()), EVERY_VALUE[1:])
        self.assertEqual(sorted(self.opened), self.cogs(2026))
        root = store_root(self.collection)
        period = list(root[PERIOD][:]).index(epoch_seconds(datetime(2024, 1, 1, tzinfo=UTC)))
        slots = TimeseriesStore.objects.get(collection=self.collection).chunk_shape[0]
        self.assertEqual(int((root[TIME][period * slots : (period + 1) * slots] != NO_TIME).sum()), 1)
