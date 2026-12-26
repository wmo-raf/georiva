"""A store's build keeps its claim for as long as it gets on, and loses it once it hangs
(#1081, ADR 0055 §3): its progress saves are its heartbeat."""

from datetime import UTC, datetime, timedelta
from unittest import mock

import numpy as np
import zarr
from django.test import TestCase

from georiva.analysis.timeseries.tests import at
from georiva.core.build_discipline.heartbeat import Heartbeat
from georiva.core.models import Collection
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import sweep_timeseries_stores

from .support import FullZarrCollectionMixin
from .test_period_backfill import make_humidity
from .test_period_series import PeriodCollectionMixin

NOW = datetime(2026, 1, 10, tzinfo=UTC)
#: Longer than a claim outlives its last save by half, so that two reads without one between lose it.
SLOW = timedelta(seconds=90)


class SlowStorageMixin:
    """Every COG read, and every write of values to the store, takes :data:`SLOW` once :meth:`slow` is called."""

    def slow(self) -> None:
        self.now = NOW
        self.reads = 0
        self.lost = []  # what was being done when the claim was found abandoned
        self.enterContext(mock.patch("django.utils.timezone.now", side_effect=lambda: self.now))
        open_raster = self.bucket.open_raster

        def read(key):
            self.reads += 1
            self.take_time(f"read {key}")
            return open_raster(key)

        self.bucket.open_raster = read
        write = zarr.Array.__setitem__

        def set_values(array, selection, value):
            if array.dtype == np.float32:
                self.take_time(f"write {array.path}")
            write(array, selection, value)

        self.enterContext(mock.patch.object(zarr.Array, "__setitem__", set_values))

    def take_time(self, doing: str) -> None:
        self.now += SLOW
        if not TimeseriesStore.objects.get().lock_is_live:
            self.lost.append(doing)

    def make_variable(self):
        """``rh``, kept in the store from the start."""
        variable = make_humidity(self)
        type(variable).objects.filter(pk=variable.pk).update(in_timeseries_store=True)
        return variable

    def leave_out(self, variable) -> None:
        type(variable).objects.filter(pk=variable.pk).update(in_timeseries_store=False)

    def keep(self, variable) -> None:
        variable.in_timeseries_store = True
        with self.captureOnCommitCallbacks(execute=True):
            variable.save()

    def retile(self) -> None:
        self.collection.timeseries_tile_height, self.collection.timeseries_tile_width = 5, 4
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.save()

    def assert_kept_its_claim(self, *, reads: int) -> None:
        self.assertEqual(self.lost, [])
        self.assertEqual(self.reads, reads)
        store = TimeseriesStore.objects.get()
        self.assertEqual((store.status, store.error), (TimeseriesStore.Status.READY, ""))


class LongPeriodBuildTests(SlowStorageMixin, PeriodCollectionMixin, TestCase):
    """2024 has two steps of ``t2`` and 2025 one, as have ``rh``."""

    def setUp(self):
        super().setUp()
        self.rh = self.make_variable()
        for time in list(self.steps):
            self.add_step(time, 1.0, variable=self.rh)

    def test_writing_a_period(self):
        self.slow()

        sweep_timeseries_stores.apply(throw=True)

        self.assert_kept_its_claim(reads=7)  # six steps, and one more to choose the layout

    def test_backfilling_a_variable(self):
        self.leave_out(self.rh)
        self.sweep(NOW)
        self.slow()

        self.keep(self.rh)

        self.assert_kept_its_claim(reads=3)

    def test_rewriting_in_another_chunk(self):
        self.sweep(NOW)
        self.slow()

        self.retile()

        self.assert_kept_its_claim(reads=6)


class LongRunBuildTests(SlowStorageMixin, FullZarrCollectionMixin, TestCase):
    """Two runs of two steps, of ``t2`` and ``rh``."""

    RUNS = (at(1, 0), at(2, 0))

    def setUp(self):
        super().setUp()
        self.rh = self.make_variable()
        for run in self.RUNS:
            for variable in (self.variable, self.rh):
                self.add_run(run, {run: 10.0, run + timedelta(hours=6): 20.0}, variable=variable)

    def close_runs(self):
        for run in self.RUNS:
            self.close_run(run)

    def test_writing_a_run(self):
        self.slow()

        self.close_runs()

        self.assert_kept_its_claim(reads=8)

    def test_backfilling_a_variable(self):
        self.leave_out(self.rh)
        self.close_runs()
        self.slow()

        self.keep(self.rh)

        self.assert_kept_its_claim(reads=4)

    def test_rewriting_in_another_chunk(self):
        self.close_runs()
        self.slow()

        self.retile()

        self.assert_kept_its_claim(reads=8)


class HungBuildTests(SlowStorageMixin, FullZarrCollectionMixin, TestCase):
    """A build stuck on one file goes quiet, though its heartbeat's thread still ticks."""

    def setUp(self):
        super().setUp()
        self.heartbeats = []

        def start(target, facts, kind=None):
            self.heartbeats.append(Heartbeat(type(target), facts))
            return self.heartbeats[-1]

        self.enterContext(mock.patch.object(Heartbeat, "start", side_effect=start))

    def hang_on_the_next_read(self) -> list:
        """The next COG read lasts three minutes, a tick every thirty seconds; whether the claim was live after it."""
        self.slow()
        live = []

        def hang(doing):
            if live:
                return
            for _ in range(6):
                self.now += timedelta(seconds=30)
                self.heartbeats[-1].tick()
            live.append(TimeseriesStore.objects.get().lock_is_live)

        self.take_time = hang
        return live

    def test_while_backfilling_a_run(self):
        rh = make_humidity(self)
        for variable in (self.variable, rh):
            self.add_run(at(1, 0), {at(1, 0): 10.0}, variable=variable)
        self.close_run(at(1, 0))
        live = self.hang_on_the_next_read()

        self.keep(rh)

        self.assertEqual(live, [False])

    def test_while_writing_a_period(self):
        Collection.objects.filter(pk=self.collection.pk).update(
            is_forecast=False, time_resolution=Collection.TimeResolution.DAILY
        )
        self.add_step(datetime(2024, 6, 1, tzinfo=UTC), 10.0)
        TimeseriesStore.of(self.collection)
        live = self.hang_on_the_next_read()

        sweep_timeseries_stores.apply(throw=True)

        self.assertEqual(live, [False])
