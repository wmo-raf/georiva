"""A forecast Collection on Full Zarr answers point series from its Timeseries store (#907, ADR 0058).

Over the Timeseries API: what it answers, and which COGs it opened to answer.
"""

import os
import shutil
from unittest import mock

import rasterio
from django.test import SimpleTestCase, TestCase, override_settings

from georiva.analysis.timeseries.tests import NODATA, at
from georiva.core.models import Collection, Unit
from georiva.ingestion.models import RunIngestion
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import update_timeseries_store

from .support import FullZarrCollectionMixin

RUN = at(1, 0)


class ClosedRunFromTheStoreTests(FullZarrCollectionMixin, TestCase):
    def test_a_closed_runs_point_series_is_read_from_the_store_and_opens_no_cog(self):
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0, at(1, 12): 30.0})
        self.close_run(RUN)
        self.opened.clear()

        response = self.point()

        self.assertEqual(
            self.values(response), [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0), ("2026-03-01T12", 33.0)]
        )
        self.assertEqual(self.opened, [])


NEWER = at(1, 12)


class UncommittedRunsByDirectReadTests(FullZarrCollectionMixin, TestCase):
    """RUN (day 1 00Z) is closed and committed; NEWER (day 1 12Z) overlaps it from 12Z on."""

    def setUp(self):
        super().setUp()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 12): 20.0, at(2, 0): 30.0})
        self.close_run(RUN)
        self.add_run(NEWER, {at(1, 12): 50.0, at(2, 0): 60.0, at(2, 12): 70.0})
        self.opened.clear()

    def newer_cogs(self):
        return sorted(key for key in self.opened if key.endswith("_20260301T12.tif"))

    def test_an_open_run_is_read_directly_and_the_newest_run_still_wins(self):
        self.open_run(NEWER)

        self.assertEqual(
            self.values(self.point()),
            [("2026-03-01T00", 13.0), ("2026-03-01T12", 53.0), ("2026-03-02T00", 63.0), ("2026-03-02T12", 73.0)],
        )
        self.assertEqual(len(self.opened), 3)
        self.assertEqual(len(self.newer_cogs()), 3)

    def test_a_run_closed_but_not_yet_written_is_read_directly(self):
        with mock.patch.object(update_timeseries_store, "delay"):
            self.close_run(NEWER)

        self.assertEqual(
            self.values(self.point()),
            [("2026-03-01T00", 13.0), ("2026-03-01T12", 53.0), ("2026-03-02T00", 63.0), ("2026-03-02T12", 73.0)],
        )
        self.assertEqual(len(self.newer_cogs()), 3)
        self.assertEqual(len(self.opened), 3)

    def test_once_written_both_runs_are_read_from_the_store(self):
        self.close_run(NEWER)
        self.opened.clear()

        self.assertEqual(
            self.values(self.point()),
            [("2026-03-01T00", 13.0), ("2026-03-01T12", 53.0), ("2026-03-02T00", 63.0), ("2026-03-02T12", 73.0)],
        )
        self.assertEqual(self.opened, [])

    def test_a_reopened_run_is_read_directly_until_it_is_written_again(self):
        RunIngestion.record_file(self.collection, RUN)

        self.assertEqual(
            self.values(self.point(reference_time=RUN.isoformat())),
            [("2026-03-01T00", 13.0), ("2026-03-01T12", 23.0), ("2026-03-02T00", 33.0)],
        )
        self.assertEqual(len(self.opened), 3)

        self.close_run(RUN)
        self.opened.clear()
        self.assertEqual(
            self.values(self.point(reference_time=RUN.isoformat())),
            [("2026-03-01T00", 13.0), ("2026-03-01T12", 23.0), ("2026-03-02T00", 33.0)],
        )
        self.assertEqual(self.opened, [])

    def test_selecting_the_committed_run_reads_the_store_and_the_open_one_reads_cogs(self):
        self.open_run(NEWER)

        self.assertEqual(
            self.values(self.point(reference_time=RUN.isoformat())),
            [("2026-03-01T00", 13.0), ("2026-03-01T12", 23.0), ("2026-03-02T00", 33.0)],
        )
        self.assertEqual(self.opened, [])

        self.assertEqual(
            self.values(self.point(reference_time=NEWER.isoformat())),
            [("2026-03-01T12", 53.0), ("2026-03-02T00", 63.0), ("2026-03-02T12", 73.0)],
        )
        self.assertEqual(len(self.newer_cogs()), 3)

    def test_latest_is_the_committed_run_while_the_newer_one_is_open(self):
        self.open_run(NEWER)

        self.assertEqual(
            self.values(self.point(reference_time="latest")),
            [("2026-03-01T00", 13.0), ("2026-03-01T12", 23.0), ("2026-03-02T00", 33.0)],
        )
        self.assertEqual(self.opened, [])

    def test_a_time_range_inside_a_committed_run_answers_only_its_steps(self):
        response = self.point(
            time_start="2026-03-01T06:00:00Z", time_end="2026-03-01T18:00:00Z", reference_time=RUN.isoformat()
        )

        self.assertEqual(self.values(response), [("2026-03-01T12", 23.0)])
        self.assertEqual(self.opened, [])


class StoreAndDirectReadAgreeTests(FullZarrCollectionMixin, TestCase):
    def test_the_store_and_direct_read_answer_the_same_values_in_the_served_unit(self):
        # Held in mm, served in cm (ADR 0046 §11): the store keeps mm, the read converts.
        self.variable.source_unit, _ = Unit.objects.get_or_create(symbol="mm", defaults={"name": "Millimetre"})
        self.variable.unit, _ = Unit.objects.get_or_create(symbol="cm", defaults={"name": "Centimetre"})
        self.variable.save()
        holed = self.add_step(at(1, 6), 20.0, reference_time=RUN)
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 12): 30.0})
        with rasterio.open(os.path.join(self.tmp, holed.href), "r+") as dst:
            data = dst.read(1)
            data[:, 3] = NODATA
            dst.write(data, 1)
        direct = self.point(time_start="2026-03-01T00:00:00Z", time_end="2026-03-01T12:00:00Z")

        self.close_run(RUN)
        self.opened.clear()
        stored = self.point(time_start="2026-03-01T00:00:00Z", time_end="2026-03-01T12:00:00Z")

        self.assertEqual(self.opened, [])
        self.assertEqual(stored.json()["units"], "cm")
        self.assertEqual(self.values(stored), self.values(direct))
        self.assertEqual(
            [(t, round(v, 4)) for t, v in self.values(stored)], [("2026-03-01T00", 1.3), ("2026-03-01T12", 3.3)]
        )


class AStoreThatCannotAnswerTests(FullZarrCollectionMixin, TestCase):
    EXPECTED = [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0)]

    def setUp(self):
        super().setUp()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0})

    def test_an_unbuilt_store_answers_by_direct_read(self):
        with mock.patch.object(update_timeseries_store, "delay"):
            self.close_run(RUN)

        self.assertEqual(self.values(self.point()), self.EXPECTED)
        self.assertEqual(len(self.opened), 2)

    def test_a_failed_store_answers_by_direct_read(self):
        with mock.patch("georiva.timeseries_store.writer.write_run", side_effect=OSError("disk full")):
            self.close_run(RUN)
        self.assertEqual(TimeseriesStore.objects.get().status, TimeseriesStore.Status.FAILED)
        self.opened.clear()

        self.assertEqual(self.values(self.point()), self.EXPECTED)
        self.assertEqual(len(self.opened), 2)

    def test_a_store_whose_repository_is_gone_answers_by_direct_read(self):
        self.close_run(RUN)
        shutil.rmtree(self.zarr_root)
        self.opened.clear()

        self.assertEqual(self.values(self.point()), self.EXPECTED)
        self.assertEqual(len(self.opened), 2)

    def test_a_store_whose_chunks_cannot_be_read_answers_by_direct_read(self):
        self.close_run(RUN)
        store = TimeseriesStore.objects.get()
        # The Variable's chunks are in the largest manifest; the coordinates' in the others.
        manifests = os.path.join(self.zarr_root, store.repo_path, "manifests")
        os.remove(max((os.path.join(manifests, name) for name in os.listdir(manifests)), key=os.path.getsize))
        self.opened.clear()

        self.assertEqual(self.values(self.point()), self.EXPECTED)
        self.assertEqual(len(self.opened), 2)

    def test_a_store_whose_grid_cannot_be_read_answers_by_direct_read(self):
        import zarr

        from georiva.core.values.timeseries_store import GRID, repository

        self.close_run(RUN)
        store = TimeseriesStore.objects.get()
        session = repository(store.repo_path).writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        root.attrs[GRID] = {"transform": [1, 0, 0, 0, -1, 0]}  # no height, no width
        TimeseriesStore.objects.filter(pk=store.pk).update(committed_snapshot_id=session.commit("break the grid"))
        self.opened.clear()

        self.assertEqual(self.values(self.point()), self.EXPECTED)
        self.assertEqual(len(self.opened), 2)


@override_settings(GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS=2)
class StepCapTests(FullZarrCollectionMixin, TestCase):
    def test_timesteps_answered_from_the_store_are_not_capped(self):
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0, at(1, 12): 30.0})
        self.close_run(RUN)

        self.assertEqual(
            self.values(self.point()), [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0), ("2026-03-01T12", 33.0)]
        )

    def test_the_direct_read_part_is_still_capped(self):
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0, at(1, 12): 30.0})
        self.close_run(RUN)
        self.add_run(NEWER, {at(2, 0): 50.0, at(2, 6): 60.0, at(2, 12): 70.0})
        self.opened.clear()

        response = self.point()

        self.assertEqual(response.status_code, 400, response.content)
        self.assertIn("2 timesteps", response.json()["detail"])
        self.assertEqual(self.opened, [])

    def test_reading_directly_after_the_store_cannot_answer_is_capped_too(self):
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0, at(1, 12): 30.0})
        self.close_run(RUN)
        shutil.rmtree(self.zarr_root)
        self.opened.clear()

        response = self.point()

        self.assertEqual(response.status_code, 400, response.content)
        self.assertIn("2 timesteps", response.json()["detail"])
        self.assertEqual(self.opened, [])


class DirectCollectionTests(FullZarrCollectionMixin, TestCase):
    def test_a_collection_on_direct_never_writes_a_store(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_route=Collection.TimeseriesRoute.DIRECT)
        self.collection.refresh_from_db()
        self.add_run(RUN, {at(1, 0): 10.0})

        self.close_run(RUN)

        self.assertEqual(self.dispatched, [])
        self.assertFalse(TimeseriesStore.objects.exists())
        self.assertEqual(os.listdir(self.zarr_root), [])
        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 13.0)])


class StoreUpdateQueueTests(SimpleTestCase):
    def test_the_store_update_is_bookkeeping(self):
        self.assertEqual(update_timeseries_store.queue, "georiva-bookkeeping")
