"""``around`` on the point API: a range over a step cap is answered by the steps
nearest a time, as many as fit, and the answer says which period that is (#1084)."""

import shutil

from django.test import TestCase, override_settings

from georiva.analysis.timeseries.test_store_series import StoreSeriesMixin
from georiva.analysis.timeseries.tests import LocalCollectionMixin, at
from georiva.timeseries_store.tests.support import FullZarrCollectionMixin


def days(response):
    return [int(row["time"][8:10]) for row in response.json()["data"]]


class AroundOverLocalCogsTests(LocalCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        for day in range(1, 8):
            self.add_step(at(day), 10.0 * day)

    @override_settings(GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS=3)
    def test_a_range_over_the_cap_is_answered_by_the_steps_nearest_the_time(self):
        response = self.point(around="2026-03-04T00:00:00Z")

        self.assertEqual(response.status_code, 200, response.content)
        self.assertEqual(days(response), [3, 4, 5])
        self.assertEqual(
            response.json()["narrowed_to"], {"time_start": "2026-03-03T00:00:00Z", "time_end": "2026-03-05T00:00:00Z"}
        )
        self.assertEqual(len(self.opened), 3)

    @override_settings(GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS=3)
    def test_at_an_end_of_the_archive_the_other_side_fills_the_cap(self):
        self.assertEqual(days(self.point(around="2026-03-07T00:00:00Z")), [5, 6, 7])
        self.assertEqual(days(self.point(around="2026-03-01T00:00:00Z")), [1, 2, 3])
        self.assertEqual(days(self.point(around="2030-01-01T00:00:00Z")), [5, 6, 7])

    @override_settings(GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS=7)
    def test_a_range_that_fits_the_cap_is_answered_whole(self):
        response = self.point(around="2026-03-04T00:00:00Z")

        self.assertEqual(days(response), [1, 2, 3, 4, 5, 6, 7])
        self.assertIsNone(response.json()["narrowed_to"])

    @override_settings(GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS=3)
    def test_the_asked_range_still_bounds_the_answer(self):
        response = self.point(around="2026-03-04T00:00:00Z", time_start="2026-03-04T00:00:00Z")

        self.assertEqual(days(response), [4, 5, 6])

    @override_settings(GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS=3)
    def test_without_it_the_range_is_refused(self):
        self.assertEqual(self.point().status_code, 400)

    def test_a_time_that_cannot_be_read_is_refused(self):
        response = self.point(around="soon")

        self.assertEqual(response.status_code, 400)
        self.assertIn("around", response.json())


class AroundOverARunTests(LocalCollectionMixin, TestCase):
    @override_settings(GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS=3)
    def test_a_run_that_fits_is_answered_whole_whatever_other_runs_hold(self):
        for run in (at(1), at(5)):
            for day in range(3):
                self.add_step(at(run.day + day), 10.0, reference_time=run)

        response = self.point(around="2026-03-01T00:00:00Z", reference_time="2026-03-05T00:00:00Z")

        self.assertEqual(days(response), [5, 6, 7])
        self.assertIsNone(response.json()["narrowed_to"])


@override_settings(GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS=2)
class AroundOverATimeseriesStoreTests(FullZarrCollectionMixin, TestCase):
    """RUN is in the store, three steps; NEWER is read directly, three more."""

    def setUp(self):
        super().setUp()
        self.add_run(at(1), {at(1): 10.0, at(2): 20.0, at(3): 30.0})
        self.close_run(at(1))

    def test_steps_read_from_the_store_are_not_counted(self):
        self.add_run(at(4), {at(4): 50.0, at(5): 60.0, at(6): 70.0})

        self.assertEqual(days(self.point(around="2026-03-05T00:00:00Z")), [1, 2, 3, 4, 5])

    def test_a_series_the_store_holds_is_whole(self):
        response = self.point(around="2026-03-01T00:00:00Z")

        self.assertEqual(days(response), [1, 2, 3])
        self.assertIsNone(response.json()["narrowed_to"])

    def test_a_store_that_cannot_answer_leaves_the_steps_that_fit_a_direct_read(self):
        shutil.rmtree(self.zarr_root)

        response = self.point(around="2026-03-03T00:00:00Z")

        self.assertEqual(days(response), [2, 3])
        self.assertEqual(response.json()["narrowed_to"]["time_start"], "2026-03-02T00:00:00Z")


class AroundOverAnUpstreamStoreTests(StoreSeriesMixin, TestCase):
    @override_settings(GEORIVA_TIMESERIES_MAX_STORE_STEPS=2)
    def test_an_upstream_stores_own_cap_is_the_one_that_narrows(self):
        response = self.point(around="2026-03-22T12:00:00Z")

        self.assertEqual([time for time, _ in self.values(response)], ["03-22T12", "03-22T18"])
        self.assertEqual(response.json()["narrowed_to"]["time_end"], "2026-03-22T18:00:00Z")
