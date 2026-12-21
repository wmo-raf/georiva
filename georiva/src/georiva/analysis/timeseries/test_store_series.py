"""Point and area timeseries over an Upstream store's Variables (ADR 0044, #780).

The store is a real Icechunk repository on local disk, opened in place of its
address; everything from the request down to the field decode is real.
"""

from unittest import mock

import numpy as np
from django.core.cache import cache
from django.test import TestCase, override_settings
from django.urls import reverse
from rasterio.io import MemoryFile
from rasterio.transform import from_bounds

from georiva.analysis.timeseries.service import TimeseriesService
from georiva.core.models import Asset, Variable
from georiva.core.storage.asset_location import AssetLocation
from georiva.core.values import store as store_module
from georiva.harvest import upstream
from georiva.harvest.testing import LocalStore, StoreArray, StoreVariable, StoreVector
from georiva.ingestion.models import RunIngestion
from georiva.organisations.models import Organisation
from georiva.organisations.testing import dial_org

#: In the store's third column, whose cells hold their field's base + 2.
POINT = {"lat": 5.0, "lon": 25.0}

#: Covers the centres of the second and third columns, in one row.
AREA = {"type": "Polygon", "coordinates": [[[10.0, 0.0], [30.0, 0.0], [30.0, 10.0], [10.0, 10.0], [10.0, 0.0]]]}


def kelvin(run, step):
    """280 K, 20 K more in the second run, 5 K more each step, 1 K more each column."""
    return np.tile(280.0 + 20 * run + 5 * step + np.arange(8), (4, 1))


def constant(value):
    return lambda run, step: np.full((4, 8), float(value))


def forget_slots():
    cache.delete_pattern("timeseries-store-slot*")


class StoreSeriesMixin:
    """Two runs of three six-hourly steps, twelve hours apart: they share 23 March, 00:00."""

    def setUp(self):
        super().setUp()
        for forget in (store_module.KEPT.clear, forget_slots):
            forget()
            self.addCleanup(forget)
        dial_org(self.client, "kenya")
        self.store = LocalStore(
            self,
            arrays=[
                StoreArray("temperature_2m", kelvin),
                StoreArray("u", constant(3)),
                StoreArray("v", constant(4)),
            ],
        )
        self.harvested = self.store.harvest(
            Organisation.objects.get(slug="kenya"),
            variables={
                "temperature_2m": StoreVariable("temperature", source_unit="K", unit="degC"),
                "u": StoreVariable("wind-u", source_unit="m/s"),
                "v": StoreVariable("wind-v", source_unit="m/s"),
            },
            vectors=[StoreVector("wind-speed", "u", "v", Variable.TransformType.VECTOR_MAGNITUDE, unit="km/h")],
        )
        patcher = mock.patch.object(upstream, "open_repository", wraps=upstream.open_repository)
        self.opened = patcher.start()
        self.addCleanup(patcher.stop)

    def point(self, variable="temperature", **params):
        path = f"forecast/{self.harvested.collection.slug}/{variable}"
        return self.client.get(reverse("timeseries:point"), {"variable": path, **POINT, **params})

    def area(self, variable="temperature", **body):
        path = f"forecast/{self.harvested.collection.slug}/{variable}"
        return self.client.post(
            reverse("timeseries:area"), {"variable": path, "geometry": AREA, **body}, content_type="application/json"
        )

    def values(self, response):
        self.assertEqual(response.status_code, 200, response.content)
        return [(row["time"][5:13], round(row["value"], 2)) for row in response.json()["data"]]


class PointSeriesOverAStoreTests(StoreSeriesMixin, TestCase):
    def test_each_valid_time_is_read_from_its_newest_run_in_the_served_unit(self):
        response = self.point()

        self.assertEqual(
            self.values(response),
            [("03-22T12", 8.85), ("03-22T18", 13.85), ("03-23T00", 28.85), ("03-23T06", 33.85), ("03-23T12", 38.85)],
        )
        self.assertEqual(response.json()["units"], "degC")

    def test_a_vector_variable_is_computed_from_its_u_and_v(self):
        # 3 and 4 m/s: 5 m/s, 18 km/h.
        response = self.point("wind-speed", reference_time="2026-03-22T12:00:00Z")

        self.assertEqual(self.values(response), [("03-22T12", 18.0), ("03-22T18", 18.0), ("03-23T00", 18.0)])
        self.assertEqual(response.json()["units"], "km/h")

    def test_a_named_run_is_read_alone(self):
        response = self.point(reference_time="2026-03-22T12:00:00Z")

        self.assertEqual(self.values(response), [("03-22T12", 8.85), ("03-22T18", 13.85), ("03-23T00", 18.85)])

    def test_latest_is_the_newest_closed_run(self):
        older, newer = self.store.runs
        collection = self.harvested.collection
        RunIngestion.objects.update_or_create(
            collection=collection, reference_time=older, defaults={"status": RunIngestion.Status.CLOSED}
        )
        RunIngestion.objects.filter(collection=collection, reference_time=newer).delete()

        self.assertEqual(
            self.values(self.point(reference_time="latest")),
            [("03-22T12", 8.85), ("03-22T18", 13.85), ("03-23T00", 18.85)],
        )

    def test_a_time_range_narrows_it(self):
        response = self.point(time_start="2026-03-23T06:00:00Z", time_end="2026-03-23T12:00:00Z")

        self.assertEqual(self.values(response), [("03-23T06", 33.85), ("03-23T12", 38.85)])

    def test_a_point_outside_the_grid_has_no_values(self):
        self.assertEqual(self.values(self.point(lat=60.0)), [])

    def test_the_store_is_opened_once_for_several_requests(self):
        self.values(self.point())
        self.values(self.area())

        self.assertEqual(self.opened.call_count, 1)

    def test_a_step_written_since_is_read_from_the_store_opened_again(self):
        self.values(self.point())
        Asset.objects.filter(variable__slug="temperature").first().save()

        self.values(self.point())

        self.assertEqual(self.opened.call_count, 2)


class AreaSeriesOverAStoreTests(StoreSeriesMixin, TestCase):
    def test_it_aggregates_the_cells_inside_the_polygon_at_each_step(self):
        response = self.area(reference_time="2026-03-22T12:00:00Z")

        self.assertEqual(self.values(response), [("03-22T12", 8.35), ("03-22T18", 13.35), ("03-23T00", 18.35)])

    def test_a_vector_variable_is_computed_from_its_u_and_v(self):
        response = self.area("wind-speed", aggregation="max", time_end="2026-03-22T18:00:00Z")

        self.assertEqual(self.values(response), [("03-22T12", 18.0), ("03-22T18", 18.0)])


class StoreSeriesThatCannotBeAnsweredTests(StoreSeriesMixin, TestCase):
    @override_settings(GEORIVA_TIMESERIES_MAX_STORE_STEPS=4)
    def test_more_steps_than_one_request_may_read_is_refused_and_opens_nothing(self):
        for response in (self.point(), self.area()):
            self.assertEqual(response.status_code, 400, response.content)
            self.assertIn("4 timesteps", response.json()["detail"])
            self.assertIn("reference_time", response.json()["detail"])
        self.assertEqual(self.opened.call_count, 0)

    @override_settings(GEORIVA_TIMESERIES_MAX_STORE_STEPS=5)
    def test_runs_overlapping_at_a_valid_time_count_once(self):
        # Six assets, five valid times.
        self.assertEqual(len(self.values(self.point())), 5)

    def test_a_store_that_no_longer_answers_for_a_step_is_an_upstream_fault_that_names_no_address(self):
        refused = store_module.StoreDataNotPinned("s3://elsewhere/")
        with (
            mock.patch.object(store_module._OpenStore, "field", side_effect=refused),
            self.assertLogs("georiva.analysis.timeseries.views", "WARNING"),
        ):
            for response in (self.point(), self.area()):
                self.assertEqual(response.status_code, 502, response.content)
                self.assertIn("could not be read", response.json()["detail"])
                self.assertNotIn("elsewhere", response.content.decode())

    def test_an_upstream_that_does_not_answer_is_tried_once_and_says_so(self):
        for ask in (self.point, self.area):
            self.opened.reset_mock()
            self.opened.side_effect = ValueError("https://secret.example timed out")
            with self.subTest(ask.__name__), self.assertLogs("georiva.analysis.timeseries.views", "WARNING"):
                response = ask()

                self.assertEqual(response.status_code, 503, response.content)
                self.assertIn("did not answer", response.json()["detail"])
                self.assertNotIn("secret", response.content.decode())
                # Not once by each of the threads that read a series.
                self.assertEqual(self.opened.call_count, 1)


class StepHeldInBothPlacesTests(StoreSeriesMixin, TestCase):
    def test_our_own_cog_is_read_before_the_upstreams_store(self):
        stored = Asset.objects.filter(variable__slug="temperature").order_by("item__time").first()
        Asset.objects.create(item=stored.item, variable=stored.variable, format=Asset.Format.COG, href="kenya/t.tif")
        with MemoryFile() as memory:
            with memory.open(
                driver="GTiff", width=8, height=4, count=1, dtype="float32", transform=from_bounds(0, -20, 80, 20, 8, 4)
            ) as cog:
                cog.write(np.full((4, 8), 300.0, dtype="float32"), 1)
            with mock.patch.object(AssetLocation, "open_raster", lambda location: memory.open()):
                response = self.point(time_end="2026-03-22T18:00:00Z")

        self.assertEqual(self.values(response), [("03-22T12", 26.85), ("03-22T18", 13.85)])


class StoreSeriesAtOnceTests(StoreSeriesMixin, TestCase):
    """So many series are read from Upstream stores at once, across the instance."""

    @override_settings(GEORIVA_TIMESERIES_MAX_CONCURRENT_STORE=0)
    def test_one_over_the_limit_is_told_to_try_again_and_opens_nothing(self):
        for response in (self.point(), self.area()):
            self.assertEqual(response.status_code, 503, response.content)
            self.assertIn("Try again", response.json()["detail"])
            self.assertIn("Retry-After", response.headers)
        self.assertEqual(self.opened.call_count, 0)

    @override_settings(GEORIVA_TIMESERIES_MAX_CONCURRENT_STORE=1)
    def test_another_is_turned_away_only_while_one_is_being_read(self):
        with TimeseriesService()._a_store_slot(needed=True):
            self.assertEqual(self.point().status_code, 503)

        self.assertEqual(self.point().status_code, 200)

    @override_settings(GEORIVA_TIMESERIES_MAX_CONCURRENT_STORE=1)
    def test_a_read_that_fails_gives_its_place_back(self):
        self.opened.side_effect = OSError("down")
        with self.assertLogs("georiva.analysis.timeseries.views", "WARNING"):
            self.assertIn("did not answer", self.point().json()["detail"])
        self.opened.side_effect = None

        self.assertEqual(self.point().status_code, 200)

    @override_settings(GEORIVA_TIMESERIES_MAX_CONCURRENT_STORE=0)
    def test_a_range_with_nothing_in_a_store_needs_no_place(self):
        self.assertEqual(self.values(self.point(time_start="2027-01-01T00:00:00Z")), [])
