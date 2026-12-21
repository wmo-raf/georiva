"""Area statistics computed because someone picked a level on the map (ADR 0065, #983)."""

import threading
from unittest import mock

import numpy as np
import shapely
from adminboundarymanager.models import AdminBoundary
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.cache import cache
from django.db import connection
from django.test import Client, SimpleTestCase, TestCase, TransactionTestCase, override_settings
from django.urls import path, reverse
from django.utils import timezone
from django.utils.crypto import get_random_string
from drf_spectacular.generators import SchemaGenerator
from rasterio.transform import from_bounds

from georiva.analysis.zonal_stats import on_view, service
from georiva.analysis.zonal_stats.models import BoundaryZonalStats
from georiva.analysis.zonal_stats.views import AreaStatisticsView
from georiva.core.models import Asset, Collection, Item, Unit, Variable
from georiva.core.testing import sign_in_member
from georiva.organisations.models import Organisation
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation


def load_boundary(level=1):
    return AdminBoundary.objects.create(
        name_0="Testland", gid_0="TST", level=level, geom=MultiPolygon(Polygon.from_bbox((-10, -10, 10, 10)))
    )


def band(value=1.0):
    data = np.full((40, 40), value, dtype="float32")
    return service.Band(data=data, transform=from_bounds(-20, -20, 20, 20, 40, 40), crs="EPSG:4326")


def computing_on_view(tree):
    Collection.objects.filter(pk=tree["collection"].pk).update(
        boundary_stats_timing="on_view", boundary_stats_levels=[1, 2, 3], visibility="public"
    )
    Asset.objects.filter(pk=tree["asset"].pk).update(format=Asset.Format.COG)
    return Asset.objects.get(pk=tree["asset"].pk)


def forget_locks():
    cache.delete_pattern("area-statistics*")


@override_settings(ALLOWED_HOSTS=["*"])
class AreaStatisticsRequestTests(TestCase):
    def setUp(self):
        service._shapes_held.clear()
        self.addCleanup(service._shapes_held.clear)
        forget_locks()
        self.addCleanup(forget_locks)
        dial_org(self.client, "kenya")
        self.boundary = load_boundary()
        self.level_2 = load_boundary(level=2)
        self.organisation = Organisation.objects.filter(slug="kenya").first() or make_organisation("kenya")
        self.tree = make_org_tree(self.organisation)
        self.asset = computing_on_view(self.tree)
        self.value = 1.0
        patcher = mock.patch.object(service, "read_band", side_effect=lambda location: band(self.value))
        self.read = patcher.start()
        self.addCleanup(patcher.stop)

    def ask(self, *, asset=None, level=1):
        return self.client.post(
            reverse("area-statistics"),
            {"asset": (asset or self.asset).pk, "level": level},
            content_type="application/json",
        )

    def set(self, **fields):
        Collection.objects.filter(pk=self.tree["collection"].pk).update(**fields)

    def rows(self):
        return dict(BoundaryZonalStats.objects.values_list("boundary_id", "mean"))

    # -- computing once ------------------------------------------------------

    def test_the_first_pick_computes_that_level_and_no_other(self):
        response = self.ask()

        self.assertEqual(response.status_code, 200, response.content)
        self.assertTrue(response.json()["computed"])
        self.assertTrue(response.json()["has_values"])
        self.assertEqual(self.rows(), {self.boundary.pk: 1.0})

    def test_the_second_pick_computes_nothing(self):
        first = self.ask().json()
        second = self.ask().json()

        self.assertFalse(second["computed"])
        self.assertEqual(second["version"], first["version"])
        self.assertEqual(self.read.call_count, 1)

    def test_rows_older_than_their_asset_are_computed_again_under_another_version(self):
        first = self.ask().json()
        Asset.objects.get(pk=self.asset.pk).save()
        self.value = 2.0

        second = self.ask().json()

        self.assertTrue(second["computed"])
        self.assertEqual(self.rows(), {self.boundary.pk: 2.0})
        self.assertNotEqual(second["version"], first["version"])

    def test_boundaries_loaded_again_change_the_version(self):
        first = self.ask().json()
        self.boundary.delete()
        self.boundary = load_boundary()

        second = self.ask().json()

        self.assertTrue(second["computed"])
        self.assertNotEqual(second["version"], first["version"])

    def test_it_fills_what_an_on_arrival_collection_is_missing(self):
        self.set(boundary_stats_timing="on_arrival")

        self.assertTrue(self.ask().json()["computed"])

    def test_a_level_where_no_area_has_a_value_says_so(self):
        self.value = np.nan

        self.assertFalse(self.ask().json()["has_values"])

    def test_it_says_where_the_areas_with_a_value_are(self):
        """For the map to zoom to (#1011): a level's own, and only those with a value."""
        AdminBoundary.objects.create(  # off the raster, so without a value
            name_0="Farland", gid_0="FAR", level=1, geom=MultiPolygon(Polygon.from_bbox((100, 40, 110, 50)))
        )

        self.assertEqual(self.ask().json()["bounds"], [-10, -10, 10, 10])

    def test_with_no_value_anywhere_the_areas_are_nowhere(self):
        self.value = np.nan

        self.assertIsNone(self.ask().json()["bounds"])

    def test_the_schema_has_the_bounds_four_numbers_or_null(self):
        route = path("area-statistics/", AreaStatisticsView.as_view())
        schema = SchemaGenerator(patterns=[route]).get_schema(public=True)

        bounds = schema["components"]["schemas"]["AreaStatisticsResponse"]["properties"]["bounds"]
        self.assertEqual((bounds["minItems"], bounds["maxItems"]), (4, 4))
        self.assertEqual(bounds["items"]["type"], "number")
        self.assertTrue(bounds["nullable"])

    # -- areas too small for the grid (#985) -----------------------------------

    def make_small(self):
        """Leave level 1 one area, holding no cell's centre."""
        AdminBoundary.objects.filter(pk=self.boundary.pk).update(
            geom=MultiPolygon(Polygon.from_bbox((0.1, 0.1, 0.2, 0.2)))
        )

    def test_an_area_smaller_than_a_cell_has_a_value_and_no_cells(self):
        self.make_small()

        answer = self.ask().json()

        self.assertTrue(answer["has_values"])
        self.assertEqual(answer["bounds"], [0.1, 0.1, 0.2, 0.2])
        row = BoundaryZonalStats.objects.get()
        self.assertEqual((row.mean, row.count, row.sum), (1.0, 0, None))

    def test_a_sum_has_no_value_where_every_area_is_smaller_than_a_cell(self):
        self.make_small()
        Variable.objects.filter(pk=self.tree["variable"].pk).update(area_statistic="sum")

        answer = self.ask().json()

        self.assertFalse(answer["has_values"])
        self.assertIsNone(answer["bounds"])

    def test_blank_rows_given_values_by_computing_again_change_the_version(self):
        self.make_small()
        first = self.ask().json()
        # As the area was left before #985.
        BoundaryZonalStats.objects.update(mean=None, min=None, max=None, count=None)
        blank = self.ask().json()
        self.assertFalse(blank["has_values"])

        service.compute_asset_stats(Asset.objects.get(pk=self.asset.pk), overwrite=True)

        again = self.ask().json()
        self.assertTrue(again["has_values"])
        self.assertNotEqual(again["version"], blank["version"])
        self.assertEqual(again["version"], first["version"])

    # -- limits --------------------------------------------------------------

    @override_settings(GEORIVA_AREA_STATISTICS_MAX_CONCURRENT=2)
    def test_over_the_cap_it_is_refused_for_now_and_can_be_asked_again(self):
        with on_view._a_slot(), on_view._a_slot():
            response = self.ask()

        self.assertEqual(response.status_code, 503)
        self.assertIn("Try again", response.json()["detail"])
        self.assertEqual(response.headers["Retry-After"], "5")
        self.assertEqual(self.rows(), {})
        self.assertEqual(self.ask().status_code, 200)

    @override_settings(GEORIVA_AREA_STATISTICS_MAX_CONCURRENT=0)
    def test_rows_already_there_need_no_slot(self):
        service.compute_asset_stats(Asset.objects.get(pk=self.asset.pk))

        self.assertEqual(self.ask().status_code, 200)

    def test_a_failure_is_told_and_holds_nothing(self):
        with (
            mock.patch.object(service, "read_band", side_effect=OSError("storage down")),
            self.assertLogs("georiva.analysis.zonal_stats.on_view", level="ERROR"),
        ):
            failed = self.ask()

        self.assertEqual(failed.status_code, 500)
        self.assertNotIn("storage down", failed.json()["detail"])
        self.assertEqual(self.ask().status_code, 200)

    def test_what_a_dead_request_held_expires(self):
        lock = f"area-statistics:{self.asset.pk}:1"
        with on_view._held(lock), on_view._a_slot():
            for key in (lock, "area-statistics-slot:0"):
                self.assertTrue(0 < cache.ttl(key) <= on_view.HOLD_SECONDS, key)

    def test_waiting_too_long_for_another_viewers_rows_is_refused_for_now(self):
        with mock.patch.object(on_view, "WAIT_SECONDS", 0.2), on_view._held(f"area-statistics:{self.asset.pk}:1"):
            self.assertEqual(self.ask().status_code, 503)

    # -- who may ask, and for what --------------------------------------------

    def test_an_anonymous_visitor_is_not_shown_a_private_collections_asset(self):
        for visibility in ("private", "internal"):
            self.set(visibility=visibility)
            self.assertEqual(self.ask().status_code, 404, visibility)
        self.assertEqual(self.rows(), {})

    def test_a_signed_in_viewers_request_is_checked_for_the_token_the_page_gives(self):
        self.client = Client(enforce_csrf_checks=True)
        dial_org(self.client, "kenya")
        sign_in_member(self.client, slug="kenya")
        self.assertEqual(self.ask().status_code, 403)

        token = get_random_string(32, allowed_chars="abcdef")
        self.client.cookies["csrftoken"] = token
        response = self.client.post(
            reverse("area-statistics"),
            {"asset": self.asset.pk, "level": 1},
            content_type="application/json",
            headers={"X-CSRFToken": token},
        )
        self.assertEqual(response.status_code, 200, response.content)

    def test_another_organisations_asset_is_not_found(self):
        theirs = computing_on_view(make_org_tree(make_organisation("uganda")))

        self.assertEqual(self.ask(asset=theirs).status_code, 404)

    def test_an_asset_that_is_not_a_cog_is_not_found(self):
        Asset.objects.filter(pk=self.asset.pk).update(format=Asset.Format.ZARR)

        self.assertEqual(self.ask().status_code, 404)

    def test_a_level_not_listed_or_with_no_boundaries_is_refused(self):
        self.assertEqual(self.ask(level=3).status_code, 400)  # listed, none loaded
        self.set(boundary_stats_levels=[1])
        self.assertEqual(self.ask(level=2).status_code, 400)
        self.assertEqual(self.rows(), {})

    def test_a_collection_that_is_off_is_refused(self):
        self.set(boundary_stats_timing="off")

        self.assertEqual(self.ask().status_code, 400)
        self.assertEqual(self.rows(), {})

    def test_a_variable_that_is_off_is_refused_and_on_again_shows_what_it_had(self):
        variable = Variable.objects.filter(pk=self.asset.variable_id)
        variable.update(area_statistic="max")
        first = self.ask().json()

        variable.update(has_area_map=False)
        self.assertEqual(self.ask().status_code, 400)

        variable.update(has_area_map=True)
        self.assertEqual(self.ask().json(), {**first, "computed": False})
        self.assertEqual(self.read.call_count, 1)

    def test_what_was_written_before_its_variable_was_turned_on_is_computed(self):
        self.set(boundary_stats_timing="on_arrival")
        Variable.objects.filter(pk=self.asset.variable_id).update(area_map_since=timezone.now())

        self.assertTrue(self.ask().json()["computed"])

    def test_it_is_not_a_get(self):
        self.assertEqual(self.client.get(reverse("area-statistics")).status_code, 405)


class TwoViewersAtOnceTests(TransactionTestCase):
    """Two connections, hence real transactions and threads."""

    def _fixture_teardown(self):
        # No flush: it would take the migrations' data with it. The test removes what it made.
        pass

    def setUp(self):
        patcher = mock.patch("georiva.core.storage.asset_deletion.dispatch")
        patcher.start()
        self.addCleanup(patcher.stop)
        service._shapes_held.clear()
        self.addCleanup(service._shapes_held.clear)
        forget_locks()
        self.addCleanup(forget_locks)
        central = Organisation.objects.get(site__is_default_site=True)
        # Committed for good, so every later run of this kept database would find it.
        unit, made = Unit.objects.get_or_create(name="Celsius", defaults={"symbol": "C"})
        if made:
            self.addCleanup(Unit.objects.filter(pk=unit.pk).delete)
        tree = make_org_tree(central, slug="race-983")
        self.addCleanup(tree["catalog"].delete)
        self.addCleanup(lambda: Item.objects.filter(pk=tree["item"].pk).delete())
        boundary = load_boundary()
        self.addCleanup(boundary.delete)
        self.asset = computing_on_view(tree)

    def test_one_computes_and_the_other_waits_for_its_rows(self):
        reading, go_on = threading.Event(), threading.Event()
        answers = []

        def slow_read(location):
            reading.set()
            go_on.wait(10)
            return band()

        def view():
            try:
                asset = Asset.objects.select_related("item__collection", "variable").get(pk=self.asset.pk)
                answers.append(on_view.ensure_level_stats(asset, 1))
            finally:
                connection.close()

        with mock.patch.object(service, "read_band", side_effect=slow_read) as read:
            first, second = threading.Thread(target=view), threading.Thread(target=view)
            first.start()
            self.assertTrue(reading.wait(10))
            second.start()
            second.join(0.5)
            self.assertTrue(second.is_alive())  # waiting, not computing and not refused
            go_on.set()
            first.join(10)
            second.join(10)

        self.assertEqual(sorted(answers), [False, True])
        self.assertEqual(read.call_count, 1)


class ShapesSharedByThreadsTests(SimpleTestCase):
    def test_threads_computing_over_the_same_shapes_agree(self):
        """Without a lock this ends the process: GEOS builds a shape's index on first use, unguarded."""
        turn = np.linspace(0, 2 * np.pi, 20_000, endpoint=False)
        radius = 10 + 2 * np.sin(40 * turn)
        outline = np.c_[radius * np.cos(turn), radius * np.sin(turn)]
        data = np.random.default_rng(0).normal(size=(200, 200)).astype("float32")
        field = service.Band(data=data, transform=from_bounds(-15, -15, 15, 15, 200, 200), crs="EPSG:4326")
        expected = service.compute_stats_from_band(field, [(1, shapely.Polygon(outline))])

        for _ in range(20):
            shapes = [(1, shapely.Polygon(outline))]
            start = threading.Barrier(8)
            results = []

            def compute(shapes=shapes, start=start, results=results):
                start.wait()
                results.append(service.compute_stats_from_band(field, shapes))

            threads = [threading.Thread(target=compute) for _ in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertEqual(results, [expected] * 8)
