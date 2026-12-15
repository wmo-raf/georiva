"""Area statistics of a virtual forecast, read from its Upstream store when viewed (ADR 0065 §12, #984)."""

import threading
from unittest import mock

from django.test import TestCase, override_settings
from django.urls import reverse

from georiva.analysis.zonal_stats import on_view, service
from georiva.analysis.zonal_stats.models import BoundaryZonalStats
from georiva.core.models import Asset, Collection, Variable
from georiva.core.values import store as store_module
from georiva.harvest import upstream
from georiva.harvest.testing import LocalStore, StoreArray, StoreVariable, StoreVector
from georiva.organisations.models import Organisation
from georiva.organisations.testing import dial_org, make_organisation

from .test_on_view import forget_locks, load_boundary


def filled(value):
    import numpy as np

    return lambda run, step: np.full((4, 8), value, dtype="f4")


@override_settings(ALLOWED_HOSTS=["*"])
class StoreAreaStatisticsTests(TestCase):
    def setUp(self):
        for forget in (service._shapes_held.clear, service._given_up.clear, store_module.KEPT.clear, forget_locks):
            forget()
            self.addCleanup(forget)
        dial_org(self.client, "kenya")
        # 10°W–10°E, 10°S–10°N: over the store's cells centred on 5°E, 5°N and 5°S.
        self.boundary, self.level_2 = load_boundary(), load_boundary(level=2)
        organisation = Organisation.objects.filter(slug="kenya").first() or make_organisation("kenya")
        self.store = LocalStore(
            self, arrays=[StoreArray("temperature_2m"), StoreArray("u", filled(3)), StoreArray("v", filled(4))]
        )
        self.harvested = self.store.harvest(
            organisation,
            variables={
                "temperature_2m": StoreVariable("temperature", source_unit="K", unit="degC"),
                "u": StoreVariable("wind-u", source_unit="m/s"),
                "v": StoreVariable("wind-v", source_unit="m/s"),
            },
            vectors=[StoreVector("wind-speed", "u", "v", Variable.TransformType.VECTOR_MAGNITUDE)],
        )
        Collection.objects.filter(pk=self.harvested.collection.pk).update(
            boundary_stats_timing="on_view", boundary_stats_levels=[1, 2, 3], visibility="public"
        )
        patcher = mock.patch.object(upstream, "open_repository", wraps=upstream.open_repository)
        self.opened = patcher.start()
        self.addCleanup(patcher.stop)

    def asset(self, slug="temperature", step=0):
        assets = Asset.objects.filter(item__collection=self.harvested.collection, variable__slug=slug)
        return assets.order_by("item__reference_time", "item__time")[step]

    def ask(self, asset=None, level=1):
        return self.client.post(
            reverse("area-statistics"),
            {"asset": (asset or self.asset()).pk, "level": level},
            content_type="application/json",
        )

    def means(self, asset):
        rows = BoundaryZonalStats.objects.filter(item=asset.item, variable=asset.variable)
        return dict(rows.values_list("boundary_id", "mean"))

    def failing(self, error):
        return mock.patch.object(store_module._OpenStore, "field", side_effect=error)

    def test_picking_a_level_computes_it_in_the_source_unit(self):
        response = self.ask()

        self.assertEqual(response.status_code, 200, response.content)
        self.assertTrue(response.json()["computed"])
        self.assertTrue(response.json()["has_values"])
        # Rows 2 and 3 of the first column of 0…31 laid out north first, eight to a row: 8 and 16, in K.
        self.assertEqual(self.means(self.asset())[self.boundary.pk], 12.0)

    def test_one_read_computes_every_level_offered(self):
        self.ask(level=1)
        self.assertEqual(self.means(self.asset()), {self.boundary.pk: 12.0, self.level_2.pk: 12.0})

        with self.failing(AssertionError("read again")):
            self.assertFalse(self.ask(level=2).json()["computed"])

    def test_a_vector_variable_is_computed_from_its_u_and_v(self):
        speed = self.asset("wind-speed")

        self.assertEqual(self.ask(speed).status_code, 200)
        self.assertEqual(self.means(speed)[self.boundary.pk], 5.0)

    def test_the_store_is_opened_once_for_several_maps(self):
        for step in range(3):
            self.assertTrue(self.ask(self.asset(step=step)).json()["computed"])

        self.assertEqual(self.opened.call_count, 1)

    def test_an_asset_written_since_is_read_from_the_store_opened_again(self):
        self.ask()
        asset = self.asset()
        asset.save()

        self.assertTrue(self.ask(asset).json()["computed"])
        self.assertEqual(self.opened.call_count, 2)

    # -- when it cannot be had -------------------------------------------------

    def assert_told(self, response, status, words):
        self.assertEqual(response.status_code, status, response.content)
        self.assertIn(words, response.json()["detail"])
        self.assertEqual(self.means(self.asset()), {})

    def test_an_upstream_that_fails_says_so_and_can_be_asked_again(self):
        with self.failing(OSError("https://secret.example refused")), self.assertLogs(on_view.logger, "WARNING"):
            response = self.ask()

        self.assert_told(response, 503, "did not answer")
        self.assertNotIn("secret", response.json()["detail"])
        self.assertIn("Retry-After", response.headers)
        self.assertEqual(self.ask().status_code, 200)

    def test_an_upstream_that_is_too_slow_is_given_up_on(self):
        go_on = threading.Event()
        self.addCleanup(go_on.set)
        with (
            mock.patch.object(service, "STORE_READ_SECONDS", 0.1),
            mock.patch.object(store_module._OpenStore, "field", side_effect=lambda wanted: go_on.wait(10)),
            self.assertLogs(on_view.logger, "WARNING"),
        ):
            response = self.ask()

        self.assert_told(response, 503, "did not answer")

    def test_no_other_read_of_a_store_starts_while_one_given_up_on_still_runs(self):
        go_on, started = threading.Event(), []

        def stuck(wanted):
            started.append(wanted)
            go_on.wait(10)

        self.addCleanup(go_on.set)
        with (
            mock.patch.object(service, "STORE_READ_SECONDS", 0.1),
            mock.patch.object(store_module._OpenStore, "field", side_effect=stuck),
            self.assertLogs(on_view.logger, "WARNING"),
        ):
            self.ask()
            self.assert_told(self.ask(self.asset(step=1)), 503, "did not answer")
            self.assertEqual(len(started), 1)

            go_on.set()
            service._given_up[self.store.href].exception(10)

        self.assertEqual(self.ask().status_code, 200)

    def test_whoever_waited_for_a_read_that_failed_does_not_wait_for_another(self):
        asset = self.asset()
        waited = mock.patch.object(on_view, "monotonic", side_effect=[0.0, 30.0])
        with waited, self.failing(AssertionError("read")) as read, self.assertLogs(on_view.logger, "WARNING"):
            self.assert_told(self.ask(asset), 503, "did not answer")

        read.assert_not_called()

    def test_an_array_the_upstream_no_longer_has_is_the_feeds_to_put_right(self):
        Asset.objects.filter(pk=self.asset().pk).update(store_array="renamed_upstream")

        with self.assertLogs(on_view.logger, "WARNING"):
            self.assert_told(self.ask(), 502, "administrator")

    def test_a_step_the_upstream_no_longer_holds_says_so(self):
        with self.failing(store_module.StepNotHeld("no step")), self.assertLogs(on_view.logger, "WARNING"):
            self.assert_told(self.ask(), 502, "no longer has this time")

    def test_data_the_feed_may_not_read_says_who_can_put_it_right(self):
        refused = store_module.StoreDataNotPinned("s3://elsewhere/")
        with self.failing(refused), self.assertLogs(on_view.logger, "WARNING"):
            response = self.ask()

        self.assert_told(response, 502, "administrator")
        self.assertNotIn("elsewhere", response.json()["detail"])

    def test_our_own_failure_is_not_blamed_on_the_upstream(self):
        with (
            mock.patch.object(service, "persist_stats", side_effect=RuntimeError("database")),
            self.assertLogs(on_view.logger, "ERROR"),
        ):
            self.assert_told(self.ask(), 500, "could not be computed")

    # -- limits ----------------------------------------------------------------

    @override_settings(GEORIVA_AREA_STATISTICS_MAX_CONCURRENT=0, GEORIVA_AREA_STATISTICS_MAX_CONCURRENT_UPSTREAM=1)
    def test_it_has_a_limit_of_its_own(self):
        self.assertEqual(self.ask().status_code, 200)

        with override_settings(GEORIVA_AREA_STATISTICS_MAX_CONCURRENT_UPSTREAM=0):
            self.assertEqual(self.ask(self.asset(step=1)).status_code, 503)

    # -- as data arrives -------------------------------------------------------

    def test_nothing_computes_it_as_data_arrives(self):
        from .tasks import compute_boundary_zonal_stats

        Collection.objects.filter(pk=self.harvested.collection.pk).update(boundary_stats_timing="on_arrival")
        with self.assertLogs("georiva.analysis.zonal_stats.tasks", "WARNING"):
            compute_boundary_zonal_stats(self.asset().pk, asked=True)

        self.assertEqual(self.means(self.asset()), {})
        self.assertEqual(self.ask().status_code, 200)
