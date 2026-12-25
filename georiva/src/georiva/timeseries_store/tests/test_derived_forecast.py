"""A derived product's forecast collection cannot have a Timeseries store, and the admin says so (#1081, ADR 0058).

A run is written once it has closed, and only ingestion and harvest say when one has: a product's output has no run
to close.
"""

from django.test import TestCase
from django.urls import reverse
from django.utils.html import escape

from georiva.analysis.timeseries.tests import at
from georiva.core.models import Collection, Item
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.testing import dial_org, join_org
from georiva.organisations.tests.factories import grant_everything, make_user
from georiva.timeseries_store.models import TimeseriesStore

from .test_runs_that_exist import HeldUpdatesMixin

REASON = "A derived product's forecast collection cannot have a timeseries store"
DIRECT, FULL_ZARR = Collection.TimeseriesRoute.DIRECT, Collection.TimeseriesRoute.FULL_ZARR


class DerivedForecastMixin(HeldUpdatesMixin):
    def setUp(self):
        super().setUp()
        self.change(derived_by="product:1", timeseries_route=DIRECT)
        self.add_run(at(1, 0), {at(1, 0): 10.0, at(1, 6): 20.0})  # items with a run, and no run row

    def change(self, **fields) -> None:
        Collection.objects.filter(pk=self.collection.pk).update(**fields)
        self.collection.refresh_from_db()

    def sign_in(self) -> None:
        dial_org(self.client, self.organisation.slug)
        admin = grant_everything(make_user("tsadmin"))
        join_org(admin, self.organisation.slug, role=OrganisationMembership.Role.ADMIN)
        self.client.force_login(admin)

    def page(self):
        return self.client.get(reverse("collection_items_list", args=[self.collection.pk]))

    def tab(self):
        return self.client.get(reverse("collection_settings", args=[self.collection.pk, "timeseries"]))


class DerivedForecastTests(DerivedForecastMixin, TestCase):
    def test_switched_to_full_zarr_its_store_is_blocked_with_the_reason(self):
        self.save(self.collection, timeseries_route=FULL_ZARR)
        self.drain()

        self.assertEqual(self.store.status, TimeseriesStore.Status.BLOCKED)
        self.assertIn(REASON, self.store.blocked_because)
        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0)])

    def test_the_sweep_blocks_a_store_that_says_it_is_ready(self):
        self.change(timeseries_route=FULL_ZARR)
        TimeseriesStore.of(self.collection)
        TimeseriesStore.objects.update(status=TimeseriesStore.Status.READY)

        self.sweep()

        self.assertEqual(self.store.status, TimeseriesStore.Status.BLOCKED)
        self.assertIn(REASON, self.store.blocked_because)

    def test_the_panel_and_the_timeseries_tab_say_why(self):
        self.save(self.collection, timeseries_route=FULL_ZARR)
        self.sign_in()

        self.assertContains(self.page(), escape(REASON))
        self.assertContains(self.tab(), escape(REASON))

    def test_the_tab_says_so_before_full_zarr_is_chosen(self):
        self.sign_in()

        self.assertContains(self.tab(), escape(REASON))

    def test_with_no_store_yet_the_panel_does_not_promise_one(self):
        self.change(timeseries_route=FULL_ZARR)
        self.sign_in()

        response = self.page()
        self.assertContains(response, escape(REASON))
        self.assertNotContains(response, "when the next run closes")

    def test_it_clears_when_the_collection_is_no_longer_a_forecast_or_a_products(self):
        self.sign_in()
        for change in ({"derived_by": ""}, {"is_forecast": False, "time_resolution": "daily"}):
            with self.subTest(change):
                self.change(derived_by="product:1", is_forecast=True, timeseries_route=DIRECT)
                self.save(self.collection, timeseries_route=FULL_ZARR)
                self.assertEqual(self.store.status, TimeseriesStore.Status.BLOCKED)

                self.change(**change)
                self.sweep()
                self.drain()

                self.assertEqual((self.store.status, self.store.blocked_because), (TimeseriesStore.Status.READY, ""))
                self.assertNotContains(self.page(), escape(REASON))
                self.assertNotContains(self.tab(), escape(REASON))

    def test_a_products_output_without_runs_keeps_a_store(self):
        self.change(is_forecast=False, time_resolution="daily")
        self.save(self.collection, timeseries_route=FULL_ZARR)

        self.assertNotEqual(self.store.status, TimeseriesStore.Status.BLOCKED)


class ProductDeletedOutputsKeptTests(DerivedForecastMixin, TestCase):
    """The product is deleted and its collection kept: nothing says a product made it but its items (#1081)."""

    KEPT = "made by a derived product"

    def setUp(self):
        super().setUp()
        Item.objects.filter(collection=self.collection).update(properties={"derivation": {"product": "product:1"}})
        self.save(self.collection, timeseries_route=FULL_ZARR)
        self.change(derived_by="")

    def test_its_store_stays_blocked_with_the_reason_that_is_true_now(self):
        self.sweep()
        self.sign_in()

        self.assertEqual(self.store.status, TimeseriesStore.Status.BLOCKED)
        self.assertIn(self.KEPT, self.store.blocked_because)
        self.assertContains(self.page(), self.KEPT)
        self.assertContains(self.tab(), self.KEPT)

    def test_a_store_already_ready_is_blocked_by_the_sweep(self):
        TimeseriesStore.objects.update(status=TimeseriesStore.Status.READY, blocked_because="")

        self.sweep()

        self.assertEqual(self.store.status, TimeseriesStore.Status.BLOCKED)

    def test_a_run_a_feed_brings_unblocks_it(self):
        self.sweep()
        self.add_run(at(2, 0), {at(2, 0): 30.0})
        self.close_run(at(2, 0))
        self.drain()

        self.assertEqual(self.store.status, TimeseriesStore.Status.READY)
        self.assertEqual(list(self.store.committed()), [at(2, 0)])

    def test_a_forecast_waiting_for_its_first_run_is_not_blocked(self):
        for items in ("a feed's, its run not recorded yet", "none"):
            with self.subTest(items):
                if items == "none":
                    Item.objects.filter(collection=self.collection).delete()
                else:
                    Item.objects.filter(collection=self.collection).update(properties={})

                self.sweep()
                self.drain()

                self.assertEqual(self.store.status, TimeseriesStore.Status.READY)
