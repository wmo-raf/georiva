"""A Collection's admin page says whether its Timeseries store is keeping up (ADR 0058).

On the Full Zarr route the panel shows the store's route, build state, the
latest run committed, how many runs it holds, its size, chunk shape, last commit
and last error. On Direct it says only that timeseries are read directly. Only
the owning organisation's admins see it.
"""

from datetime import UTC, datetime

from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Collection
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.testing import dial_org, join_org, make_org_tree, make_organisation
from georiva.organisations.tests.factories import grant_everything, make_user
from georiva.timeseries_store.models import TimeseriesStore

PANEL = 'id="ci-timeseries-title"'


class TimeseriesStorePanelTests(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.admin = grant_everything(make_user("tsadmin"))
        join_org(self.admin, role=OrganisationMembership.Role.ADMIN)
        self.client.force_login(self.admin)
        self.collection = make_org_tree(make_organisation())["collection"]
        self.url = reverse("collection_items_list", args=[self.collection.pk])

    def full_zarr(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_route=Collection.TimeseriesRoute.FULL_ZARR)

    def test_a_direct_collection_says_its_timeseries_are_read_directly(self):
        response = self.client.get(self.url)

        self.assertContains(response, PANEL)
        self.assertContains(response, "read directly from its assets")
        self.assertNotContains(response, "Committed until")

    def test_a_full_zarr_collection_shows_its_stores_state(self):
        self.full_zarr()
        store = TimeseriesStore.of(self.collection)
        TimeseriesStore.objects.filter(pk=store.pk).update(
            status=TimeseriesStore.Status.FAILED,
            error="Icechunk commit conflict",
            committed_runs={"2026-03-01T00:00:00+00:00": 1, "2026-03-02T06:00:00+00:00": 2},
            chunk_shape=[1, 76, 128, 128],
            size_bytes=5 * 1024 * 1024,
            last_commit_at=datetime(2026, 3, 2, 9, 15, tzinfo=UTC),
        )

        response = self.client.get(self.url)

        self.assertContains(response, "Full Zarr")
        self.assertContains(response, "Failed")
        self.assertContains(response, "Committed until")
        self.assertContains(response, "2026-03-02 06:00")
        self.assertContains(response, '<td class="w-font-mono">2</td>', html=True)
        self.assertContains(response, "5.0\xa0MB")
        self.assertContains(response, "1 × 76 × 128 × 128")
        self.assertContains(response, "2026-03-02 09:15")
        self.assertContains(response, "Icechunk commit conflict")

    def test_a_period_store_shows_the_periods_it_has_committed(self):
        self.full_zarr()
        store = TimeseriesStore.of(self.collection)
        TimeseriesStore.objects.filter(pk=store.pk).update(
            status=TimeseriesStore.Status.READY,
            period="year",
            committed_periods={"2024-01-01T00:00:00+00:00": "12@x", "2025-01-01T00:00:00+00:00": "12@y"},
            chunk_shape=[12, 256, 256],
        )

        response = self.client.get(self.url)

        self.assertContains(response, "Covered until")
        self.assertContains(response, "2026-01-01 00:00")
        self.assertContains(response, "Years committed")
        self.assertContains(response, '<td class="w-font-mono">2</td>', html=True)
        self.assertContains(response, "12 × 256 × 256")
        self.assertContains(response, "time × rows × columns")
        self.assertNotContains(response, "No run committed yet")
        self.assertNotContains(response, "Runs committed")
        self.assertNotContains(response, "runs × steps")

    def test_a_direct_collection_that_kept_its_store_offers_to_delete_it(self):
        self.full_zarr()
        store = TimeseriesStore.of(self.collection)
        TimeseriesStore.objects.filter(pk=store.pk).update(size_bytes=3 * 1024 * 1024)
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_route=Collection.TimeseriesRoute.DIRECT)

        response = self.client.get(self.url)

        self.assertContains(response, "is kept but not used")
        self.assertContains(response, "3.0\xa0MB")
        self.assertContains(response, reverse("timeseries_store_discard", args=[self.collection.pk]))
        self.assertNotContains(response, "nothing is built or stored")

    def test_a_full_zarr_forecast_with_no_store_yet_says_none_is_written_until_its_next_run(self):
        self.full_zarr()
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=True)

        response = self.client.get(self.url)

        self.assertContains(response, "Full Zarr")
        self.assertContains(response, "No run has been written yet")
        self.assertContains(response, "when the next run closes")
        self.assertNotContains(response, "calendar period ends")
        self.assertFalse(TimeseriesStore.objects.filter(collection=self.collection).exists())

    def test_a_full_zarr_collection_without_runs_and_no_store_yet_waits_for_its_period_to_end(self):
        self.full_zarr()
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=False, time_resolution="daily")

        response = self.client.get(self.url)

        self.assertContains(response, "once the current calendar period ends")
        self.assertNotContains(response, "No run has been written yet")
        self.assertNotContains(response, "next run closes")

    def test_a_member_who_is_not_an_admin_does_not_see_it(self):
        self.full_zarr()
        TimeseriesStore.of(self.collection)
        member = grant_everything(make_user("tsmember"))
        join_org(member)
        self.client.force_login(member)

        response = self.client.get(self.url)

        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, PANEL)

    def test_another_organisations_admin_cannot_reach_it(self):
        self.full_zarr()
        TimeseriesStore.of(self.collection)
        dial_org(self.client, "elsewhere")
        stranger = grant_everything(make_user("tsstranger"))
        join_org(stranger, "elsewhere", role=OrganisationMembership.Role.ADMIN)
        self.client.force_login(stranger)

        response = self.client.get(self.url)

        self.assertEqual(response.status_code, 404)


class PanelLeadsToTheTimeseriesTabTests(TestCase):
    """The panel is where the Timeseries tab is reached from, for someone the tab would let in (ADR 0059)."""

    def setUp(self):
        dial_org(self.client)
        self.collection = make_org_tree(make_organisation())["collection"]
        self.url = reverse("collection_items_list", args=[self.collection.pk])
        self.tab = reverse("collection_settings", args=[self.collection.pk, "timeseries"])

    def sign_in_admin(self, user):
        join_org(user, role=OrganisationMembership.Role.ADMIN)
        self.client.force_login(user)

    def test_it_leads_to_the_timeseries_tab(self):
        self.sign_in_admin(grant_everything(make_user("tsadmin")))

        response = self.client.get(self.url)

        self.assertContains(response, PANEL)
        self.assertContains(response, f'href="{self.tab}"')

    def test_an_admin_who_may_not_change_collections_sees_the_panel_without_the_link(self):
        from georiva.core.testing import sign_in_member

        user = sign_in_member(self.client, "view_collection", username="looker")
        OrganisationMembership.objects.filter(user=user).update(role=OrganisationMembership.Role.ADMIN)

        response = self.client.get(self.url)

        self.assertContains(response, PANEL)
        self.assertNotContains(response, self.tab)

    def test_nor_is_such_an_admin_offered_a_delete_its_address_would_refuse(self):
        from georiva.core.testing import sign_in_member

        TimeseriesStore.objects.create(collection=self.collection, size_bytes=1)
        user = sign_in_member(self.client, "view_collection", username="looker")
        OrganisationMembership.objects.filter(user=user).update(role=OrganisationMembership.Role.ADMIN)

        response = self.client.get(self.url)

        self.assertContains(response, "kept but not used")
        self.assertNotContains(response, reverse("timeseries_store_discard", args=[self.collection.pk]))
