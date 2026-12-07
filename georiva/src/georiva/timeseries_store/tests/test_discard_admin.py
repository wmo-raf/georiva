"""Switching a Collection back to Direct asks the admin to confirm deleting its store (#910, ADR 0058).

Driven through the admin as an operator would: the Collection's edit form,
then the confirmation it leads to.
"""

import os
import shutil
import tempfile

from django.conf import settings
from django.test import TestCase, override_settings
from django.urls import reverse
from wagtail.test.utils.form_data import inline_formset, nested_form_data

from georiva.core.models import Catalog, Collection
from georiva.core.storage import storage
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.testing import dial_org, make_organisation
from georiva.organisations.tests.factories import PASSWORD, grant_everything, make_user
from georiva.timeseries_store.models import TimeseriesStore


def files_under(root) -> list[str]:
    return [os.path.join(folder, name) for folder, _, names in os.walk(root) for name in names]


class DiscardStoreAdminTests(TestCase):
    def setUp(self):
        self.zarr_root = tempfile.mkdtemp(prefix="georiva-zarr-")
        self.addCleanup(shutil.rmtree, self.zarr_root, ignore_errors=True)
        override = override_settings(
            STORAGES={
                **settings.STORAGES,
                "georiva-zarr": {
                    "BACKEND": "django.core.files.storage.FileSystemStorage",
                    "OPTIONS": {"location": self.zarr_root},
                },
            }
        )
        override.enable()
        self.addCleanup(override.disable)
        storage.forget_buckets()
        self.addCleanup(storage.forget_buckets)

        org = make_organisation()
        catalog = Catalog.objects.create(
            organisation=org, name="NWP", slug="nwp", file_format=Catalog.FileFormat.GEOTIFF
        )
        self.collection = Collection.objects.create(
            catalog=catalog,
            name="Surface",
            slug="surface",
            is_forecast=True,
            timeseries_route=Collection.TimeseriesRoute.FULL_ZARR,
        )
        self.store = TimeseriesStore.of(self.collection)
        repo = os.path.join(self.zarr_root, self.store.repo_path, "snapshots")
        os.makedirs(repo)
        with open(os.path.join(repo, "one"), "wb") as handle:
            handle.write(b"chunk")

        self.user = user = grant_everything(make_user("amina"))
        OrganisationMembership.objects.create(user=user, organisation=org, role=OrganisationMembership.Role.ADMIN)
        dial_org(self.client)
        self.client.login(username="amina", password=PASSWORD)

    def confirm_url(self):
        return reverse("timeseries_store_discard", args=[self.collection.pk])

    def save_route(self, route):
        collection = self.collection
        return self.client.post(
            reverse("collection:edit", args=[collection.pk]),
            nested_form_data(
                {
                    "name": collection.name,
                    "catalog": collection.catalog_id,
                    "description": "",
                    "bounds": "",
                    "crs": collection.crs,
                    "time_resolution": "",
                    "is_active": "on",
                    "visibility": collection.visibility,
                    "sort_order": 0,
                    "is_forecast": "on",
                    "forecast_horizon_hours": "",
                    "boundary_stats_levels": [],
                    "timeseries_route": route,
                    "slug": collection.slug,
                    "variables": inline_formset([], initial=0),
                }
            ),
        )

    def switch_to_direct(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_route=Collection.TimeseriesRoute.DIRECT)

    def test_switching_to_direct_asks_to_delete_the_store(self):
        response = self.save_route(Collection.TimeseriesRoute.DIRECT)

        self.assertRedirects(response, self.confirm_url(), fetch_redirect_response=False)
        self.collection.refresh_from_db()
        self.assertEqual(self.collection.timeseries_route, Collection.TimeseriesRoute.DIRECT)

    def test_saving_without_switching_does_not_ask(self):
        response = self.save_route(Collection.TimeseriesRoute.FULL_ZARR)

        self.assertRedirects(response, reverse("catalog:index"), fetch_redirect_response=False)

    def test_the_confirmation_names_the_store_and_deletes_nothing_yet(self):
        self.switch_to_direct()

        response = self.client.get(self.confirm_url())

        self.assertContains(response, "Delete the timeseries store")
        self.assertContains(response, "Surface")
        self.assertTrue(TimeseriesStore.objects.exists())
        self.assertNotEqual(files_under(self.zarr_root), [])

    def test_confirming_deletes_the_repository_and_the_record(self):
        self.switch_to_direct()

        response = self.client.post(self.confirm_url())

        self.assertRedirects(
            response, reverse("collection:edit", args=[self.collection.pk]), fetch_redirect_response=False
        )
        self.assertFalse(TimeseriesStore.objects.exists())
        self.assertEqual(files_under(self.zarr_root), [])

    def test_a_store_in_use_cannot_be_deleted(self):
        response = self.client.post(self.confirm_url())

        self.assertEqual(response.status_code, 302)
        self.assertTrue(TimeseriesStore.objects.exists())
        self.assertNotEqual(files_under(self.zarr_root), [])

    def test_another_organisations_collection_is_not_found(self):
        self.switch_to_direct()
        other = make_organisation("other")
        OrganisationMembership.objects.create(
            user=self.user, organisation=other, role=OrganisationMembership.Role.ADMIN
        )
        dial_org(self.client, other.slug)

        response = self.client.post(self.confirm_url())

        self.assertEqual(response.status_code, 404)
        self.assertTrue(TimeseriesStore.objects.exists())
