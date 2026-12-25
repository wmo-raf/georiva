"""Switching a Collection back to Direct asks the admin to confirm deleting its store (#910, ADR 0058).

Driven through the admin as an operator would. The switch is made on the
Collection's Timeseries tab, whose tests hold that it leads here
(``test_timeseries_tab.py``); these hold the question itself, and that either
answer returns to the Collection page (ADR 0059).
"""

import os
import re
import shutil
import tempfile
from unittest import mock

from django.conf import settings
from django.test import TestCase, override_settings
from django.urls import reverse

from georiva.core.models import Catalog, Collection
from georiva.core.storage import storage
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.testing import dial_org, make_organisation
from georiva.organisations.tests.factories import PASSWORD, grant_everything, make_user
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import delete_timeseries_store_repository

from .support import zarr_bucket_away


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

    def collection_page(self):
        return reverse("collection_items_list", args=[self.collection.pk])

    def switch_to_direct(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_route=Collection.TimeseriesRoute.DIRECT)

    def test_the_confirmation_names_the_store_and_deletes_nothing_yet(self):
        self.switch_to_direct()

        response = self.client.get(self.confirm_url())

        self.assertContains(response, "Delete the timeseries store")
        self.assertContains(response, "Surface")
        self.assertRegex(
            response.content.decode(), rf'<a href="{re.escape(self.collection_page())}"[^>]*>\s*Keep it\s*</a>'
        )
        self.assertNotContains(response, "/admin/collection/edit/")
        self.assertTrue(TimeseriesStore.objects.exists())
        self.assertNotEqual(files_under(self.zarr_root), [])

    def test_confirming_deletes_the_repository_and_the_record(self):
        self.switch_to_direct()

        response = self.client.post(self.confirm_url())

        self.assertRedirects(response, self.collection_page())
        self.assertFalse(TimeseriesStore.objects.exists())
        self.assertEqual(files_under(self.zarr_root), [])

    def test_confirming_while_the_bucket_is_away_leaves_its_files_to_the_queued_delete(self):
        self.switch_to_direct()
        repo_path = self.store.repo_path

        with (
            mock.patch.object(delete_timeseries_store_repository, "delay") as queued,
            self.captureOnCommitCallbacks(execute=True),
            zarr_bucket_away(),
        ):
            response = self.client.post(self.confirm_url())

        self.assertRedirects(response, self.collection_page())
        self.assertFalse(TimeseriesStore.objects.exists())
        queued.assert_called_once_with(repo_path)

    def test_a_store_in_use_cannot_be_deleted(self):
        response = self.client.post(self.confirm_url())

        self.assertRedirects(response, self.collection_page())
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
