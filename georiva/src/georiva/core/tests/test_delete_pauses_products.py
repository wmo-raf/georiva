"""Deleting a Catalog or a Collection from the Catalogs index says which derived products lose what
they need, and pauses the live ones, as deleting it with its feed does (#1094)."""

from unittest import mock

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Catalog, Collection
from georiva.organisations.testing import dial_org, make_organisation
from georiva.processing.models import DerivedProduct
from georiva.processing.tests.workflow_data import reduce_over_t


class _DeletePausesProducts:
    def setUp(self):
        dial_org(self.client)
        self.client.force_login(get_user_model().objects.create_superuser("admin", "a@test.com", "pw"))
        self.organisation = make_organisation()
        self.monthly = self.collection("chirps", "monthly")
        self.collection("era5", "daily")
        self.reader = self.product("Drought index", "chirps/monthly")
        self.writer = self.product("Rainfall anomaly", "era5/daily")
        Collection.objects.filter(pk=self.monthly.pk).update(derived_by=self.writer.engine_type)
        self.unrelated = self.product("Heavy rain days", "era5/daily")

    def collection(self, catalog, slug):
        catalog = Catalog.objects.create(
            organisation=self.organisation, name=catalog.upper(), slug=catalog, file_format="geotiff"
        )
        return Collection.objects.create(catalog=catalog, name=slug.title(), slug=slug)

    def product(self, name, collection_id):
        return DerivedProduct.objects.create(
            organisation=self.organisation,
            name=name,
            slug=name.lower().replace(" ", "-"),
            graph=reduce_over_t(collection_id=collection_id),
            state=DerivedProduct.State.LIVE,
        )

    def states(self):
        return [DerivedProduct.objects.get(pk=p.pk).state for p in (self.reader, self.writer, self.unrelated)]

    def test_the_page_names_the_products_that_lose_something_and_pauses_none(self):
        soup = BeautifulSoup(self.client.get(self.url()).content, "html.parser")

        self.assertIn("Drought index", soup.select_one(".gr-losing-products__inputs").get_text())
        self.assertIn("Rainfall anomaly", soup.select_one(".gr-losing-products__outputs").get_text())
        self.assertNotIn("Heavy rain days", soup.get_text())
        self.assertEqual(self.states(), ["live", "live", "live"])

    def test_deleting_pauses_the_live_ones(self):
        self.client.post(self.url())

        self.assertFalse(Collection.objects.filter(pk=self.monthly.pk).exists())
        self.assertEqual(self.states(), ["paused", "paused", "live"])

    def test_a_delete_that_fails_pauses_none(self):
        with mock.patch.object(self.deleted, "delete", side_effect=RuntimeError("database went away")):
            self.assertRaises(RuntimeError, self.client.post, self.url())

        self.assertEqual(self.states(), ["live", "live", "live"])

    def test_the_page_says_nothing_of_products_when_none_needs_it(self):
        DerivedProduct.objects.all().delete()

        self.assertNotContains(self.client.get(self.url()), 'class="gr-losing-products"')


class DeletingACollectionTests(_DeletePausesProducts, TestCase):
    deleted = Collection

    def url(self):
        return reverse("collection:delete", args=[self.monthly.pk])


class DeletingACatalogTests(_DeletePausesProducts, TestCase):
    deleted = Catalog

    def url(self):
        return reverse("catalog:delete", args=[self.monthly.catalog_id])
