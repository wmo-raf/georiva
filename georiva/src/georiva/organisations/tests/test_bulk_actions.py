"""A bulk action acts on the host organisation's rows and on no others.

The user is the instance admin, who may enter every organisation and holds every
permission, so the host is the only thing that separates the two.
"""

from django.test import TestCase, override_settings
from django.urls import reverse

from georiva.core.models import Asset
from georiva.ingestion.models import FileIngestion, RunIngestion
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.testing import make_org_tree

from .factories import PASSWORD, make_user


def bulk_url(model, query, action="delete"):
    return reverse("wagtail_bulk_action", args=[model._meta.app_label, model._meta.model_name, action]) + f"?{query}"


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class SnippetBulkActionTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.kenya_tree = make_org_tree(provision_organisation(name="Kenya Met", slug="kenya"))
        cls.uganda_tree = make_org_tree(provision_organisation(name="Uganda Met", slug="uganda"))
        cls.kenya_asset = cls.kenya_tree["asset"]
        cls.uganda_asset = cls.uganda_tree["asset"]
        make_user("root", is_superuser=True, is_staff=True)

    def setUp(self):
        self.client.login(username="root", password=PASSWORD)
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def test_everything_in_the_listing_means_this_organisations_rows(self):
        response = self.client.post(bulk_url(Asset, "id=all"))
        self.assertEqual(response.status_code, 302)
        self.assertEqual(list(Asset.objects.all()), [self.uganda_asset])

    def test_the_confirmation_page_names_only_this_organisations_rows(self):
        response = self.client.get(bulk_url(Asset, "id=all"))
        self.assertEqual([entry["item"] for entry in response.context["items"]], [self.kenya_asset])

    def test_everything_in_a_filtered_listing_is_refused(self):
        """A bulk action takes the rows the listing shows, or none."""
        for query in ("id=all&q=nothing", "id=all&format=cog"):
            with self.subTest(query=query):
                self.assertEqual(self.client.post(bulk_url(Asset, query)).status_code, 302)
                self.assertTrue(Asset.objects.filter(pk=self.kenya_asset.pk).exists())

    def test_everything_with_a_blank_filter_or_a_page_number_is_the_whole_listing(self):
        self.client.post(bulk_url(Asset, "id=all&q=&p=2"))
        self.assertFalse(Asset.objects.filter(pk=self.kenya_asset.pk).exists())

    def test_another_organisations_row_is_not_found(self):
        """Named alone or among this organisation's own, and nothing is changed."""
        for query in (f"id={self.uganda_asset.pk}", f"id={self.kenya_asset.pk}&id={self.uganda_asset.pk}"):
            with self.subTest(query=query):
                self.assertEqual(self.client.get(bulk_url(Asset, query)).status_code, 404)
                self.assertEqual(self.client.post(bulk_url(Asset, query)).status_code, 404)
                self.assertEqual(Asset.objects.count(), 2)

    def test_this_organisations_row_is_deleted(self):
        self.client.post(bulk_url(Asset, f"id={self.kenya_asset.pk}"))
        self.assertEqual(list(Asset.objects.all()), [self.uganda_asset])

    def test_another_organisations_model_run_is_not_found(self):
        run = RunIngestion.objects.create(
            collection=self.uganda_tree["collection"], reference_time="2026-01-01T00:00:00Z"
        )
        self.assertEqual(self.client.post(bulk_url(RunIngestion, f"id={run.pk}")).status_code, 404)
        self.assertTrue(RunIngestion.objects.filter(pk=run.pk).exists())

    def test_a_model_that_names_no_organisation_has_no_bulk_actions(self):
        row = FileIngestion.objects.create(bucket="sources", file_path="uganda/x/y/z.tif")
        for query in (f"id={row.pk}", "id=all"):
            with self.subTest(query=query):
                self.assertEqual(self.client.post(bulk_url(FileIngestion, query)).status_code, 404)
                self.assertTrue(FileIngestion.objects.filter(pk=row.pk).exists())
