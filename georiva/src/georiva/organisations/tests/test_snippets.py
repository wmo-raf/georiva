"""A snippet's admin pages are served only when something scopes them.

What scopes them is ``OrgScopedViewSetMixin`` on the viewset they are registered
with; a model registered without it has no pages, unless it is shared reference data.
"""

from unittest import mock

from django.test import SimpleTestCase, TestCase, override_settings
from django.urls import reverse
from wagtail.snippets.models import get_snippet_models
from wagtail.snippets.views.snippets import SnippetViewSet

from georiva.core.models import Asset
from georiva.ingestion.models import FileIngestion
from georiva.organisations.access import OWN_MODULE_PREFIX
from georiva.organisations.ownership import is_shared_reference
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.scoping import OrgScopedViewSetMixin
from georiva.organisations.testing import make_org_tree

from .factories import PASSWORD, make_user


class RegisteredSnippetTests(SimpleTestCase):
    def test_every_snippet_core_registers_is_scoped(self):
        unscoped = [
            model._meta.label
            for model in get_snippet_models()
            if model.__module__.startswith(OWN_MODULE_PREFIX)
            and not is_shared_reference(model)
            and not isinstance(model.snippet_viewset, OrgScopedViewSetMixin)
        ]
        self.assertEqual(unscoped, [], "register these with a viewset that mixes in OrgScopedViewSetMixin")


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class SnippetPageTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.asset = make_org_tree(provision_organisation(name="Kenya Met", slug="kenya"))["asset"]
        make_user("root", superuser=True)

    def setUp(self):
        self.client.login(username="root", password=PASSWORD)
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def asset_urls(self):
        pages, chooser = "wagtailsnippets_georivacore_asset", "wagtailsnippetchoosers_georivacore_asset"
        return [
            reverse(f"{pages}:list"),
            reverse(f"{pages}:usage", args=[self.asset.pk]),
            reverse(f"{pages}:history", args=[self.asset.pk]),
            reverse(f"{chooser}:choose"),
            reverse(f"{chooser}:chosen", args=[self.asset.pk]),
        ]

    def test_a_scoped_snippets_pages_are_served(self):
        for url in self.asset_urls():
            with self.subTest(url=url):
                self.assertEqual(self.client.get(url).status_code, 200)

    def test_an_unscoped_snippets_pages_are_not_found(self):
        """A plugin's bare ``register_snippet`` on a model an organisation owns."""
        with mock.patch.object(Asset, "snippet_viewset", SnippetViewSet(model=Asset)):
            for url in self.asset_urls():
                with self.subTest(url=url):
                    self.assertEqual(self.client.get(url).status_code, 404)

    def test_a_file_ingestion_has_no_snippet_pages(self):
        """Its record is read on the ingestion pages; nobody edits or deletes one by hand."""
        row = FileIngestion.objects.create(bucket="sources", file_path="uganda/x/y/z.tif")
        base = "/admin/snippets/georivaingestion/fileingestion/"
        for url in (base, f"{base}edit/{row.pk}/", f"{base}history/{row.pk}/", f"{base}delete/{row.pk}/"):
            with self.subTest(url=url):
                self.assertEqual(self.client.get(url).status_code, 404)
        self.client.post(f"{base}delete/{row.pk}/")
        self.assertTrue(FileIngestion.objects.filter(pk=row.pk).exists())
