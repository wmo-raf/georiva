"""Rows only the pipeline or a wizard writes have no default add or edit form (#920).

Wagtail gives every registered model an add form and an edit form. For the
models in :data:`GUARDED` they are switched off: a hand-written row is one no
feed fills, and a hand-edited one breaks what the pipeline keyed on it.

The guard asks the URL resolver, not the source, so a viewset registered next
month — by core or by a plugin — is caught the day it lands, for the instance
admin as much as anyone: an address that does not exist refuses everybody.

To guard another model, add it to :data:`GUARDED`.
"""

import re

from django.contrib.auth import get_user_model
from django.test import SimpleTestCase, TestCase
from django.urls import Resolver404, get_resolver, include, path, resolve, reverse
from wagtail.admin.admin_url_finder import AdminURLFinder
from wagtail.admin.viewsets.model import ModelViewSet

from georiva.core.models import Asset, Catalog, Collection, Item, Variable
from georiva.core.views.catalog_settings import catalog_settings
from georiva.core.views.collection_settings import collection_settings
from georiva.core.views.variable_settings import variable_settings
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation
from georiva.organisations.tests.urlsweep import flatten_url_patterns

User = get_user_model()

#: Models with no add or edit address.
GUARDED = (Catalog, Collection, Variable, Item, Asset)

#: The names Wagtail's viewsets give the routes of the two default forms.
DEFAULT_FORM_ROUTE_NAMES = {"add", "edit"}


def _model_of(pattern):
    """The model a route's view was built for, or ``None``."""
    callback = pattern.callback
    model = getattr(callback, "view_initkwargs", {}).get("model")
    return model or getattr(getattr(callback, "view_class", None), "model", None)


def default_form_routes(url_patterns, models=GUARDED):
    """The add and edit routes under ``url_patterns`` for any of ``models``, sorted."""
    return sorted(
        f"{prefix}{pattern.pattern}"
        for pattern, prefix in flatten_url_patterns(url_patterns)
        if pattern.name in DEFAULT_FORM_ROUTE_NAMES and _model_of(pattern) in models
    )


class NoDefaultFormsTests(SimpleTestCase):
    def test_no_add_or_edit_address_exists_for_a_guarded_model(self):
        self.assertEqual(default_form_routes(get_resolver().url_patterns), [])

    def test_the_guard_sees_a_viewset_registered_again(self):
        for model in GUARDED:
            with self.subTest(model=model.__name__):
                viewset = ModelViewSet("reopened", model=model, exclude_form_fields=[])
                patterns = [path("admin/reopened/", include(viewset.get_urlpatterns()))]

                self.assertEqual(
                    default_form_routes(patterns),
                    ["admin/reopened/edit/<int:pk>/", "admin/reopened/new/"],
                )

    def test_the_guard_leaves_other_models_alone(self):
        viewset = ModelViewSet("users", model=User, exclude_form_fields=[])
        patterns = [path("admin/users/", include(viewset.get_urlpatterns()))]

        self.assertEqual(default_form_routes(patterns), [])


class ItemAndAssetAdminTests(TestCase):
    """What is left for Item and Asset: listings, to browse what the pipeline wrote."""

    def setUp(self):
        tree = make_org_tree(make_organisation())
        self.rows = {
            "item": tree["item"],
            "asset": tree["asset"],
        }
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("root", "root@x.com", "pw"))

    def listing(self, model):
        return reverse(f"wagtailsnippets_georivacore_{model}:list")

    def test_the_listings_open_and_offer_no_add_or_edit(self):
        for model, row in self.rows.items():
            with self.subTest(model=model):
                response = self.client.get(self.listing(model))

                self.assertContains(response, str(row))
                self.assertNotContains(response, f"{self.listing(model)}add/")
                self.assertNotContains(response, f"{self.listing(model)}edit/")
                self.assertNotContains(response, f"Add {model}")
                self.assertNotContains(response, f"Edit '{row}'")

    def test_the_old_addresses_are_not_found_for_the_instance_admin_too(self):
        for model, row in self.rows.items():
            for address in (f"{self.listing(model)}add/", f"{self.listing(model)}edit/{row.pk}/"):
                with self.subTest(address=address):
                    self.assertEqual(self.client.get(address).status_code, 404)
                    self.assertEqual(self.client.post(address, {}).status_code, 404)

    def test_the_pages_beside_a_listing_link_to_no_removed_address(self):
        for model, row in self.rows.items():
            pages = [
                reverse(f"wagtailsnippets_georivacore_{model}:usage", args=[row.pk]),
                reverse(f"wagtailsnippets_georivacore_{model}:history", args=[row.pk]),
                reverse(f"wagtailsnippetchoosers_georivacore_{model}:choose"),
            ]
            for page in pages:
                with self.subTest(page=page):
                    response = self.client.get(page)

                    self.assertEqual(response.status_code, 200)
                    self.assertNotContains(response, f"{self.listing(model)}add/")
                    self.assertNotContains(response, f"{self.listing(model)}edit/")
                    self.assertNotContains(response, "w-header-button")

    def test_the_rest_of_the_admin_is_given_no_edit_address(self):
        # Usage listings and the like ask Wagtail's finder where a row is edited.
        finder = AdminURLFinder(User.objects.get(username="root"))

        for model, row in self.rows.items():
            with self.subTest(model=model):
                self.assertIsNone(finder.get_edit_url(row))


def admin_links(response) -> set[str]:
    """Every address inside the admin that a page links or posts to, without its query string."""
    return set(re.findall(r'(?:href|action)="(/admin/[^"#?]*)', response.content.decode()))


class CatalogAndCollectionAdminTests(TestCase):
    """What is left for a Catalog and a Collection: the index, the Collection page, and their deletes."""

    def setUp(self):
        tree = make_org_tree(make_organisation())
        self.catalog, self.collection, self.variable = tree["catalog"], tree["collection"], tree["variable"]
        self.empty = Catalog.objects.create(
            organisation=tree["organisation"], name="Empty", slug="empty", file_format=Catalog.FileFormat.GEOTIFF
        )
        dial_org(self.client)
        self.root = User.objects.create_superuser("root", "root@x.com", "pw")
        self.client.force_login(self.root)
        self.index = reverse("catalog:index")
        self.collection_page = reverse("collection_items_list", args=[self.collection.pk])
        self.old_addresses = [
            "/admin/catalog/new/",
            f"/admin/catalog/edit/{self.catalog.pk}/",
            "/admin/collection/new/",
            f"/admin/collection/edit/{self.collection.pk}/",
        ]

    def test_the_old_addresses_are_not_found_for_the_instance_admin_too(self):
        for address in self.old_addresses:
            with self.subTest(address=address):
                self.assertEqual(self.client.get(address).status_code, 404)
                self.assertEqual(self.client.post(address, {"name": "Renamed"}).status_code, 404)

        self.catalog.refresh_from_db()
        self.assertNotEqual(self.catalog.name, "Renamed")
        self.assertEqual(Catalog.objects.count(), 2)
        self.assertEqual(Collection.objects.count(), 1)

    def test_the_catalogs_index_offers_no_way_to_add(self):
        response = self.client.get(self.index)

        self.assertEqual(response.status_code, 200)
        for affordance in ("Add catalog", "Add Catalog", "Add collection", "Add Collection", "add one", "Edit catalog"):
            self.assertNotContains(response, affordance)
        for address in self.old_addresses:
            self.assertNotContains(response, address)

    def test_the_index_with_no_catalogs_offers_no_way_to_add_one(self):
        Catalog.objects.all().delete()

        response = self.client.get(self.index)

        self.assertContains(response, "There are no Catalogs to display")
        self.assertNotContains(response, "add one")
        self.assertNotContains(response, "/admin/catalog/new/")

    def test_an_empty_catalog_says_its_collections_come_from_its_feed(self):
        response = self.client.get(self.index)

        self.assertContains(response, "they come from the feed that fills the catalog")

    def test_a_collections_name_opens_the_collection_page(self):
        response = self.client.get(self.index)

        self.assertRegex(
            response.content.decode(),
            rf'<a [^>]*href="{re.escape(self.collection_page)}"[^>]*>\s*{re.escape(self.collection.name)}\s*</a>',
        )
        self.assertNotContains(response, f"Edit &#x27;{self.collection}&#x27;")

    def test_the_index_and_the_collection_page_link_nowhere_that_does_not_resolve(self):
        for page in (self.index, self.collection_page):
            links = admin_links(self.client.get(page))
            self.assertTrue(links)
            for link in sorted(links):
                with self.subTest(page=page, link=link):
                    try:
                        resolve(link)
                    except Resolver404:
                        self.fail(f"{page} links to {link}, which does not resolve")

    def test_deleting_a_collection_asks_then_deletes(self):
        delete = reverse("collection:delete", args=[self.collection.pk])
        self.assertContains(self.client.get(self.index), delete)

        asked = self.client.get(delete)
        self.assertEqual(asked.status_code, 200)
        self.assertTrue(Collection.objects.filter(pk=self.collection.pk).exists())

        response = self.client.post(delete)

        # The index opens at the Catalog the Collection was in (#933).
        self.assertRedirects(response, f"{self.index}?node=catalog%3A{self.catalog.pk}")
        self.assertFalse(Collection.objects.filter(pk=self.collection.pk).exists())

    def test_deleting_a_catalog_asks_then_deletes(self):
        delete = reverse("catalog:delete", args=[self.empty.pk])
        self.assertContains(self.client.get(self.index), delete)

        asked = self.client.get(delete)
        self.assertEqual(asked.status_code, 200)
        self.assertTrue(Catalog.objects.filter(pk=self.empty.pk).exists())

        response = self.client.post(delete)

        self.assertRedirects(response, self.index)
        self.assertFalse(Catalog.objects.filter(pk=self.empty.pk).exists())

    def test_the_pages_beside_them_link_to_no_removed_address(self):
        pages = [
            reverse("catalog:delete", args=[self.catalog.pk]),
            reverse("catalog:history", args=[self.catalog.pk]),
            reverse("catalog:usage", args=[self.catalog.pk]),
            reverse("collection:delete", args=[self.collection.pk]),
            reverse("collection:history", args=[self.collection.pk]),
            reverse("collection:usage", args=[self.collection.pk]),
            reverse("catalog_chooser:choose"),
        ]
        for page in pages:
            with self.subTest(page=page):
                response = self.client.get(page)

                self.assertEqual(response.status_code, 200)
                for address in ("/admin/catalog/new/", "/admin/catalog/edit/", "/admin/collection/new/"):
                    self.assertNotContains(response, address)
                self.assertNotContains(response, "/admin/collection/edit/")

    def test_the_rest_of_the_admin_is_given_no_edit_address(self):
        finder = AdminURLFinder(self.root)

        for row in (self.catalog, self.collection):
            with self.subTest(model=type(row).__name__):
                self.assertIsNone(finder.get_edit_url(row))

    def test_no_settings_tab_offers_download_access(self):
        # It is set on the Download access page and nowhere else (ADR 0057, ADR 0059).
        for area, row in (
            (catalog_settings, self.catalog),
            (collection_settings, self.collection),
            (variable_settings, self.variable),
        ):
            for tab in area.tabs_for(row):
                with self.subTest(area=type(area).__name__, tab=tab.slug):
                    response = self.client.get(area.tab_url(row, tab.slug))

                    self.assertEqual(response.status_code, 200)
                    self.assertNotContains(response, 'name="download_access"')
