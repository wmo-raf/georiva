"""Rows only the pipeline or a wizard writes have no default add or edit form (#920).

Wagtail gives every registered model an add form and an edit form. For the
models in :data:`GUARDED` they are switched off: a hand-written row is one no
feed fills, and a hand-edited one breaks what the pipeline keyed on it.

The guard asks the URL resolver, not the source, so a viewset registered next
month — by core or by a plugin — is caught the day it lands, for the instance
admin as much as anyone: an address that does not exist refuses everybody.

To guard another model, add it to :data:`GUARDED`.
"""

from django.contrib.auth import get_user_model
from django.test import SimpleTestCase, TestCase
from django.urls import get_resolver, include, path, reverse
from wagtail.admin.admin_url_finder import AdminURLFinder
from wagtail.admin.viewsets.model import ModelViewSet

from georiva.core.models import Asset, Item
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation
from georiva.organisations.tests.urlsweep import flatten_url_patterns

User = get_user_model()

#: Models with no add or edit address.
GUARDED = (Item, Asset)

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
