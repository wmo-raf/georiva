from contextlib import contextmanager

from django.contrib.auth import get_user_model
from django.test import TestCase

User = get_user_model()


class DataMenuTests(TestCase):
    """Every data surface lives under the "Data" menu group: Add Data, Catalogs,
    the feeds, then Download access. Derived products have no menu item at all —
    they are reached from each pull feed's dashboard."""

    def setUp(self):
        self.user = User.objects.create_superuser("admin", "a@a.com", "pw")

    def _request(self, user=None):
        from django.test import RequestFactory

        request = RequestFactory().get("/admin/")
        request.user = user or self.user
        return request

    def _data_labels(self, request):
        from wagtail.admin.menu import admin_menu

        items = admin_menu.menu_items_for_request(request)
        data_item = next((i for i in items if str(i.label) == "Data"), None)
        self.assertIsNotNone(data_item, "No top-level 'Data' menu group found")
        # menu_items_for_request does not sort; the sidebar draws by `order`.
        children = sorted(data_item.menu.menu_items_for_request(request), key=lambda i: i.order)
        return [str(i.label) for i in children]

    def _member_with(self, *codenames):
        from django.contrib.auth.models import Permission

        user = User.objects.create_user("member", "m@x.com", "pw")
        user.user_permissions.add(*Permission.objects.filter(codename__in=codenames))
        return user

    def test_data_group_lists_add_data_catalogs_the_feeds_and_download_access_in_order(self):
        self.assertEqual(
            self._data_labels(self._request()),
            [
                "Add Data",
                "Catalogs",
                "Pull feeds",
                "Push feeds",
                "Download access",
            ],
        )

    def test_download_access_leads_to_the_download_access_page(self):
        from django.urls import reverse
        from wagtail.admin.menu import admin_menu

        request = self._request()
        data_item = next(i for i in admin_menu.menu_items_for_request(request) if str(i.label) == "Data")
        item = next(i for i in data_item.menu.menu_items_for_request(request) if str(i.label) == "Download access")
        self.assertEqual(str(item.url), reverse("data_access"))

    def test_catalogs_leads_to_the_catalogs_index(self):
        from django.urls import reverse
        from wagtail.admin.menu import admin_menu

        request = self._request()
        data_item = next(i for i in admin_menu.menu_items_for_request(request) if str(i.label) == "Data")
        catalogs = next(i for i in data_item.menu.menu_items_for_request(request) if str(i.label) == "Catalogs")
        self.assertEqual(str(catalogs.url), reverse("catalog:index"))

    def test_a_member_who_may_view_catalogs_sees_catalogs(self):
        user = self._member_with("access_admin", "view_catalog")
        self.assertIn("Catalogs", self._data_labels(self._request(user)))

    def test_a_member_with_no_catalog_permission_does_not_see_catalogs(self):
        user = self._member_with("access_admin")
        labels = self._data_labels(self._request(user))
        self.assertNotIn("Catalogs", labels)
        # Every member opens Download access, read-only unless an org admin (ADR 0057 §9).
        self.assertEqual(labels, ["Add Data", "Pull feeds", "Push feeds", "Download access"])

    def test_no_data_surface_is_a_top_level_item(self):
        from wagtail.admin.menu import admin_menu

        labels = [str(i.label) for i in admin_menu.menu_items_for_request(self._request())]
        for old in ("Catalogs", "Pull feeds", "Push feeds", "Derived Products", "Data access", "Download access"):
            self.assertNotIn(old, labels)


class PublicationsMenuTests(TestCase):
    """Core owns the "Publications" group and publisher plugins fill it.

    Core knows nothing about any publisher — that is what makes them plugins —
    so the group is a container with a hook, ``register_publications_menu_item``,
    and no children of its own. It sits after Data, which is the order of the
    data's own life: catalogued, brought in, sent out. And it is absent rather
    than empty when nothing has registered, because a heading with nothing
    under it reads as a page that failed to load.
    """

    def setUp(self):
        self.user = User.objects.create_superuser("admin", "a@a.com", "pw")

    def _request(self):
        from django.test import RequestFactory

        request = RequestFactory().get("/admin/")
        request.user = self.user
        return request

    def _top_level(self):
        from wagtail.admin.menu import admin_menu

        return {str(i.label): i for i in admin_menu.menu_items_for_request(self._request())}

    @contextmanager
    def _publishers(self, *items):
        """The group as it reads with exactly these children registered.

        The menu caches what its hook returned in its instance dict for the life
        of the process, so the cache entry is what gets replaced and restored —
        the test runs beside whatever publisher plugins the instance actually has.
        """
        from unittest.mock import patch

        from georiva.core.menus import publications_menu

        with patch.dict(publications_menu.__dict__, {"registered_menu_items": list(items)}):
            yield

    def test_the_group_sits_after_data(self):
        from wagtail.admin.menu import MenuItem

        with self._publishers(MenuItem("Stub", "/stub/")):
            items = self._top_level()

        self.assertIn("Publications", items)
        self.assertLess(items["Data"].order, items["Publications"].order)

    def test_a_plugin_registers_into_it_through_the_hook(self):
        from wagtail import hooks
        from wagtail.admin.menu import Menu, MenuItem

        from georiva.core.menus import publications_menu

        with hooks.register_temporarily("register_publications_menu_item", lambda: MenuItem("Stub", "/stub/")):
            # A fresh menu over the same hook, so the process-wide cache on the
            # real one is neither read nor written.
            fresh = Menu(register_hook_name=publications_menu.register_hook_name)
            labels = [str(i.label) for i in fresh.menu_items_for_request(self._request())]

        self.assertIn("Stub", labels)

    def test_the_group_hides_itself_when_nothing_has_registered(self):
        with self._publishers():
            items = self._top_level()

        self.assertNotIn("Publications", items)


class ColorRampsMenuTests(TestCase):
    """The ramp catalog is a reference library, so it lives under Settings.

    It is visited a handful of times in an instance's life; the day-to-day route
    is the link on the styling surface. It sits just after Boundaries, among the
    GeoRiva entries at the top of Settings rather than down with Wagtail's own.
    """

    def setUp(self):
        self.user = User.objects.create_superuser("admin", "a@a.com", "pw")

    def _request(self):
        from django.test import RequestFactory

        request = RequestFactory().get("/admin/")
        request.user = self.user
        return request

    def test_color_ramps_is_not_a_top_level_item(self):
        from wagtail.admin.menu import admin_menu

        labels = [str(i.label) for i in admin_menu.menu_items_for_request(self._request())]
        self.assertNotIn("Color Ramps", labels)

    def test_color_ramps_sits_in_settings_just_after_boundaries(self):
        from wagtail.admin.menu import settings_menu

        items = {str(i.label): i for i in settings_menu.menu_items_for_request(self._request())}
        self.assertIn("Color Ramps", items)
        self.assertLess(items["Boundaries"].order, items["Color Ramps"].order)
        self.assertLess(items["Color Ramps"].order, items["Topics"].order)
