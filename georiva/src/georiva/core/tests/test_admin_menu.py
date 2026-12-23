from contextlib import contextmanager

from django.contrib.auth import get_user_model
from django.test import TestCase

User = get_user_model()


class DataMenuTests(TestCase):
    """Every data surface lives under the "Data" menu group: Add Data, Catalogs,
    the feeds, Derived products, then Download access."""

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

    def _member_with(self, *codenames, username="member"):
        from django.contrib.auth.models import Permission

        user = User.objects.create_user(username, f"{username}@x.com", "pw")
        user.user_permissions.add(*Permission.objects.filter(codename__in=codenames))
        return user

    def test_data_group_lists_add_data_catalogs_the_feeds_derived_products_and_download_access_in_order(self):
        self.assertEqual(
            self._data_labels(self._request()),
            [
                "Add Data",
                "Catalogs",
                "Feeds",
                "Derived products",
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
        self.assertEqual(labels, ["Feeds", "Download access"])

    def test_a_member_who_may_set_up_a_feed_sees_add_data(self):
        for codename in ("add_datafeed", "add_pushfeed"):
            with self.subTest(codename):
                user = self._member_with("access_admin", codename, username=codename)
                self.assertIn("Add Data", self._data_labels(self._request(user)))

    def test_no_data_surface_is_a_top_level_item(self):
        from wagtail.admin.menu import admin_menu

        labels = [str(i.label) for i in admin_menu.menu_items_for_request(self._request())]
        surfaces = (
            "Catalogs",
            "Feeds",
            "Pull feeds",
            "Push feeds",
            "Derived Products",
            "Data access",
            "Download access",
        )
        for old in surfaces:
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


class SettingsMenuTests(TestCase):
    """Settings is sorted into groups by who uses each entry (CONTEXT.md, "Settings Menu").

    Organisation is the org admin's; Maps & styling holds the reference
    libraries a map is drawn with; Website the public portal's configuration;
    Instance how this deployment runs. Wagtail's own entries are adopted into a
    group by the address they link to, and leave the top level. An entry nobody
    claims — a plugin not yet updated — stays at the top level, so this pins
    what core places, not the whole of Settings.
    """

    def setUp(self):
        self.user = User.objects.create_superuser("admin", "a@a.com", "pw")

    def _request(self, user=None):
        from django.test import RequestFactory

        request = RequestFactory().get("/admin/")
        request.user = user or self.user
        return request

    def _top_level(self, user=None):
        from wagtail.admin.menu import settings_menu

        return {str(i.label): i for i in settings_menu.menu_items_for_request(self._request(user))}

    def _group(self, label, user=None):
        group = self._top_level(user)[label]
        children = sorted(group.menu.menu_items_for_request(self._request(user)), key=lambda i: i.order)
        return [str(i.label) for i in children]

    def test_the_groups_follow_organisation_in_order(self):
        items = self._top_level()
        self.assertLess(items["Maps & styling"].order, items["Website"].order)
        self.assertLess(items["Website"].order, items["Instance"].order)

    def test_maps_and_styling_holds_the_reference_libraries(self):
        self.assertEqual(self._group("Maps & styling"), ["Color Ramps", "Style Templates", "Boundaries", "Towns"])

    def test_website_holds_the_portal_configuration(self):
        self.assertEqual(self._group("Website"), ["GeoRiva Settings", "Topics", "Sites", "Redirects", "Media folders"])

    def test_instance_starts_with_users_groups_and_unattributed_events(self):
        # Plugins register after these (a publisher's serving status, say).
        self.assertEqual(self._group("Instance")[:3], ["Users", "Groups", "Unattributed events"])

    def test_media_folders_are_wagtails_collections(self):
        from django.urls import reverse

        group = self._top_level()["Website"]
        item = next(i for i in group.menu.menu_items_for_request(self._request()) if str(i.label) == "Media folders")
        self.assertEqual(str(item.url), reverse("wagtailadmin_collections:index"))

    def test_nothing_placed_in_a_group_is_left_at_the_top_level(self):
        labels = set(self._top_level())
        for placed in (
            "Color Ramps",
            "Style Templates",
            "Boundaries",
            "Towns",
            "GeoRiva Settings",
            "Topics",
            "Sites",
            "Redirects",
            "Collections",
            "Users",
            "Groups",
            "Unattributed events",
            "API keys",
        ):
            self.assertNotIn(placed, labels)

    def test_workflows_are_off(self):
        labels = set(self._top_level())
        self.assertNotIn("Workflows", labels)
        self.assertNotIn("Workflow tasks", labels)

    def test_adopting_an_entry_leaves_wagtails_own_untouched(self):
        """The group holds a copy: the Settings hook's own Collections item keeps its name."""
        from wagtail import hooks

        labels = [str(fn().label) for fn in hooks.get_hooks("register_settings_menu_item")]
        self.assertIn("Collections", labels)
        self.assertNotIn("Media folders", labels)

    def test_a_member_with_no_instance_rights_sees_no_instance_group(self):
        from django.contrib.auth.models import Permission

        member = User.objects.create_user("member", "m@x.com", "pw")
        member.user_permissions.add(Permission.objects.get(codename="access_admin"))
        self.assertNotIn("Instance", self._top_level(member))

    def test_a_plugin_registers_into_a_group_through_its_hook(self):
        from wagtail import hooks
        from wagtail.admin.menu import MenuItem

        from georiva.core.menus import INSTANCE_MENU_HOOK, SettingsGroupMenu

        with hooks.register_temporarily(INSTANCE_MENU_HOOK, lambda: MenuItem("Stub", "/stub/")):
            fresh = SettingsGroupMenu(INSTANCE_MENU_HOOK)
            labels = [str(i.label) for i in fresh.menu_items_for_request(self._request())]

        self.assertIn("Stub", labels)


class AppsMenuTests(TestCase):
    """Core owns the "Apps" group; each app's plugin registers its own submenu.

    Like Publications it has no children of its own and is absent when nothing
    has registered. Its "Open app" item is core's, because the address an app
    is served at is the operator's choice, read back from the URL conf.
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
    def _apps(self, *items):
        from unittest.mock import patch

        from georiva.core.menus import apps_menu

        with patch.dict(apps_menu.__dict__, {"registered_menu_items": list(items)}):
            yield

    def test_the_group_sits_after_publications_and_before_organisations(self):
        from wagtail.admin.menu import MenuItem

        with self._apps(MenuItem("Stub", "/stub/")):
            items = self._top_level()

        self.assertIn("Apps", items)
        self.assertLess(items["Data"].order, items["Apps"].order)
        self.assertLess(500, items["Apps"].order)
        self.assertLess(items["Apps"].order, 800)

    def test_the_group_hides_itself_when_nothing_has_registered(self):
        with self._apps():
            self.assertNotIn("Apps", self._top_level())

    def test_a_plugin_registers_into_it_through_the_hook(self):
        from wagtail import hooks
        from wagtail.admin.menu import Menu, MenuItem

        from georiva.core.menus import APPS_MENU_HOOK

        with hooks.register_temporarily(APPS_MENU_HOOK, lambda: MenuItem("Stub", "/stub/")):
            fresh = Menu(register_hook_name=APPS_MENU_HOOK)
            labels = [str(i.label) for i in fresh.menu_items_for_request(self._request())]

        self.assertIn("Stub", labels)


class OpenWebAppItemTests(TestCase):
    """The "Open app" item points at where the URL conf serves the plugin's app."""

    def _request(self):
        from django.test import RequestFactory

        request = RequestFactory().get("/admin/")
        request.user = User.objects.create_superuser("admin", "a@a.com", "pw")
        return request

    @contextmanager
    def _served(self, *mounts):
        from unittest.mock import patch

        with patch("georiva.core.web_apps.served_web_apps", return_value=list(mounts)):
            yield

    def _mount(self, plugin, path):
        from georiva.core.web_apps import WebAppMount

        return WebAppMount(plugin=plugin, slug="x", index="x/index.html", name="X", path=path)

    def test_it_links_to_the_served_address_in_a_new_tab(self):
        from georiva.core.menus import open_web_app_item

        item = open_web_app_item("some_plugin")
        with self._served(self._mount("some_plugin", "/tools/renamed/")):
            self.assertTrue(item.is_shown(self._request()))
            self.assertEqual(item.url, "/tools/renamed/")
        self.assertEqual(item.attrs["target"], "_blank")

    def test_it_is_hidden_when_the_app_is_not_served(self):
        from georiva.core.menus import open_web_app_item

        item = open_web_app_item("some_plugin")
        with self._served(self._mount("another_plugin", "/app/another/")):
            self.assertFalse(item.is_shown(self._request()))
