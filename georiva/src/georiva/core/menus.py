"""The admin menus core owns and plugins register into.

A registration module is imported for its side effects and is nobody's import
target, so the seam a plugin reaches for lives here — the way ``storage`` and the
registries are imported from their own modules rather than from wherever they
happen to be wired up.

Two kinds of group live here (CONTEXT.md, "Settings Menu" and "Apps Menu"):

- **Top-level groups** — Publications and Apps — that core owns and knows no
  child of. A plugin registers into the group's hook; the group hides itself
  when nothing has.
- **Settings groups** — Maps & styling, Website, Instance — that sort the
  Settings menu by who uses each entry. Core's and a plugin's entries register
  into the group's hook (a viewset by setting ``menu_hook`` to it). Wagtail's
  own entries, which register into Settings and nowhere else, are *adopted*:
  found by URL in the Settings hook's answers, placed in the group, and dropped
  from the top level of Settings by :func:`drop_adopted`. An entry nobody claims
  stays at the top level of Settings, so a plugin not yet updated loses nothing.
"""

from dataclasses import dataclass
from functools import cached_property

from django.urls import NoReverseMatch, reverse
from django.utils.translation import gettext_lazy as _
from wagtail import hooks
from wagtail.admin.menu import Menu, MenuItem

#: The hook a publisher plugin registers its menu item through. Core owns the
#: group and knows none of its children — that is what makes them plugins.
PUBLICATIONS_MENU_HOOK = "register_publications_menu_item"

#: The hook a plugin with an app registers its menu item through: usually a
#: submenu of the app's own entries, led by :func:`open_web_app_item`.
APPS_MENU_HOOK = "register_apps_menu_item"

#: The Settings groups' hooks. Core's own entries register into them as well.
MAPS_MENU_HOOK = "register_maps_menu_item"
WEBSITE_MENU_HOOK = "register_website_menu_item"
INSTANCE_MENU_HOOK = "register_instance_menu_item"

#: Wagtail's own Settings hook, whose answers the Settings groups adopt from.
SETTINGS_MENU_HOOK = "register_settings_menu_item"


@dataclass(frozen=True)
class Adopted:
    """One of Wagtail's Settings entries, and where it sits in its group.

    Found by the address it links to, so there is no label string to drift and
    a translated admin matches as well as an English one. ``label`` renames it.
    """

    url_name: str
    args: tuple = ()
    order: int = 1000
    label: str | None = None

    def url(self):
        try:
            return reverse(self.url_name, args=self.args)
        except NoReverseMatch:
            # The app that owns the entry is not installed: nothing to adopt.
            return None


class SettingsGroupMenu(Menu):
    """A Settings group: what registered into its own hook, and what it adopts."""

    def __init__(self, register_hook_name, adopts=lambda: ()):
        super().__init__(register_hook_name=register_hook_name)
        # A callable, because the URL conf (and a settings model's meta) is not
        # ready when this module is imported.
        self._adopts = adopts

    def adopted_urls(self):
        return {url for url in (spec.url() for spec in self._adopts()) if url is not None}

    @cached_property
    def registered_menu_items(self):
        items = Menu.registered_menu_items.func(self)
        wanted = {spec.url(): spec for spec in self._adopts()}
        wanted.pop(None, None)
        # A fresh instance from Wagtail's own hook, never the one the Settings
        # menu holds, so renaming or reordering it here changes nothing there.
        for fn in hooks.get_hooks(SETTINGS_MENU_HOOK):
            item = fn()
            spec = wanted.get(str(item.url))
            if spec is None:
                continue
            item.order = spec.order
            if spec.label is not None:
                item.label = spec.label
            items.append(item)
        return items


def _website_adopts():
    from georiva.pages.home.models import GeoRivaSettings

    meta = GeoRivaSettings._meta
    return (
        Adopted("wagtailsettings:edit", (meta.app_label, meta.model_name), order=10),
        Adopted("wagtailsites:index", order=30),
        Adopted("wagtailredirects:index", order=40),
        # Wagtail's "Collections" are folders of images and documents; a
        # GeoRiva Collection is something else entirely (CONTEXT.md).
        Adopted("wagtailadmin_collections:index", order=50, label=_("Media folders")),
    )


def _instance_adopts():
    return (
        Adopted("wagtailusers_users:index", order=10),
        Adopted("wagtailusers_groups:index", order=20),
    )


#: One menu for the life of the process, as Wagtail's own ``admin_menu`` and
#: ``settings_menu`` are: the hook's answers are cached on the instance, so the
#: instance has to be the same one every request sees.
publications_menu = Menu(register_hook_name=PUBLICATIONS_MENU_HOOK)
apps_menu = Menu(register_hook_name=APPS_MENU_HOOK)

maps_menu = SettingsGroupMenu(MAPS_MENU_HOOK)
website_menu = SettingsGroupMenu(WEBSITE_MENU_HOOK, _website_adopts)
instance_menu = SettingsGroupMenu(INSTANCE_MENU_HOOK, _instance_adopts)

settings_groups = (maps_menu, website_menu, instance_menu)


def drop_adopted(menu_items):
    """Take every adopted entry out of the top level of Settings, in place."""
    adopted = set().union(*(group.adopted_urls() for group in settings_groups))
    menu_items[:] = [item for item in menu_items if str(item.url) not in adopted]


class OpenWebAppMenuItem(MenuItem):
    """A link to where this instance serves one plugin's app, in a new tab.

    The address is the operator's choice (``GEORIVA_WEB_APP_PATH_PREFIX``, a
    rename, a refusal; ADR 0039), so it is read back from the URL conf on every
    request rather than written into the plugin. An app the URL conf does not
    serve has no address, and the item is not shown.
    """

    def __init__(self, plugin, label, **kwargs):
        self.plugin = plugin
        attrs = {"target": "_blank", "rel": "noopener"} | kwargs.pop("attrs", {})
        super().__init__(label, "", attrs=attrs, **kwargs)

    def _mount(self):
        from .web_apps import served_web_apps

        return next((mount for mount in served_web_apps() if mount.plugin == self.plugin), None)

    @property
    def url(self):
        mount = self._mount()
        return mount.path if mount is not None else ""

    @url.setter
    def url(self, value):
        pass

    def is_shown(self, request):
        return self._mount() is not None


def open_web_app_item(plugin, label=None, icon_name="link-external", order=0):
    """The "Open app" item for ``plugin``'s app — its module name, e.g. ``__package__``.

    The plugin places it in its own submenu under Apps; core never adds an app
    to the menu by itself.
    """
    return OpenWebAppMenuItem(plugin, label or _("Open app"), icon_name=icon_name, order=order)
