from functools import wraps

from adminboundarymanager.models import AdminBoundarySettings
from adminboundarymanager.views import load_boundary, preview_boundary
from django.contrib.auth.decorators import user_passes_test
from django.urls import path, reverse, reverse_lazy
from django.utils.safestring import mark_safe
from django.utils.translation import gettext_lazy as _
from wagtail import hooks
from wagtail.admin.menu import Menu, MenuItem, SubmenuMenuItem
from wagtail.models import Site
from wagtail.snippets.models import register_snippet

from .boundaries import after_boundary_settings, before_boundary_settings, keeping_catalogs_clipped
from .menus import (
    MAPS_MENU_HOOK,
    apps_menu,
    drop_adopted,
    instance_menu,
    maps_menu,
    publications_menu,
    website_menu,
)
from .views import (
    add_data_select,
    collection_history,
    collection_items_list,
    collection_styling,
    feed_collections,
    feed_settings,
    plugin_list,
    variable_area_fit,
    variable_area_preview,
    variable_area_style_colours,
    variable_area_style_stops,
    variable_preview_step,
    variable_style_colours,
    variable_style_stops,
    variable_styling,
)
from .views.catalog_settings import catalog_settings
from .views.collection_settings import collection_settings
from .views.feeds import feed_list, feed_list_results, pull_feeds_redirect, push_feeds_redirect
from .views.item_deletion import collection_items_delete
from .views.source_unit import correct_source_unit
from .views.style_templates import StyleTemplateViewSet
from .views.summary_items import CatalogSummaryItem, CollectionSummaryItem, PluginSummaryItem
from .views.trace import item_trace
from .views.variable_settings import variable_settings
from .views.viewsets import AssetViewSet, BoundaryChooserViewSet, ItemViewSet, admin_viewsets, catalog_viewset


@hooks.register("register_admin_urls")
def urlconf_georivacore():
    return [
        path("data/add/", add_data_select, name="add_data"),
        # One listing of every feed, pull, push and harvest (#939).
        path("feeds/", feed_list, name="feed_list"),
        # Results-only fragment the search box swaps in via AJAX.
        path("feeds/results/", feed_list_results, name="feed_list_results"),
        # The two listings it replaced, sent to it with their kind filtered.
        path("data-feeds/", pull_feeds_redirect),
        path("push-feeds/", push_feeds_redirect),
        path("collection/<int:collection_pk>/items/", collection_items_list, name="collection_items_list"),
        path("collection/<int:collection_pk>/items/delete/", collection_items_delete, name="collection_items_delete"),
        path("collection/<int:collection_pk>/history/", collection_history, name="collection_history"),
        path("item/<int:item_id>/trace/", item_trace, name="item_trace"),
        path("collection/<int:collection_pk>/styling/", collection_styling, name="collection_styling"),
        path(
            "collection/<int:collection_pk>/styling/<int:variable_pk>/",
            variable_styling,
            name="variable_styling",
        ),
        path(
            "collection/<int:collection_pk>/styling/<int:variable_pk>/stops/",
            variable_style_stops,
            name="variable_style_stops",
        ),
        path(
            "collection/<int:collection_pk>/styling/<int:variable_pk>/colours/",
            variable_style_colours,
            name="variable_style_colours",
        ),
        path(
            "collection/<int:collection_pk>/styling/<int:variable_pk>/area-stops/",
            variable_area_style_stops,
            name="variable_area_style_stops",
        ),
        path(
            "collection/<int:collection_pk>/styling/<int:variable_pk>/area-colours/",
            variable_area_style_colours,
            name="variable_area_style_colours",
        ),
        path(
            "collection/<int:collection_pk>/styling/<int:variable_pk>/area-preview/",
            variable_area_preview,
            name="variable_area_preview",
        ),
        path(
            "collection/<int:collection_pk>/styling/<int:variable_pk>/area-fit/",
            variable_area_fit,
            name="variable_area_fit",
        ),
        path(
            "collection/<int:collection_pk>/styling/<int:variable_pk>/preview-step/",
            variable_preview_step,
            name="variable_preview_step",
        ),
        path(
            "collection/<int:collection_pk>/variables/<int:variable_pk>/correct-source-unit/",
            correct_source_unit,
            name="variable_correct_source_unit",
        ),
        path("plugins/", plugin_list, name="plugin_list"),
        # Settings tabs (ADR 0059): one area per kind of object, each with its own addresses.
        *collection_settings.urls(),
        *catalog_settings.urls(),
        *variable_settings.urls(),
        *feed_settings.urls(),
        *feed_collections.urls(),
    ]


# The "Data" menu group holds every data surface: creation (Add Data) first,
# then Catalogs, then Feeds — pull, push and harvest in one listing (#939) —
# then Download access — who may take the files. Catalogs is the Catalog
# viewset's own menu item, so who sees it is still decided by the viewset's
# permission policy. Download access is
# shown to every member, who see it read-only unless an org admin (ADR 0057 §9).
# Derived products (ADR 0066 §21) are shown to who may view them.
class DerivedProductsMenuItem(MenuItem):
    def is_shown(self, request):
        from wagtail.permission_policies import ModelPermissionPolicy

        from georiva.processing.models import DerivedProduct

        return ModelPermissionPolicy(DerivedProduct).user_has_permission(request.user, "view")


class AddDataMenuItem(MenuItem):
    """Shown to whoever may set up some kind of feed."""

    def is_shown(self, request):
        from georiva.core.feed_permissions import may_add_any

        return may_add_any(request.user)


@hooks.register("register_admin_menu_item")
def register_data_menu():
    return SubmenuMenuItem(
        _("Data"),
        Menu(
            items=[
                AddDataMenuItem(_("Add Data"), reverse_lazy("add_data"), icon_name="plus", order=10),
                catalog_viewset.get_menu_item(order=20),
                MenuItem(_("Feeds"), reverse_lazy("feed_list"), icon_name="file-import", order=30),
                DerivedProductsMenuItem(
                    _("Derived products"), reverse_lazy("products_list"), icon_name="cogs", order=40
                ),
                MenuItem(_("Download access"), reverse_lazy("data_access"), icon_name="lock", order=50),
            ]
        ),
        icon_name="folder-open-inverse",
        order=400,
    )


# The "Publications" menu group: what goes *out*, after Data, which is what
# comes in. Empty by construction — every child arrives through the hook above —
# and a SubmenuMenuItem hides itself when its menu has nothing to show, so an
# instance with no publisher installed has no "Publications" entry at all.
@hooks.register("register_admin_menu_item")
def register_publications_menu():
    return SubmenuMenuItem(
        _("Publications"),
        publications_menu,
        icon_name="globe",
        order=500,
    )


# The "Apps" menu group: the apps this instance serves beside its catalog, the
# same word the public portal's navbar uses. Like Publications it is empty by
# construction — each app's plugin registers its own submenu through
# ``APPS_MENU_HOOK``, usually led by ``open_web_app_item`` — and absent when no
# plugin has. Core never adds an app to it by itself.
@hooks.register("register_admin_menu_item")
def register_apps_menu():
    return SubmenuMenuItem(
        _("Apps"),
        apps_menu,
        icon_name="desktop",
        order=600,
    )


# The Settings menu in groups, by who uses each entry (CONTEXT.md, "Settings
# Menu"). Organisation (100) is the organisations app's own. Each group hides
# itself when nothing in it is shown to the user, as any submenu does.
@hooks.register("register_settings_menu_item")
def register_maps_settings_group():
    return SubmenuMenuItem(_("Maps & styling"), maps_menu, icon_name="palette", order=200)


@hooks.register("register_settings_menu_item")
def register_website_settings_group():
    return SubmenuMenuItem(_("Website"), website_menu, icon_name="site", order=300)


@hooks.register("register_settings_menu_item")
def register_instance_settings_group():
    return SubmenuMenuItem(_("Instance"), instance_menu, icon_name="cogs", order=400)


@hooks.register("register_admin_viewset")
def register_viewset():
    return admin_viewsets + [
        BoundaryChooserViewSet("boundary_chooser"),
        StyleTemplateViewSet(),
    ]


def instance_boundary_site():
    """The one site whose ``AdminBoundarySettings`` governs boundary loads."""
    return Site.objects.get(is_default_site=True)


def on_instance_boundary_settings(view):
    """Make ``AdminBoundarySettings.for_request`` resolve to the instance site.

    The package reads ``data_source`` and the country list from the settings row
    of the request's site, i.e. the host's organisation, but writes the single
    instance-wide ``AdminBoundary`` table. Wagtail caches the request's site on
    the request, so pinning it before the view runs pins every settings read in
    it without copying the view.
    """

    @wraps(view)
    def pinned(request, *args, **kwargs):
        request._wagtail_site = instance_boundary_site()
        return view(request, *args, **kwargs)

    return pinned


# The package gates its two views on "holds any page permission", which every
# editor does, yet a load rewrites the instance-wide AdminBoundary table
# (SHARED_REFERENCE_DATA, written by the instance admin alone, ADR 0011). The
# menu below is superuser-only; these keep the URLs in step with it. order=-1
# runs this hook before the package's, so Django resolves our wrapped views
# first; the paths and names are the package's own, so reverse() is unchanged.
@hooks.register("register_admin_urls", order=-1)
def urlconf_boundary_loader_superuser_only():
    superuser_only = user_passes_test(lambda user: user.is_superuser)
    return [
        path(
            "load-boundary/",
            superuser_only(on_instance_boundary_settings(keeping_catalogs_clipped(load_boundary))),
            name="adminboundarymanager_load_boundary",
        ),
        path("preview-boundary/", superuser_only(preview_boundary), name="adminboundarymanager_preview_boundary"),
    ]


# Taking a country out of the boundary settings deletes its boundaries: say which catalogs lost theirs.
hooks.register("before_edit_setting", before_boundary_settings)
hooks.register("after_edit_setting", after_boundary_settings)


def boundary_settings_url(site=None):
    """Where Wagtail edits ``AdminBoundarySettings`` (for ``site``, if given).

    Derived from the model's own meta rather than spelled out, so it stays
    correct if the app or model is ever renamed — and so it matches, character
    for character, the URL ``adminboundarymanager`` builds for the same page.
    """
    args = [AdminBoundarySettings._meta.app_label, AdminBoundarySettings._meta.model_name]
    if site is not None:
        args.append(site.pk)
    return reverse("wagtailsettings:edit", args=args)


class SuperuserMenuItem(MenuItem):
    """Shown to the instance admin alone.

    Administrative boundaries are SHARED_REFERENCE_DATA (ADR 0011): no
    organisation owns them and every organisation reads them, so a reload
    rewrites the dataset the whole instance depends on. That is the instance
    admin's act, not an org admin's — and not a page editor's.
    """

    def is_shown(self, request):
        return bool(request.user.is_superuser)


class InstanceBoundarySettingsMenuItem(SuperuserMenuItem):
    """Links to the instance site's settings, the row the loader actually reads."""

    @property
    def url(self):
        return boundary_settings_url(instance_boundary_site())

    @url.setter
    def url(self, value):
        pass


# Boundaries are configuration, not data anybody browses: a submenu of Settings'
# "Maps & styling" group, not a top-level sidebar group. The two pages come from adminboundarymanager,
# whose own ViewSetGroup existed only to draw the menu we are replacing — we no
# longer register it, so its duplicate /boundary-loader/ URL is gone too.
@hooks.register(MAPS_MENU_HOOK)
def register_boundaries_menu_item():
    return SubmenuMenuItem(
        _("Boundaries"),
        Menu(
            items=[
                SuperuserMenuItem(
                    _("Load Data"), reverse_lazy("adminboundarymanager_preview_boundary"), icon_name="upload", order=10
                ),
                InstanceBoundarySettingsMenuItem(
                    _("Settings"),
                    "#",
                    icon_name="cogs",
                    order=20,
                ),
            ]
        ),
        icon_name="map",
        order=30,
    )


# ``@register_setting`` puts its own "Admin boundary settings" entry in this
# menu, which would sit beside ours pointing at the same page. Drop it, matching
# on the URL so there is no label string to drift. Our submenu survives the
# filter: a SubmenuMenuItem's url is "#", never the settings URL.
@hooks.register("construct_settings_menu")
def hide_duplicate_boundary_settings(request, menu_items):
    settings_url = boundary_settings_url()
    menu_items[:] = [item for item in menu_items if item.url != settings_url]


# Wagtail's own entries a Settings group has adopted (Users, Sites, …) are shown
# in the group, so they leave the top level here (core/menus.py).
@hooks.register("construct_settings_menu")
def hide_adopted_settings_entries(request, menu_items):
    drop_adopted(menu_items)


register_snippet(ItemViewSet)
register_snippet(AssetViewSet)


@hooks.register("register_log_actions")
def register_item_deletion_log_actions(actions):
    from wagtail.log_actions import LogFormatter

    from .item_deletion import ITEMS_DELETED_ACTION

    @actions.register_action(ITEMS_DELETED_ACTION)
    class ItemsDeleted(LogFormatter):
        label = _("Delete items")

        def format_message(self, log_entry):
            data = log_entry.data or {}
            runs = data.get("reference_times") or []
            message = _("Deleted %(count)s items, valid %(start)s to %(end)s") % {
                "count": data.get("count", "?"),
                "start": data.get("time_start", "?"),
                "end": data.get("time_end", "?"),
            }
            if len(runs) == 1:
                message += _(", of the %(run)s run") % {"run": runs[0]}
            elif runs:
                message += _(", of %(n)d runs") % {"n": len(runs)}
            return message


@hooks.register("before_bulk_action")
def send_item_bulk_delete_to_the_items_page(request, action_type, objects, action_class_instance):
    """The snippet listing's bulk delete would skip what an item delete sets in motion (ADR 0053 §2)."""
    from django.shortcuts import redirect
    from wagtail.admin import messages

    from .models import Item

    if action_type != "delete" or getattr(action_class_instance, "model", None) is not Item:
        return None
    messages.error(request, _("Delete items from their collection's items page."))
    return redirect("catalog:index")


@hooks.register("construct_main_menu")
def hide_some_menus(request, menu_items):
    hidden_menus = ["documents", "help", "snippets", "reports"]

    menu_items[:] = [item for item in menu_items if item.name not in hidden_menus]


@hooks.register("construct_homepage_panels")
def add_feed_health_panel(request, panels):
    """How the organisation's feeds are doing now (ADR 0064)."""
    from .views.feed_health import FeedHealthPanel

    panels.append(FeedHealthPanel())


@hooks.register("construct_homepage_summary_items")
def construct_homepage_summary_items(request, summary_items):
    hidden_summary_items = ["PagesSummaryItem", "DocumentsSummaryItem", "ImagesSummaryItem"]

    summary_items[:] = [item for item in summary_items if item.__class__.__name__ not in hidden_summary_items]

    summary_items[:] = [
        CatalogSummaryItem(request),
        CollectionSummaryItem(request),
        PluginSummaryItem(request),
    ]


# wagtailadmin/generic/base.html wraps main_content in a bare .nice-padding,
# which pads the sides only — Wagtail's own pages add w-mt-8 where they need
# top space. Our function-based-view pages render straight into that wrapper,
# so give the slim-header + bare-nice-padding pairing the same breathing room.
@hooks.register("insert_global_admin_css")
def go_button_css():
    from django.templatetags.static import static
    from django.utils.html import format_html

    return format_html('<link rel="stylesheet" href="{}">', static("core/css/go_button.css"))


# The Settings tab strip is included by pages of several apps (ADR 0059).
@hooks.register("insert_global_admin_css")
def settings_tabs_css():
    from django.templatetags.static import static
    from django.utils.html import format_html

    return format_html('<link rel="stylesheet" href="{}">', static("core/css/settings_tabs.css"))


@hooks.register("insert_global_admin_css")
def main_content_breathing_space():
    return mark_safe("<style>.w-sticky.w-z-header + .nice-padding { margin-top: 2rem; }</style>")


@hooks.register("register_icons")
def register_icons(icons):
    return icons + [
        "wagtailfontawesomesvg/solid/circle-nodes.svg",
        "wagtailfontawesomesvg/solid/map-pin.svg",
        "wagtailfontawesomesvg/solid/location-pin.svg",
        "wagtailfontawesomesvg/solid/location-dot.svg",
        "wagtailfontawesomesvg/solid/plug.svg",
        "wagtailfontawesomesvg/solid/hourglass-start.svg",
        "wagtailfontawesomesvg/solid/hourglass-end.svg",
        "wagtailfontawesomesvg/solid/hourglass-half.svg",
        "wagtailfontawesomesvg/solid/paper-plane.svg",
        "wagtailfontawesomesvg/solid/puzzle-piece.svg",
        "wagtailfontawesomesvg/solid/up-down.svg",
        "wagtailfontawesomesvg/solid/plus-minus.svg",
        "wagtailfontawesomesvg/solid/palette.svg",
        "wagtailfontawesomesvg/solid/map.svg",
        "wagtailfontawesomesvg/solid/file-import.svg",
        "wagtailfontawesomesvg/solid/hashtag.svg",
        "wagtailfontawesomesvg/solid/save.svg",
    ]
