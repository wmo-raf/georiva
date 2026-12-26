from django.urls import path
from wagtail import hooks
from wagtail.admin.viewsets.model import ModelViewSet

from georiva.organisations.scoping import OrgScopedViewSetMixin

from .models import DataFeed
from .registry import data_feed_viewset_registry
from .utils import get_all_child_models
from .views import (
    data_feed_add_select,
    data_feed_delete,
    data_feed_detail,
    data_feed_edit,
    data_feed_fetch_run_cancel,
    data_feed_fetch_run_detail,
    data_feed_fetch_run_history,
    data_feed_fetch_run_progress,
    data_feed_fetch_run_recover,
    data_feed_fetch_runs,
    data_feed_ingestions,
    data_feed_settings_collections,
    definition_collection_add,
    definition_collection_edit,
    definition_collection_remove_confirm,
    definition_collection_vars_edit,
    setup_wizard_select,
    wizard_done,
    wizard_provision,
    wizard_step1_catalog,
    wizard_step2_feed,
    wizard_step3_collections,
)
from .viewsets import (
    DataFeedCreateView,
    DataFeedDeleteView,
    DataFeedEditView,
    admin_viewsets,
)


@hooks.register("register_admin_urls")
def urlconf_georivasources():
    return [
        path(
            "data-feeds/<int:feed_pk>/fetch-runs/<int:run_pk>/history/",
            data_feed_fetch_run_history,
            name="data_feed_fetch_run_history",
        ),
        path("data-feeds/select/", data_feed_add_select, name="data_feed_add_select"),
        path("data-feeds/<int:pk>/", data_feed_detail, name="data_feed_detail"),
        path(
            "data-feeds/<int:pk>/settings/collections/",
            data_feed_settings_collections,
            name="data_feed_settings_collections",
        ),
        path("data-feeds/<int:feed_pk>/fetch-runs/", data_feed_fetch_runs, name="data_feed_fetch_runs"),
        path(
            "data-feeds/<int:feed_pk>/fetch-runs/<int:run_pk>/",
            data_feed_fetch_run_detail,
            name="data_feed_fetch_run_detail",
        ),
        path(
            "data-feeds/<int:feed_pk>/fetch-runs/<int:run_pk>/progress/",
            data_feed_fetch_run_progress,
            name="data_feed_fetch_run_progress",
        ),
        path(
            "data-feeds/<int:feed_pk>/fetch-runs/<int:run_pk>/recover/",
            data_feed_fetch_run_recover,
            name="data_feed_fetch_run_recover",
        ),
        path(
            "data-feeds/<int:feed_pk>/fetch-runs/<int:run_pk>/cancel/",
            data_feed_fetch_run_cancel,
            name="data_feed_fetch_run_cancel",
        ),
        path("data-feeds/<int:feed_pk>/ingestions/", data_feed_ingestions, name="data_feed_ingestions"),
        path("data-feeds/<int:pk>/edit/", data_feed_edit, name="data_feed_edit"),
        path("data-feeds/<int:pk>/delete/", data_feed_delete, name="data_feed_delete"),
        path("data-feeds/setup-wizard/", setup_wizard_select, name="setup_wizard_select"),
        path("data-feeds/setup-wizard/<str:model_name>/catalog/", wizard_step1_catalog, name="wizard_step1_catalog"),
        path("data-feeds/setup-wizard/<str:model_name>/feed/", wizard_step2_feed, name="wizard_step2_feed"),
        path(
            "data-feeds/setup-wizard/<str:model_name>/collections/",
            wizard_step3_collections,
            name="wizard_step3_collections",
        ),
        path("data-feeds/setup-wizard/<str:model_name>/provision/", wizard_provision, name="wizard_provision"),
        path("data-feeds/setup-wizard/done/<int:feed_pk>/", wizard_done, name="wizard_done"),
        path(
            "data-feeds/<int:feed_pk>/collections/add/<str:definition_key>/",
            definition_collection_add,
            name="definition_collection_add",
        ),
        path(
            "data-feeds/<int:feed_pk>/collections/<int:link_pk>/edit/",
            definition_collection_edit,
            name="definition_collection_edit",
        ),
        path(
            "data-feeds/<int:feed_pk>/collections/<int:link_pk>/remove/",
            definition_collection_remove_confirm,
            name="definition_collection_remove",
        ),
        path(
            "data-feeds/<int:feed_pk>/collections/<int:link_pk>/variables/",
            definition_collection_vars_edit,
            name="definition_collection_vars_edit",
        ),
    ]


# Pull feeds are listed with every other feed on Feeds, in the "Data" menu group registered in
# core/wagtail_hooks.py, not a top-level menu item.


def get_data_feed_viewsets():
    data_feed_model_cls = get_all_child_models(DataFeed)

    data_feed_viewsets = []

    for model_cls in data_feed_model_cls:
        model_name = model_cls._meta.model_name

        attrs = {
            "model": model_cls,
            "type": model_name,
            "add_view_class": DataFeedCreateView,
            "edit_view_class": DataFeedEditView,
            "delete_view_class": DataFeedDeleteView,
        }

        # Row scoping is injected here rather than left to each plugin: these
        # viewsets are generated from whatever DataFeed subclasses are installed,
        # so a plugin can neither opt in nor opt out of it.
        viewset = type(f"{model_cls.__name__}ViewSet", (OrgScopedViewSetMixin, ModelViewSet), attrs)

        viewset_cls = viewset()

        data_feed_viewsets.append(viewset_cls)
        data_feed_viewset_registry.register(viewset_cls)

    return data_feed_viewsets


@hooks.register("register_admin_viewset")
def register_viewset():
    data_feed_viewsets = get_data_feed_viewsets()
    return admin_viewsets + data_feed_viewsets


@hooks.register("register_permissions")
def register_data_feed_permissions():
    """``add`` and ``change`` of every kind of pull feed at once (``core/feed_permissions.py``). Each
    kind's own permissions come with its viewset."""
    from django.contrib.auth.models import Permission

    return Permission.objects.filter(
        content_type__app_label="georivasources", codename__in=["add_datafeed", "change_datafeed"]
    )
