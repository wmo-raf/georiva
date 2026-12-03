from django.urls import path, reverse_lazy
from django.utils.translation import gettext_lazy as _
from wagtail import hooks
from wagtail.admin.menu import MenuItem

from . import admin_views


@hooks.register("register_admin_urls")
def register_data_access_urls():
    return [
        path("data-access/", admin_views.datasets, name="data_access"),
        path("data-access/datasets/nodes/", admin_views.dataset_nodes, name="data_access_nodes"),
        path(
            "data-access/datasets/catalog/<int:catalog_pk>/children/",
            admin_views.catalog_children,
            name="data_access_catalog_children",
        ),
        path(
            "data-access/datasets/collection/<int:collection_pk>/children/",
            admin_views.collection_children,
            name="data_access_collection_children",
        ),
        path(
            "data-access/datasets/catalog/<int:catalog_pk>/",
            admin_views.catalog_detail,
            name="data_access_catalog",
        ),
        path(
            "data-access/datasets/collection/<int:collection_pk>/",
            admin_views.collection_detail,
            name="data_access_collection",
        ),
        path(
            "data-access/datasets/variable/<int:variable_pk>/",
            admin_views.variable_detail,
            name="data_access_variable",
        ),
        path("data-access/datasets/set/", admin_views.set_access, name="data_access_set"),
        path("data-access/log/", admin_views.download_log, name="data_access_log"),
    ]


@hooks.register("register_admin_menu_item")
def register_data_access_menu_item():
    """Every member reaches the page; only admins change anything on it (ADR 0057 §9)."""
    return MenuItem(_("Data access"), reverse_lazy("data_access"), icon_name="lock", order=450)
