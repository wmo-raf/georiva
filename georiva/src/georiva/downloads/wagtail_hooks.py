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
        path("data-access/grants/", admin_views.all_grants, name="data_access_grants"),
        path("data-access/grants/grant/", admin_views.grant_access, name="data_access_grant"),
        path("data-access/grants/<int:grant_pk>/revoke/", admin_views.revoke_grant, name="data_access_revoke"),
        path("data-access/people/find/", admin_views.find_user, name="data_access_find_user"),
        path("data-access/users/", admin_views.data_users, name="data_access_users"),
        path("data-access/users/add/", admin_views.data_user_add, name="data_access_user_add"),
        path("data-access/users/<int:user_pk>/", admin_views.data_user, name="data_access_user"),
        path(
            "data-access/users/<int:user_pk>/keys/<int:key_pk>/revoke/",
            admin_views.data_user_key_revoke,
            name="data_access_user_key_revoke",
        ),
        path(
            "data-access/users/<int:user_pk>/password/",
            admin_views.data_user_password,
            name="data_access_user_password",
        ),
        path("data-access/groups/", admin_views.access_groups, name="data_access_groups"),
        path("data-access/groups/add/", admin_views.access_group_add, name="data_access_group_add"),
        path("data-access/groups/<int:access_group_pk>/", admin_views.access_group, name="data_access_group"),
        path(
            "data-access/groups/<int:access_group_pk>/edit/",
            admin_views.access_group_edit,
            name="data_access_group_edit",
        ),
        path(
            "data-access/groups/<int:access_group_pk>/delete/",
            admin_views.access_group_delete,
            name="data_access_group_delete",
        ),
        path(
            "data-access/groups/<int:access_group_pk>/people/add/",
            admin_views.access_group_member_add,
            name="data_access_group_member_add",
        ),
        path(
            "data-access/groups/<int:access_group_pk>/people/<int:user_pk>/remove/",
            admin_views.access_group_member_remove,
            name="data_access_group_member_remove",
        ),
        path("data-access/log/", admin_views.download_log, name="data_access_log"),
    ]


@hooks.register("register_admin_menu_item")
def register_data_access_menu_item():
    """Every member reaches the page; only admins change anything on it (ADR 0057 §9)."""
    return MenuItem(_("Data access"), reverse_lazy("data_access"), icon_name="lock", order=450)
