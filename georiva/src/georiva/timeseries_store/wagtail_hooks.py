from django.urls import path
from wagtail import hooks

from . import views


@hooks.register("register_admin_urls")
def register_timeseries_store_urls():
    return [
        path(
            "collection/<int:collection_pk>/timeseries-store/delete/",
            views.discard_store,
            name="timeseries_store_discard",
        ),
    ]
