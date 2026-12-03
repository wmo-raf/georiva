from django.urls import path, register_converter

from georiva.stac.ids import StacItemIdConverter

from . import views

app_name = "downloads"

register_converter(StacItemIdConverter, "stacitem")

urlpatterns = [
    path(
        "<slug:catalog_slug>/<slug:collection_slug>/<stacitem:item_id>/<slug:asset_key>/",
        views.DownloadGateView.as_view(),
        name="gate",
    ),
]
