from django.urls import path

from . import (
    converters,  # noqa: F401  registers <stacitem:…>
    views,
)

app_name = "downloads"

urlpatterns = [
    path(
        "<slug:catalog_slug>/<slug:collection_slug>/<stacitem:item_id>/<slug:asset_key>/",
        views.DownloadGateView.as_view(),
        name="gate",
    ),
]
