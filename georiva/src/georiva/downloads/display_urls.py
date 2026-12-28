from django.urls import path

from . import (
    converters,  # noqa: F401  registers <stacitem:…>
    display,
)

app_name = "display"

urlpatterns = [
    path("<slug:catalog_slug>/<slug:collection_slug>/", display.RunShapesView.as_view(), name="run-shapes"),
    path(
        "<slug:catalog_slug>/<slug:collection_slug>/<stacitem:item_id>/<slug:asset_key>/",
        display.shapes,
        name="shapes",
    ),
]
