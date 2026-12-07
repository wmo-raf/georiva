"""A Collection's Settings tabs (ADR 0059), reached from the Collection page's "Settings" button.

The fields the pipeline depends on — slug, catalog, CRS, bounds, time
resolution, the forecast flag — are on no tab: they are shown on the Collection
page and cannot be changed.
"""

from django import forms
from django.shortcuts import redirect
from django.urls import reverse
from django.utils.translation import gettext_lazy as _
from wagtail.admin import messages

from georiva.core.models import Collection
from georiva.organisations.access import get_org_object_or_404

from .settings_tabs import SettingsArea, SettingsTab

#: The advanced fields of the Timeseries tab: an override of the store's chunk (#915).
CHUNK_OVERRIDE_FIELDS = ("timeseries_tile_height", "timeseries_tile_width", "timeseries_chunk_period")


class DescribeTab(SettingsTab):
    slug = "describe"
    label = _("Describe")
    fields = ("name", "description", "sort_order")
    intro = _("How this collection is named and described wherever it is listed.")
    help_texts = {
        "sort_order": _("Where it comes among its catalog's collections: lower numbers first, then by name."),
    }


class PublishingTab(SettingsTab):
    slug = "publishing"
    label = _("Publishing")
    fields = ("is_active", "visibility")
    intro = _("Who is served this collection.")
    template_name = "core/settings/collection_publishing.html"
    widgets = {"visibility": forms.RadioSelect}
    labels = {"is_active": _("Active"), "visibility": _("Visibility")}
    help_texts = {
        "is_active": _(
            "An inactive collection is served to nobody, whatever its visibility. "
            "Its data is kept and its feed keeps filling it."
        ),
        # Each choice is explained beside the field, in the tab's template.
        "visibility": "",
    }


class TimeseriesTab(SettingsTab):
    """How the Collection's timeseries are answered (ADR 0058), and the chunk of the store it may keep."""

    slug = "timeseries"
    label = _("Timeseries")
    fields = ("timeseries_route", *CHUNK_OVERRIDE_FIELDS)
    intro = _("How a timeseries of this collection is read when someone asks for one.")
    template_name = "core/settings/collection_timeseries.html"
    widgets = {"timeseries_route": forms.RadioSelect}
    labels = {
        "timeseries_route": _("Timeseries route"),
        "timeseries_tile_height": _("Tile height"),
        "timeseries_tile_width": _("Tile width"),
        "timeseries_chunk_period": _("Period"),
    }
    help_texts = {
        # Each route is explained beside the field, in the tab's template.
        "timeseries_route": "",
        "timeseries_tile_height": _(
            "The rows of the grid one chunk of the timeseries store spans. Leave blank, with the width, "
            "to let GeoRiva choose a tile that keeps each chunk about 4–8 MB. Changing it rewrites the store."
        ),
        "timeseries_tile_width": _("The columns of the grid one chunk of the timeseries store spans."),
        "timeseries_chunk_period": _(
            "For a collection without forecast runs: the calendar period one chunk of the timeseries "
            "store spans. Leave blank to let GeoRiva choose from the collection's cadence."
        ),
    }

    def after_save(self, request, collection, form):
        # A chunk override the model's cleaning found unwise is saved, and the manager told why (#915).
        for warning in getattr(collection, "timeseries_chunk_warnings", ()):
            messages.warning(request, warning)
        if "timeseries_route" in form.changed_data:
            # Switched back to Direct: ask whether to delete the store it kept (ADR 0058).
            from georiva.timeseries_store.views import discard_url

            url = discard_url(collection)
            if url:
                return redirect(url)
        return None


class CollectionSettings(SettingsArea):
    model = Collection
    tabs = (DescribeTab, PublishingTab, TimeseriesTab)
    url_prefix = "collection/<int:collection_pk>/settings/"
    url_name = "collection_settings"
    icon = "folder-open-inverse"

    def get_object(self, request, *, collection_pk):
        return get_org_object_or_404(request, Collection.objects.select_related("catalog"), pk=collection_pk)

    def url_kwargs(self, collection):
        return {"collection_pk": collection.pk}

    def home_url(self, collection):
        return reverse("collection_items_list", args=[collection.pk])

    def breadcrumbs(self, collection):
        return [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("catalog:index"), "label": _("Catalogs")},
            {"url": self.home_url(collection), "label": collection.name},
        ]

    def title(self, collection):
        return collection.name


collection_settings = CollectionSettings()
