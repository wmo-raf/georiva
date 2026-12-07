"""A Collection's Settings tabs (ADR 0059), reached from the Collection page's "Settings" button.

The fields the pipeline depends on — slug, catalog, CRS, bounds, time
resolution, the forecast flag — are on no tab: they are shown on the Collection
page and cannot be changed.
"""

from django import forms
from django.urls import reverse
from django.utils.translation import gettext_lazy as _

from georiva.core.models import Collection
from georiva.organisations.access import get_org_object_or_404

from .settings_tabs import SettingsArea, SettingsTab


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


class CollectionSettings(SettingsArea):
    model = Collection
    tabs = (DescribeTab, PublishingTab)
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
