"""A Collection's Settings tabs (ADR 0059), reached from the Collection page's "Settings" button.

The fields the pipeline depends on — slug, catalog, CRS, bounds, time
resolution, the forecast flag — are on no tab: they are shown on the Collection
page and cannot be changed.
"""

from django import forms
from django.urls import reverse
from django.utils.translation import gettext_lazy as _
from wagtail.admin.forms import WagtailAdminModelForm

from georiva.core.models import Collection
from georiva.core.models.collection import ADM_LEVEL_CHOICES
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


class ForecastRetentionTab(SettingsTab):
    slug = "forecast-retention"
    label = _("Forecast retention")
    fields = ("forecast_horizon_hours", "retain_past_forecasts", "retain_latest_run_only")
    intro = _("How far ahead this forecast reaches, and how much of its history is held.")
    labels = {
        "forecast_horizon_hours": _("Forecast horizon (hours)"),
        "retain_past_forecasts": _("Keep past forecasts"),
        "retain_latest_run_only": _("Keep the latest run only"),
    }
    help_texts = {
        "forecast_horizon_hours": _(
            "The longest lead time a run reaches, in hours: 240 for a ten-day forecast. "
            "It is published with the collection's description."
        ),
        "retain_past_forecasts": _(
            "Ticked, items stay once their valid time has passed. Unticked, a cleanup removes them."
        ),
        "retain_latest_run_only": _("Ticked, only the items of the most recent run are meant to be held."),
    }

    @classmethod
    def applies_to(cls, collection):
        return collection.is_forecast


class _BoundaryLevelsForm(WagtailAdminModelForm):
    """The levels as tick boxes; the model's own form field for an array is a line of comma-separated text."""

    boundary_stats_levels = forms.TypedMultipleChoiceField(
        choices=ADM_LEVEL_CHOICES,
        coerce=int,
        widget=forms.CheckboxSelectMultiple,
        required=False,
        label=_("Boundary levels"),
        help_text=_(
            "Level 1 is the largest division (a region), level 2 the next (a district), level 3 the one below "
            "(a sub-district). Tick none to compute no area statistics for this collection."
        ),
    )


class AreaStatisticsTab(SettingsTab):
    slug = "area-statistics"
    label = _("Area statistics")
    fields = ("boundary_stats_levels",)
    intro = _(
        "As data arrives, its values are summarised over every area of the administrative boundary levels ticked here."
    )
    form_class = _BoundaryLevelsForm


class CollectionSettings(SettingsArea):
    model = Collection
    tabs = (DescribeTab, PublishingTab, ForecastRetentionTab, AreaStatisticsTab)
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
