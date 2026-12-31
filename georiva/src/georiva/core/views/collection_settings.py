"""A Collection's Settings tabs (ADR 0059), reached from the Collection page's "Settings" button.

The fields the pipeline depends on — slug, catalog, CRS, bounds, the forecast
flag — are on no tab: they are shown on the Collection page and cannot be
changed. Nor can a time resolution once it is set; a blank one is set, once, on
the Timeseries tab (#1081).
"""

from django import forms
from django.db import transaction
from django.shortcuts import redirect
from django.urls import reverse
from django.utils import timezone
from django.utils.translation import gettext_lazy as _
from wagtail.admin import messages

from georiva.core import retention
from georiva.core.models import Collection, Variable
from georiva.core.models.collection import ADM_LEVEL_CHOICES
from georiva.organisations.access import get_org_object_or_404

from .settings_tabs import OwnFieldsForm, SettingsArea, SettingsTab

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
            "An inactive collection is served to nobody, whatever its visibility, and its files cannot be downloaded, "
            "not even from a link already given out. "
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
        "retain_latest_run_only": _(
            "Ticked, older runs are deleted once a newer one is complete, whether or not past forecasts are kept. "
            "While a run is still arriving, the one before it stays."
        ),
    }

    #: What is said instead of a collection its harvest carries them out on (ADR 0042 §14).
    harvested_intro = _(
        "How far ahead this forecast reaches, and how much of its history is held. This collection is harvested: "
        "its feed carries these settings out at its next run, and they never keep more than the feed’s own time "
        "window does. Files copied to our storage stay."
    )
    harvested_help_texts = {
        "retain_past_forecasts": _(
            "Ticked, items stay once their valid time has passed, while the feed’s window holds them. Unticked, the "
            "feed removes them at its next run. Ticked again, those still in the window come back at the run after."
        ),
        "retain_latest_run_only": _(
            "Ticked, the feed removes older runs once a newer one is complete, whether or not past forecasts are "
            "kept. While a run is still arriving, the one before it stays. Unticked again, the runs still in the "
            "window come back at the feed’s next run."
        ),
    }

    def __init__(self, area, obj):
        super().__init__(area, obj)
        if retention.is_harvested(obj):
            self.intro = self.harvested_intro
            self.help_texts = {**self.help_texts, **self.harvested_help_texts}

    @classmethod
    def applies_to(cls, collection):
        return collection.is_forecast


class _VariablesField(forms.ModelMultipleChoiceField):
    def label_from_instance(self, variable):
        return variable.name


class _AreaStatisticsForm(OwnFieldsForm):
    """The levels as tick boxes, the model's own form field for an array being a line of comma-separated
    text; and the Collection's Variables, those with an area map ticked."""

    boundary_stats_levels = forms.TypedMultipleChoiceField(
        choices=ADM_LEVEL_CHOICES,
        coerce=int,
        widget=forms.CheckboxSelectMultiple,
        required=False,
        label=_("Boundary levels"),
        help_text=_(
            "Level 1 is the largest division (a region), level 2 the next (a district), level 3 the one below "
            "(a sub-district)."
        ),
    )
    area_map_variables = _VariablesField(
        queryset=Variable.objects.none(),
        widget=forms.CheckboxSelectMultiple,
        required=False,
        label=_("Show an area map"),
        help_text=_(
            "A variable left unticked has no area map and nothing is computed for it; its statistics and colours are "
            "kept for when it is ticked again. Averages of directions, such as wind direction, are misleading: "
            "the average of 350° and 10° comes out as 180°."
        ),
    )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        variables = self.instance.variables.order_by(*Variable.display_order())
        if not variables.exists():
            del self.fields["area_map_variables"]
            return
        self.fields["area_map_variables"].queryset = variables
        self.initial["area_map_variables"] = list(variables.filter(has_area_map=True).values_list("pk", flat=True))

    def clean(self):
        cleaned = super().clean()
        timing = cleaned.get("boundary_stats_timing")
        ticked = cleaned.get("area_map_variables")
        # None where it was refused already, or there is no Variable to tick.
        if timing and timing != Collection.BoundaryStatsTiming.OFF and ticked is not None and not ticked:
            self.add_error("area_map_variables", _("Tick at least one variable, or choose Off."))
        return cleaned


class AreaStatisticsTab(SettingsTab):
    slug = "area-statistics"
    label = _("Area statistics")
    fields = ("boundary_stats_timing", "boundary_stats_levels")
    intro = _(
        "This collection's values summarised over every area of an administrative boundary level, "
        "for the area map on its public item pages."
    )
    template_name = "core/settings/collection_area_statistics.html"
    form_class = _AreaStatisticsForm
    widgets = {"boundary_stats_timing": forms.RadioSelect}
    labels = {"boundary_stats_timing": _("When area statistics are computed")}
    # Each choice is explained beside the field, in the tab's template.
    help_texts = {"boundary_stats_timing": ""}
    # Off, no area map is offered. The levels and ticks are kept: clearing them would lose the choice, and
    # ticking a Variable again would owe its older data nothing (``area_map_since``).
    _not_off = [value for value in Collection.BoundaryStatsTiming.values if value != Collection.BoundaryStatsTiming.OFF]
    conditions = {
        "boundary_stats_levels": {"boundary_stats_timing": _not_off},
        "area_map_variables": {"boundary_stats_timing": _not_off},
    }

    def get_context(self, request, form):
        from georiva.analysis.zonal_stats.service import small_areas

        return {"small_areas": small_areas(self.object)}

    def save(self, request, form):
        now = timezone.now()
        with transaction.atomic():
            collection = super().save(request, form)
            # From now on, for the Collection and for a Variable alike: what is here already is owed
            # nothing (ADR 0065 §4).
            if "boundary_stats_timing" in form.changed_data and collection.computes_area_statistics_on_arrival:
                Collection.objects.filter(pk=collection.pk).update(boundary_stats_on_arrival_since=now)
            if "area_map_variables" in form.changed_data and "area_map_variables" in form.cleaned_data:
                ticked = [variable.pk for variable in form.cleaned_data["area_map_variables"]]
                variables = Variable.objects.filter(collection=collection)
                # Unticked is only said of what the page listed: one added since it was opened stays on.
                listed = [int(pk) for pk in request.POST.getlist("listed_variables") if pk.isdecimal()]
                unticked = variables.filter(has_area_map=True).exclude(pk__in=ticked)
                if listed:
                    unticked = unticked.filter(pk__in=listed)
                unticked.update(has_area_map=False, modified=now)
                variables.filter(has_area_map=False, pk__in=ticked).update(
                    has_area_map=True, area_map_since=now, modified=now
                )
        return collection


class TimeseriesTab(SettingsTab):
    """How the Collection's timeseries are answered (ADR 0058), and the chunk of the store it may keep."""

    slug = "timeseries"
    label = _("Timeseries")
    fields = ("timeseries_route", *CHUNK_OVERRIDE_FIELDS)
    intro = _("How a timeseries of this collection is read when someone asks for one.")
    template_name = "core/settings/collection_timeseries.html"
    widgets = {"timeseries_route": forms.RadioSelect}
    # A Collection read directly keeps no store to chunk (``timeseries_store.signals.on_override_saved``).
    conditions = {name: {"timeseries_route": [Collection.TimeseriesRoute.FULL_ZARR]} for name in CHUNK_OVERRIDE_FIELDS}
    labels = {
        "time_resolution": _("Time resolution"),
        "timeseries_route": _("Timeseries route"),
        "timeseries_tile_height": _("Tile height"),
        "timeseries_tile_width": _("Tile width"),
        "timeseries_chunk_period": _("Period"),
    }
    help_texts = {
        "time_resolution": _(
            "How far apart this collection's data is in time. A timeseries store of a collection without forecast "
            "runs needs it. It cannot be changed once it is set."
        ),
        # Each route is explained beside the field, in the tab's template.
        "timeseries_route": "",
        "timeseries_tile_height": _(
            "The rows of the grid one chunk of the timeseries store spans. Leave blank, with the width, "
            "to let GeoRiva choose a tile that keeps each chunk about 4–8 MB. Changing it rewrites the store."
        ),
        "timeseries_tile_width": _("The columns of the grid one chunk of the timeseries store spans."),
        "timeseries_chunk_period": _(
            "The calendar period one chunk of the timeseries store spans. Leave blank to let GeoRiva choose "
            "from the collection's cadence."
        ),
    }

    def __init__(self, area, obj):
        super().__init__(area, obj)
        if not obj.time_resolution:
            # Asked for only while there is none: what is stored already follows the one set (ADR 0059 §4).
            self.fields = ("time_resolution", *self.fields)
        if obj.is_forecast:
            # Its chunk spans one run: a period would only be refused (``check_override``).
            self.fields = tuple(name for name in self.fields if name != "timeseries_chunk_period")

    def save(self, request, form):
        with transaction.atomic():
            if "time_resolution" in self.fields:
                locked = Collection.objects.select_for_update().filter(pk=self.object.pk)
                set_meanwhile = locked.values_list("time_resolution", flat=True).first()
                if set_meanwhile:
                    form.instance.time_resolution = set_meanwhile
            return super().save(request, form)

    def get_context(self, request, form):
        # The chunk overrides are shown without being asked for when one is in force, was just
        # posted, or was refused: each of which the manager must see.
        from georiva.timeseries_store.writer import blocked_reason

        return {
            "advanced_open": any(
                form[name].value() not in (None, "") or form[name].errors
                for name in CHUNK_OVERRIDE_FIELDS
                if name in form.fields
            ),
            # Said before Full Zarr is chosen, not only once its store is blocked (ADR 0058).
            "store_blocked_because": blocked_reason(form.instance),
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
    tabs = (DescribeTab, PublishingTab, ForecastRetentionTab, AreaStatisticsTab, TimeseriesTab)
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
