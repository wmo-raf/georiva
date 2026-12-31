"""A Variable's Settings tabs (ADR 0059), reached from its row on the Collection page.

A Variable is switched off on its Describe tab, never deleted: its assets and
styling survive while its feed keeps delivering it. Its slug, transform type
and sources are on no tab, and its source unit is changed only by
correct-source-unit (ADR 0046 §8), which the Units tab links to.
"""

from urllib.parse import urlencode

from django.urls import reverse
from django.utils.translation import gettext_lazy as _

from georiva.core.models import Collection, Variable
from georiva.organisations.access import get_org_object_or_404

from .settings_tabs import SETTINGS_OF_LOG_KEY, OwnFieldsForm, SettingsArea, SettingsTab


class VariableTab(SettingsTab):
    def log_data(self, variable):
        # Its saves are read in its Collection's History, among the other Variables'.
        return {SETTINGS_OF_LOG_KEY: variable.name}


class DescribeTab(VariableTab):
    slug = "describe"
    label = _("Describe")
    fields = ("name", "description", "standard_name", "is_active", "in_timeseries_store")
    intro = _("How this variable is named and described, what it measures, and whether it is in use.")
    labels = {
        "standard_name": _("What it measures"),
        "is_active": _("Active"),
        "in_timeseries_store": _("Keep in timeseries store"),
    }
    help_texts = {
        "description": _("Shown in the data catalog and the data services: the quantity, its level, how it is made."),
        "standard_name": _(
            "Its CF standard name, such as air_temperature or precipitation_amount. Derived products "
            "that fit it are suggested for it; leave it empty if none applies."
        ),
        "is_active": _(
            "Switch a variable off instead of deleting it. It is then skipped as new data arrives and "
            "offered nowhere; the data it already has, and its styling, are kept."
        ),
    }


class UnitsTab(VariableTab):
    slug = "units"
    label = _("Units")
    fields = ("unit", "water")
    intro = _("The unit this variable is served in. Changing it converts what is shown; it rewrites no data.")
    template_name = "core/settings/variable_units.html"
    labels = {"unit": _("Served unit"), "water": _("Its values are water")}
    help_texts = {
        "unit": _("Must be a unit the source unit can be converted to."),
        "water": _(
            "Tick it when this variable's kg m-2 is water: rain, snow water, runoff. Then kg m-2 and mm "
            "(and their rates) are the same quantity and one can be served as the other. Leave it "
            "unticked for a column load of anything else, such as dust or ozone."
        ),
    }

    def get_context(self, request, form):
        variable = self.object
        return {
            "source_unit": variable.source_unit,
            # It comes back to this tab, wherever the tab was drawn: under a feed, or on its own page.
            "correct_source_unit_url": reverse(
                "variable_correct_source_unit", args=[variable.collection_id, variable.pk]
            )
            + "?"
            + urlencode({"next": request.path}, safe="/"),
        }


class _TimeStatisticForm(OwnFieldsForm):
    def clean(self):
        """A Variable its harvest feed maps as a Fixed field stays instantaneous (#969)."""
        from georiva.harvest.forms import fixed_field_problem
        from georiva.harvest.models import VariableMapping

        cleaned = super().clean()
        problem = fixed_field_problem(cleaned.get("time_statistic"))
        if problem and VariableMapping.objects.filter(variable=self.instance, fixed_field=True).exists():
            self.add_error(
                "time_statistic",
                _("Its harvest feed has it mapped as a fixed field. %(problem)s Untick Fixed field there first.")
                % {"problem": problem},
            )
        return cleaned


class TimeStatisticTab(VariableTab):
    slug = "time-statistic"
    label = _("Time statistic")
    fields = ("time_statistic", "statistic_window", "statistic_reset_hours")
    intro = _(
        "What one value of this variable is over time: the field at its time, or a statistic over a window "
        "(a rainfall total, a daily maximum)."
    )
    labels = {
        "time_statistic": _("Statistic"),
        "statistic_window": _("Window"),
        "statistic_reset_hours": _("Hours between resets"),
    }
    # ``Variable.save`` empties each of the two where it does not apply.
    _over_a_window = [value for value in Variable.TimeStatistic.values if value != Variable.TimeStatistic.INSTANT]
    conditions = {
        "statistic_window": {"time_statistic": _over_a_window},
        "statistic_reset_hours": {
            "time_statistic": _over_a_window,
            "statistic_window": [Variable.StatisticWindow.SINCE_RESET],
        },
    }
    template_name = "core/settings/variable_time_statistic.html"
    form_class = _TimeStatisticForm

    def get_context(self, request, form):
        """What the store harvesting it last declared of its array, where that differs (ADR 0062)."""
        from georiva.harvest.models import VariableMapping
        from georiva.ingestion.run_shortfall import declared_label

        variable = self.object
        mapping = VariableMapping.objects.filter(variable=variable).first()
        if mapping is None:
            return {}
        mapping.variable = variable
        if not mapping.store_disagrees:
            return {}
        return {"store_declares": declared_label(mapping.declared_by_store)}


class StylingTab(SettingsTab):
    """The Styling surface (ADR 0022), unchanged and at its own address: its range, styles and saves are its own."""

    slug = "styling"
    label = _("Styling")

    @classmethod
    def surface_url(cls, variable):
        return reverse("variable_styling", args=[variable.collection_id, variable.pk])


class VariableSettings(SettingsArea):
    model = Variable
    # A Variable is part of its Collection: whoever may change one may change the other.
    permission_model = Collection
    tabs = (DescribeTab, UnitsTab, TimeStatisticTab, StylingTab)
    url_prefix = "collection/<int:collection_pk>/variables/<int:variable_pk>/settings/"
    url_name = "variable_settings"
    icon = "folder-open-inverse"

    def get_object(self, request, *, collection_pk, variable_pk):
        return get_org_object_or_404(
            request,
            Variable.objects.select_related("collection__catalog", "unit", "source_unit"),
            pk=variable_pk,
            collection_id=collection_pk,
        )

    def url_kwargs(self, variable):
        return {"collection_pk": variable.collection_id, "variable_pk": variable.pk}

    def home_url(self, variable):
        return reverse("collection_items_list", args=[variable.collection_id])

    def breadcrumbs(self, variable):
        return [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("catalog:index"), "label": _("Catalogs")},
            {"url": self.home_url(variable), "label": variable.collection.name},
            # A Variable has no page of its own: its name leads back to the Collection page it is listed on.
            {"url": self.home_url(variable), "label": variable.name},
        ]

    def title(self, variable):
        return variable.name


variable_settings = VariableSettings()
