"""
The forms of a Harvest feed's Settings steps (ADR 0061 §2): its Schedule, and what each of
its Variables is read from. The checks a mapping must pass are the admin form's own
(:mod:`georiva.harvest.forms`), so the two cannot disagree.
"""

import json

from django import forms
from django.utils.translation import gettext_lazy as _

from georiva.core.conditional_fields import ConditionalFieldsMixin

from .forms import fixed_field_problem, lost_vector_parts, selection_problem, vector_mapping_problem, windows_in_utc
from .models import HarvestFeed, VariableMapping


class HarvestScheduleForm(forms.ModelForm):
    """A Harvest feed's Schedule step (ADR 0061 §2): its name and cadence, chosen from the
    wizard's own choices, its window and the window it keeps a local copy of. Which window —
    Rolling or fixed — was settled when it was set up (ADR 0042 §14)."""

    class Meta:
        model = HarvestFeed
        fields = [
            "name",
            "is_active",
            "interval_minutes",
            "window_start",
            "window_end",
            "rolling_window_days",
            "materialize_start",
            "materialize_end",
        ]
        labels = {"interval_minutes": _("How often to look for what is new")}

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        windows_in_utc(self)
        from .wizard_views import _cadences

        cadences = list(_cadences(self.instance.is_store))
        current = self.instance.interval_minutes
        if current and current not in {minutes for minutes, _label in cadences}:
            # One set before the choices were: kept as it is until another is chosen.
            from georiva.sources.views import _humanize_minutes

            cadences.append((current, _("Every %s") % _humanize_minutes(current)))
        self.fields["interval_minutes"] = forms.TypedChoiceField(
            choices=cadences,
            coerce=int,
            label=self._meta.labels["interval_minutes"],
            initial=current,
        )
        if self.instance.rolling_window_days:
            for fixed in ("window_start", "window_end"):
                self.fields.pop(fixed)
            # Emptied, the feed would silently fall back to a fixed window that it never had.
            self.fields["rolling_window_days"].required = True
        else:
            self.fields.pop("rolling_window_days")
        if self.instance.is_store:
            # A Store asset is a slice of a store, not a file to copy (ADR 0044).
            for local in ("materialize_start", "materialize_end"):
                self.fields.pop(local)
        else:
            self.fields["is_active"].help_text = _(
                "Untick to pause the feed: it stops looking for what is new, and makes no local copies "
                "until it is active again."
            )

    def clean(self):
        cleaned = super().clean()
        start, end = cleaned.get("window_start"), cleaned.get("window_end")
        if start and end and end < start:
            self.add_error("window_end", _("The window ends before it starts."))
        start, end = cleaned.get("materialize_start"), cleaned.get("materialize_end")
        if start and end and end < start:
            self.add_error("materialize_end", _("The local copy's window ends before it starts."))
        return cleaned


class OptionalJSONField(forms.JSONField):
    """A JSON field that, holding nothing, shows an empty box rather than ``null``."""

    def prepare_value(self, value):
        if value is None or value == {}:
            return ""
        return super().prepare_value(value)


class VariableMappingForm(ConditionalFieldsMixin, forms.Form):
    """What one Variable of a Harvest feed is read from (ADR 0061 §2): an upstream asset key —
    for a store, an array at a Selection — or nothing, when it is not mapped. A Variable has at
    most one row (``unique_variable_per_harvest_feed``); the rows of the others are judged with
    it, as the whole mapping would stand.

    A Selection is asked only of an array with extra axes to choose a value of, and one left from
    another array goes with it. A Fixed field is asked only of a mapped array, and of a Variable
    that may be one."""

    asset_key = forms.CharField(required=False, max_length=255)
    selection = OptionalJSONField(required=False)
    fixed_field = forms.BooleanField(required=False)

    def __init__(self, *args, feed, variable, **kwargs):
        self.feed = feed
        self.variable = variable
        self.row = feed.variable_mappings.filter(variable=variable).first()
        #: What it was read from before this form, or None: see ``VariableMapping.read_from``.
        self.was = self.row.read_from if self.row else None
        initial = {}
        if self.row:
            initial = {
                "asset_key": self.row.asset_key,
                "selection": self.row.selection or None,
                "fixed_field": self.row.fixed_field,
            }
        super().__init__(*args, initial=initial, **kwargs)
        keys = list(feed.surveyed_asset_keys)
        if self.row and self.row.asset_key not in {key for key, _label in keys}:
            keys.append((self.row.asset_key, self.row.asset_key))
        if keys:
            # The keys the survey saw, and the one mapped now if it no longer sees it.
            self.fields["asset_key"].widget = forms.Select(choices=[("", _("— Not mapped —")), *keys])
        if feed.is_store:
            self.fields["asset_key"].label = _("Array in the store")
            self.fields["asset_key"].help_text = _(
                "The array this variable is read from. Not mapped: it is not harvested."
            )
            self.fields["selection"].help_text = VariableMapping._meta.get_field("selection").help_text
            self.fields["fixed_field"].label = VariableMapping._meta.get_field("fixed_field").verbose_name
            self.fields["fixed_field"].help_text = VariableMapping._meta.get_field("fixed_field").help_text
            if fixed_field_problem(variable.time_statistic) and not (self.row and self.row.fixed_field):
                # It would only be refused. One ticked already is shown, so that it can be unticked.
                self.fields.pop("fixed_field")
            if keys:
                # Typed by hand, the array is not known to have axes or not: then both are always asked.
                chosen_from = [key for key, _label in keys if self._has_axes(key)]
                self.conditions = {
                    "selection": {"asset_key": chosen_from},
                    "fixed_field": {"asset_key": [key for key, _label in keys]},
                }
        else:
            self.fields["asset_key"].label = _("Upstream asset key")
            self.fields["asset_key"].help_text = _(
                "The asset of each upstream item this variable is read from. Not mapped: it is not harvested."
            )
            # A run is a store's: an items feed has no first step, nor arrays with extra axes (#782, #830).
            self.fields.pop("selection")
            self.fields.pop("fixed_field")

    def _has_axes(self, key) -> bool:
        """Whether an array is read at a value of an axis: so the survey says, or the mapping it has."""
        mapped = self.row is not None and self.row.asset_key == key and self.row.selection
        return bool(self.feed.surveyed_selectable.get(key) or mapped)

    def clean(self):
        cleaned = super().clean()
        key = (cleaned.get("asset_key") or "").strip()
        selection = (cleaned.get("selection") or {}) if self.applies("selection") else {}
        others = self.feed.variable_mappings.exclude(variable=self.variable)
        kept = [(row.asset_key, row.selection) for row in others]
        if key:
            if problem := vector_mapping_problem(self.variable):
                self.add_error("asset_key", problem)
            if self.feed.is_store:
                offered = {surveyed for surveyed, _label in self.feed.surveyed_asset_keys}
                if offered and key not in offered:
                    self.add_error("asset_key", _("This is not an array the upstream store offers for mapping."))
                elif problem := selection_problem(self.feed, key, selection):
                    self.add_error("selection", problem)
                if cleaned.get("fixed_field") and (problem := fixed_field_problem(self.variable.time_statistic)):
                    self.add_error("fixed_field", problem)
            mapped = json.dumps(selection, sort_keys=True)
            same = (row for row in others if row.asset_key == key)
            if any(json.dumps(row.selection or {}, sort_keys=True) == mapped for row in same):
                self.add_error(
                    "asset_key",
                    _("Another variable is already read from this array at the same values.")
                    if self.feed.is_store
                    else _("Another variable is already read from this asset key."),
                )
            kept.append((key, selection))
        if self.feed.is_store and self.feed.collection is not None:
            # Read from another array, it takes what is computed from it along (``VariableMapping.save``).
            moved = {self.row.field_key} if self.row and key else set()
            for problem in lost_vector_parts(self.feed, kept, moved=moved):
                self.add_error(None, problem)
        cleaned["asset_key"] = key
        cleaned["selection"] = selection
        return cleaned

    def save(self):
        """Write the Variable's row, or remove it when it is no longer mapped."""
        key = self.cleaned_data["asset_key"]
        if not key:
            if self.row is not None:
                self.row.delete()
            return None
        row = self.row or VariableMapping(feed=self.feed, variable=self.variable)
        row.asset_key = key
        row.selection = self.cleaned_data.get("selection") or {}
        row.fixed_field = bool(self.cleaned_data.get("fixed_field"))
        row.save()
        return row
