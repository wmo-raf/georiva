"""
The Harvest feed's admin form: what an operator may change once a feed exists (ADR 0042 §2–3).

A harvest feed is created by the Harvest Feed Wizard and nowhere else, so this
form only edits: the feed's name, cadence and window, the window it keeps a
local copy of, and its Variable mapping.
Its Upstream, upstream collection and the shape it was set up for are fixed —
another one is another feed — and where its files are read from is confirmed
on the feed's page, from what a re-check of the Upstream proposes, never typed
here.

A feed over a forecast store has a Rolling window in place of the fixed one
(ADR 0044 §7), and its mapping's rows name arrays of the store by their path.
"""

import json
from copy import deepcopy
from datetime import UTC

from django import forms
from django.utils import timezone
from django.utils.text import format_lazy
from django.utils.translation import gettext_lazy as _

from georiva.sources.models import DataFeed, DataFeedForm

#: The inline panel's relation: the rows of the Variable mapping.
MAPPINGS = "variable_mappings"


class UtcDateTimeField(forms.DateTimeField):
    """Shows and reads UTC, whatever time zone the admin is in."""

    def prepare_value(self, value):
        with timezone.override(UTC):
            return super().prepare_value(value)

    def to_python(self, value):
        with timezone.override(UTC):
            return super().to_python(value)


class UtcEndField(UtcDateTimeField):
    """Where a window ends: a day with no time is the whole of that day, as the wizard saves it (#1077)."""

    def to_python(self, value):
        read = super().to_python(value)
        if read is not None and isinstance(value, str) and not {":", "T"} & set(value.upper()):
            read = read.replace(hour=23, minute=59, second=59)
        return read


def windows_in_utc(form):
    """The windows say which items a feed takes, and an item's time is UTC."""
    for name in ("window_start", "window_end", "materialize_start", "materialize_end"):
        if field := form.fields.get(name):
            ends = name.endswith("_end")
            said = _("In UTC. A day with no time is the whole of that day.") if ends else _("In UTC.")
            form.fields[name] = (UtcEndField if ends else UtcDateTimeField)(
                label=field.label,
                help_text=format_lazy("{} {}", field.help_text, said),
                required=field.required,
                widget=field.widget,
            )


class HarvestFeedForm(DataFeedForm):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        windows_in_utc(self)
        self._keep_one_window()
        if self.instance.is_store:
            # A Store asset is a slice of a store, not a file to copy (ADR 0044).
            for local in ("materialize_start", "materialize_end"):
                self.fields.pop(local, None)
        if self.instance.pk:
            # Its collection, and every row harvested so far, is in this catalog.
            self.fields["catalog"].disabled = True
            self._narrow_mapping_rows(self.instance.collection)

    def _keep_one_window(self):
        """A feed has the Rolling window or the fixed one, never both: which,
        was settled when it was set up. The other's fields leave the form, and
        their panels with them."""
        if self.instance.rolling_window_days:
            for fixed in ("window_start", "window_end"):
                self.fields.pop(fixed, None)
            if "rolling_window_days" in self.fields:
                # Emptied, the feed would silently fall back to a fixed window that it never had.
                self.fields["rolling_window_days"].required = True
        else:
            self.fields.pop("rolling_window_days", None)

    def _narrow_mapping_rows(self, collection):
        """Offer, in the mapping's rows — the ones there and the one "add
        another" clones — only this collection's Variables, and only the asset
        keys the Upstream survey saw."""
        formset = self.formsets.get(MAPPINGS)
        if formset is None:
            return
        keys = self._asset_key_choices(formset)

        def narrow(fields):
            if collection is not None:
                fields["variable"].queryset = fields["variable"].queryset.filter(collection=collection)
            if keys:
                # Still a text field underneath: the choice is a help, and the rows' own checks are the rule.
                fields["asset_key"].widget = forms.Select(choices=[("", "—"), *keys])
            if self.instance.is_store:
                fields["asset_key"].label = _("Array in the store")
                fields["asset_key"].help_text = _("The array's full path in the upstream store.")
                if "selection" in fields:
                    # Empty for an array with no extra axis: nothing to choose (#830).
                    fields["selection"].required = False
            else:
                # A run is a store's: a feed of items has no first step to hold an array at (#782),
                # and no array with extra axes to read at one value of each (#830).
                fields.pop("fixed_field", None)
                fields.pop("selection", None)

        for row in formset.forms:
            narrow(row.fields)
        # The clone is built from the class, which every request shares: narrow a copy.
        row_class = formset.form
        narrowed = type(row_class)(row_class.__name__, (row_class,), {})
        fields = {name: deepcopy(field) for name, field in row_class.base_fields.items()}
        narrow(fields)
        narrowed.base_fields = fields
        formset.form = narrowed

    def _asset_key_choices(self, formset):
        """The surveyed asset keys, and any key already mapped that the survey
        no longer sees. Empty for a feed nothing was surveyed for: its keys are typed."""
        keys = list(self.instance.surveyed_asset_keys)
        if not keys:
            return []
        seen = {key for key, _label in keys}
        for row in formset.forms:
            mapped = row.initial.get("asset_key")
            if mapped and mapped not in seen:
                seen.add(mapped)
                keys.append((mapped, mapped))
        return keys

    # ── Fields ──────────────────────────────────────────────────────────────

    def clean_catalog(self):
        """A catalog has one feed (ADR 0034). Its push feed is refused by the model."""
        catalog = self.cleaned_data.get("catalog")
        if catalog is None:
            return catalog
        other = DataFeed.objects.non_polymorphic().filter(catalog=catalog).exclude(pk=self.instance.pk).first()
        if other:
            self.add_error(
                "catalog",
                _("This catalog already has a pull feed, “%(name)s”. A catalog has at most one feed.")
                % {"name": other.name},
            )
        return catalog

    # ── The feed as a whole ─────────────────────────────────────────────────

    def clean(self):
        cleaned = super().clean()
        start, end = cleaned.get("window_start"), cleaned.get("window_end")
        if start and end and end < start:
            self.add_error("window_end", _("The window ends before it starts."))
        start, end = cleaned.get("materialize_start"), cleaned.get("materialize_end")
        if start and end and end < start:
            self.add_error("materialize_end", _("The local copy's window ends before it starts."))
        self._check_mapping()
        return cleaned

    def _check_mapping(self):
        """Every row maps to a Variable of the collection this feed harvests into
        (ADR 0042 §3). That no key or Variable is mapped twice is the rows' own check."""
        formset = self.formsets.get(MAPPINGS)
        if formset is None:
            return
        formset.is_valid()
        collection = self.instance.collection if self.instance.pk else None
        # For a store, the survey decided which arrays can be mapped at all (ADR 0044 §8):
        # one it listed as not yet supported is not mapped by typing its path.
        offered = {key for key, _label in self._asset_key_choices(formset)} if self.instance.is_store else None
        seen = set()
        for row in formset.forms:
            row_cleaned = getattr(row, "cleaned_data", None) or {}
            variable = row_cleaned.get("variable")
            if variable is None or row_cleaned.get("DELETE"):
                continue
            mapped = (row_cleaned.get("asset_key"), json.dumps(row_cleaned.get("selection") or {}, sort_keys=True))
            if mapped in seen:
                row.add_error(
                    "asset_key",
                    _("This array is a duplicate of another row's, at the same values.")
                    if self.instance.is_store
                    else _("This asset key is a duplicate of another row's."),
                )
            seen.add(mapped)
            if collection is None or variable.collection_id != collection.pk:
                row.add_error("variable", _("This Variable does not belong to the feed's collection."))
            if offered is not None and row_cleaned.get("asset_key") not in offered:
                row.add_error("asset_key", _("This is not an array the upstream store offers for mapping."))
            elif offered is not None:
                self._check_selection(row, row_cleaned)
            if problem := vector_mapping_problem(variable):
                row.add_error("variable", problem)
            if row_cleaned.get("fixed_field") and (problem := fixed_field_problem(variable.time_statistic)):
                row.add_error("fixed_field", problem)
        if self.instance.is_store and collection is not None:
            self._check_vector_parts(formset)

    def _check_selection(self, row, row_cleaned):
        """A row of an array with extra axes names one value the survey saw of
        each, and a row of one with none names nothing (#830)."""
        problem = selection_problem(self.instance, row_cleaned["asset_key"], row_cleaned.get("selection"))
        if problem:
            row.add_error("selection", problem)

    def _check_vector_parts(self, formset):
        """An array a vector Variable is computed from stays mapped while the
        vector names it (ADR 0048): unmapped, the vector would quietly go blank.
        A row read from another array takes the vector along (``VariableMapping.save``)."""
        saved = {row.pk: row.field_key for row in self._saved_rows()}
        kept, moved = [], set()
        for row in formset.forms:
            row_cleaned = getattr(row, "cleaned_data", None) or {}
            if not row_cleaned.get("asset_key") or row_cleaned.get("DELETE"):
                continue
            kept.append((row_cleaned["asset_key"], row_cleaned.get("selection")))
            if row.instance.pk in saved:
                moved.add(saved[row.instance.pk])
        for problem in lost_vector_parts(self.instance, kept, moved=moved):
            self.add_error(None, problem)

    def _saved_rows(self):
        """The mapping as it is saved, whatever the form's own rows say."""
        from .models import VariableMapping

        return VariableMapping.objects.filter(feed=self.instance) if self.instance.pk else []

    def save(self, commit=True):
        """What was harvested before follows a changed mapping (``HarvestFeed.harvest_if_remapped``)."""
        before = self.instance.read_from() if self.instance.pk else {}
        feed = super().save(commit=commit)
        if commit:
            feed.harvest_if_remapped(before)
        return feed


def selection_problem(feed, asset_key, selection) -> str | None:
    """Why a mapping of ``asset_key`` at ``selection`` names no field of the store, or None:
    an array with extra axes is read at one value the survey saw of each, and one with none
    at nothing (#830)."""
    from georiva.core.selection import SelectionInvalid, chooses, described, selection_of

    surveyed = feed.surveyed_selectable.get(asset_key, [])
    axes = {axis["name"]: axis["values"] for axis in surveyed}
    try:
        chosen = dict(selection_of(selection or {}))
    except SelectionInvalid as invalid:
        return str(invalid)
    if chooses(chosen, axes):
        return None
    if not axes:
        return str(_("This array has no extra axis to choose a value of. Leave it empty."))
    choices = "; ".join(
        f"{name.replace('_', ' ')}: {', '.join(str(value) for value in values)}" for name, values in axes.items()
    )
    said = described(selection_of(chosen)) or _("nothing")
    return str(
        _("Choose one value of each of this array's axes (%(choices)s). It names %(said)s.")
        % {"choices": choices, "said": said}
    )


def fixed_field_problem(time_statistic) -> str | None:
    """Why an array of `time_statistic` may not be a Fixed field, or None. A Fixed
    field is expected at its run's first step only (#782), and a statistic has no
    value there (ADR 0051): its runs would be expected at no step, and never close."""
    from georiva.core.time_statistic import Declared
    from georiva.ingestion.run_shortfall import declared_label

    if not time_statistic or Declared(time_statistic).is_instant:
        return None
    statistic = declared_label(Declared(time_statistic))
    return str(
        _(
            "Only an instantaneous field can be fixed. A fixed field is held at each run's first step only, "
            "and a %(statistic)s has no value there, so no run of it would ever be complete."
        )
        % {"statistic": statistic}
    )


def vector_mapping_problem(variable) -> str | None:
    """Why ``variable`` may not be read from an upstream asset or array, or None: a vector
    Variable is computed from two others' (ADR 0048), and mapped it would show the one."""
    if not variable.is_vector:
        return None
    return str(
        _("“%(name)s” is computed from its two parts, so it is not read from upstream itself. Leave it unmapped.")
        % {"name": variable.name}
    )


def lost_vector_parts(feed, kept, *, moved=frozenset()) -> list[str]:
    """For each vector Variable of ``feed``'s collection computed from an array this change
    unmaps — one mapped now, not among ``kept``, (asset key, selection) pairs, the mapping as
    it would be — why it may not be unmapped (ADR 0048). Not for one in ``moved``: its row is
    read from another array, and the vector goes along. Nor for a vector that is switched
    off, or cannot be computed in any case, the store no longer offering one of its arrays."""
    from georiva.core.models import Variable
    from georiva.core.models.variable import VECTOR_TRANSFORMS
    from georiva.core.selection import SelectionInvalid, field_key, selection_of

    from .models import VariableMapping

    # By field key, as a vector names its parts: an array at a Selection (#830).
    keys = set()
    for asset_key, selection in kept:
        try:
            keys.add(field_key(asset_key, selection_of(selection or {})))
        except SelectionInvalid:
            continue
    mapped = {row.field_key for row in VariableMapping.objects.filter(feed=feed)}
    unmapped = mapped - keys - set(moved)
    problems = []
    for variable in Variable.objects.filter(
        collection=feed.collection, transform_type__in=VECTOR_TRANSFORMS, is_active=True
    ):
        components = variable.vector_components
        if components is None:
            continue
        lost = [array for array in components.arrays if array in unmapped]
        if lost and all(_still_offered(feed, array) for array in components.arrays):
            problems.append(
                str(
                    _("“%(name)s” is computed from %(arrays)s. Keep it mapped, or change “%(name)s” first.")
                    % {"name": variable.name, "arrays": ", ".join(lost)}
                )
            )
    return problems


def _still_offered(feed, field: str) -> bool:
    """Whether the survey last saw ``field``, an array at its Selection. Taken to be so while nothing was surveyed."""
    from georiva.core.selection import as_dict, split_field_key

    offered = {key for key, _label in feed.surveyed_asset_keys}
    path, selection = split_field_key(field)
    return not offered or (path in offered and selection_problem(feed, path, as_dict(selection)) is None)
