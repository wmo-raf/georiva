"""The values a workflow's steps take, asked as forms made from process metadata (ADR 0066 §24).

No form is written for one process. Each parameter a step's process takes is asked
by its kind (``processes.Field``): a dataset picker, years, a season, a calendar slot,
levels, a choice of its enum, a tick, a number or a line of text. The process's
metadata says the kind where its schema does not; its ``labels`` say a parameter's name
in words.

A value lives in one of two places. A step's own argument is written in its node. One
the template made a **parameter** of the product (``{"from_parameter": "season"}``) is
kept in the product's arguments, asked once at the first step reading it, and changes
every step reading it. What a run mode or a variant gives as the product runs — its
range, run, window, period, a calendar slot per Item — is never asked.

:class:`StepsForm` is every step's values in one form, its fields grouped by the step
they belong to (``fields_of(node_id)``) so each step's card shows its own. Posted
without any of them, it answers nothing and changes nothing: the steps were only
looked at, or changed another way.
"""

from __future__ import annotations

import calendar
from dataclasses import dataclass
from datetime import UTC, datetime

from django import forms
from django.forms.utils import ErrorDict
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy

from georiva.geoprocessing import slots
from georiva.geoprocessing.temporal import SEASONS
from georiva.processing.workflows import load, step_list
from georiva.processing.workflows import run as workflow
from georiva.processing.workflows.processes import Field, process_registry

#: Posted with the form, so a form whose every field is an unticked box still says it was answered.
ANSWERED = "steps_form"

_MISSING = object()


def _parameter(value) -> str | None:
    if isinstance(value, dict) and set(value) == {"from_parameter"}:
        return value["from_parameter"]
    return None


def _numbers(text: str) -> list:
    values = []
    for part in str(text or "").replace(";", ",").split(","):
        if not part.strip():
            continue
        number = float(part)
        values.append(int(number) if number.is_integer() else number)
    return values


def _midnight(year: int, month: int = 1) -> str:
    return datetime(year, month, 1, tzinfo=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---- one asker per kind of field ---------------------------------------------------------------


class Asker:
    """Asks one value with one or more fields, keyed under ``key``."""

    def __init__(self, key, label, *, required, schema=None, context=None):
        self.key, self.label, self.required = key, label, required
        self.schema = schema or {}
        self.context = context or {}

    def fields(self, current) -> dict:
        raise NotImplementedError

    def value(self, cleaned: dict, form):
        return cleaned.get(self.key)


class ChoiceAsker(Asker):
    def fields(self, current):
        schemas = self.schema if isinstance(self.schema, list) else [self.schema]
        enum = next((s["enum"] for s in schemas if isinstance(s, dict) and s.get("enum")), [])
        # One of a few values, the first when none is given: never none.
        choices = [(v, v) for v in enum]
        return {self.key: forms.ChoiceField(label=self.label, choices=choices, initial=current)}

    def value(self, cleaned, form):
        return cleaned.get(self.key) or None


class BooleanAsker(Asker):
    def fields(self, current):
        return {self.key: forms.BooleanField(label=self.label, required=False, initial=bool(current))}


class IntegerAsker(Asker):
    def fields(self, current):
        return {self.key: forms.IntegerField(label=self.label, required=self.required, initial=current)}


class NumberAsker(Asker):
    def fields(self, current):
        return {self.key: forms.FloatField(label=self.label, required=self.required, initial=current)}


class TextAsker(Asker):
    def fields(self, current):
        initial = current if isinstance(current, str) else ("" if current is None else str(current))
        return {self.key: forms.CharField(label=self.label, required=self.required, initial=initial)}

    def value(self, cleaned, form):
        return cleaned.get(self.key) or None


class LevelsAsker(Asker):
    def fields(self, current):
        initial = ", ".join(str(v) for v in current) if isinstance(current, list | tuple) else ""
        help_text = gettext_lazy("Numbers, separated by commas: 30, 50, 100.")
        asked = forms.CharField(label=self.label, required=self.required, initial=initial, help_text=help_text)
        return {self.key: asked}

    def value(self, cleaned, form):
        text = cleaned.get(self.key) or ""
        try:
            found = _numbers(text)
        except ValueError:
            form.add_error(self.key, _("Write numbers, separated by commas."))
            return None
        if self.required and not found:
            form.add_error(self.key, _("Write at least one number."))
        return found


MONTHS = "months"


class SeasonAsker(Asker):
    """A season: every month, a meteorological season, or months by number."""

    def fields(self, current):
        choices = [("annual", _("Every month"))]
        for name, months in SEASONS.items():
            words = ", ".join(calendar.month_abbr[m] for m in months)
            choices.append((name, f"{name} ({words})"))
        choices.append((MONTHS, _("These months")))
        chosen, months = "annual", ""
        if isinstance(current, list | tuple):
            chosen, months = MONTHS, ", ".join(str(m) for m in current)
        elif isinstance(current, str) and current:
            chosen = current
        return {
            self.key: forms.ChoiceField(label=self.label, choices=choices, initial=chosen),
            f"{self.key}__months": forms.CharField(
                label=_("Months, by number"),
                required=False,
                initial=months,
                help_text=_("When you choose “These months”: 10, 11, 12 is October to December."),
            ),
        }

    def value(self, cleaned, form):
        chosen = cleaned.get(self.key) or "annual"
        if chosen != MONTHS:
            return chosen
        try:
            months = [int(m) for m in _numbers(cleaned.get(f"{self.key}__months"))]
        except ValueError:
            months = []
        if not months or not all(1 <= m <= 12 for m in months):
            form.add_error(f"{self.key}__months", _("Write months by number, 1 to 12, separated by commas."))
            return None
        return months


class SlotAsker(Asker):
    """One calendar slot: a month, dekad or pentad of the year."""

    def fields(self, current):
        groups = []
        for resolution, heading in (("month", _("Months")), ("dekad", _("Dekads")), ("pentad", _("Pentads"))):
            every = [(f"{s['resolution']}:{s['index']}", slots.label(s)) for s in slots.every(resolution)]
            groups.append((heading, every))
        initial = f"{current['resolution']}:{current['index']}" if slots.is_slot(current) else ""
        choices = [("", "---------"), *groups]
        return {self.key: forms.ChoiceField(label=self.label, choices=choices, required=self.required, initial=initial)}

    def value(self, cleaned, form):
        chosen = cleaned.get(self.key) or ""
        if not chosen:
            return None
        resolution, _sep, index = chosen.partition(":")
        return {"resolution": resolution, "index": int(index)}


GIVEN, YEARS, ALL = "given", "years", "all"


class YearsAsker(Asker):
    """A span of time, asked as years. Where the run mode gives a span (a fixed product's range, a
    per-arrival product's period), it may be that; where nothing needs one, all of it."""

    def fields(self, current):
        given = self.context.get("given")
        choices = []
        if given:
            choices.append((GIVEN, self.context.get("given_label") or given))
        choices.append((YEARS, _("These years")))
        if not self.required:
            choices.append((ALL, _("All of it")))
        first = last = None
        if isinstance(current, list | tuple) and len(current) == 2:
            try:
                start, end = (load._instant(v) for v in current)
            except (TypeError, ValueError):
                start = end = None
            if start is not None:
                first, last = start.year, (end.year - 1 if (end.month, end.day) == (1, 1) else end.year)
        if _parameter(current) == given and given:
            chosen = GIVEN
        elif first is not None:
            chosen = YEARS
        else:
            chosen = ALL if not self.required else YEARS
        found = {}
        if len(choices) > 1:
            found[self.key] = forms.ChoiceField(label=self.label, choices=choices, initial=chosen)
        found[f"{self.key}__from"] = forms.IntegerField(
            label=_("From the year"), required=False, initial=first, min_value=1800, max_value=2300
        )
        found[f"{self.key}__to"] = forms.IntegerField(
            label=_("Up to and including the year"), required=False, initial=last, min_value=1800, max_value=2300
        )
        return found

    def value(self, cleaned, form):
        chosen = cleaned.get(self.key) or YEARS
        if chosen == GIVEN:
            return {"from_parameter": self.context["given"]}
        if chosen == ALL:
            return None
        first, last = cleaned.get(f"{self.key}__from"), cleaned.get(f"{self.key}__to")
        if first is None or last is None:
            form.add_error(f"{self.key}__from", _("Write the first and the last year."))
            return None
        if last < first:
            form.add_error(f"{self.key}__to", _("The last year is before the first."))
            return None
        return [_midnight(first), _midnight(last + 1)]


class DatasetAsker(Asker):
    """A dataset the organisation may read: one of its Variables."""

    def fields(self, current):
        from .forms import readable_variables, variable_label

        organisation = self.context["organisation"]
        self._variables = {v.pk: v for v in readable_variables(organisation)}
        choices = [("", "---------")] + [(pk, variable_label(v, organisation)) for pk, v in self._variables.items()]
        initial = current.pk if current is not None else None
        # Not posted, the dataset already read stays.
        return {
            self.key: forms.TypedChoiceField(
                label=self.label,
                choices=choices,
                coerce=int,
                required=current is None,
                initial=initial,
                empty_value=None,
            )
        }

    def value(self, cleaned, form):
        return self._variables.get(cleaned.get(self.key))


ASKERS = {
    Field.CHOICE: ChoiceAsker,
    Field.BOOLEAN: BooleanAsker,
    Field.INTEGER: IntegerAsker,
    Field.NUMBER: NumberAsker,
    Field.TEXT: TextAsker,
    Field.LEVELS: LevelsAsker,
    Field.SEASON: SeasonAsker,
    Field.SLOT: SlotAsker,
    Field.YEARS: YearsAsker,
    Field.DATASET: DatasetAsker,
}


# ---- the form -----------------------------------------------------------------------------------


@dataclass
class Asked:
    asker: Asker
    node_id: str
    #: The argument of the step it is.
    name: str
    #: The product's parameter it is kept in, or "" for the step's own argument.
    parameter: str = ""


def _given_span(run_mode: str):
    """``(the parameter a run mode gives a span of time by, that in words)``."""
    span, _run = step_list.RUN_BINDINGS.get(run_mode, (None, None))
    words = {"range": _("The product's range"), "period": _("Each period, as it arrives")}
    return span, words.get(span, "")


def _ordered(graph: dict) -> list[str]:
    try:
        return [s.node_id for s in step_list.every_step(step_list.parse(graph))]
    except step_list.NotAList:
        from .steps import _order

        return _order(workflow.nodes(graph))


class StepsForm(forms.Form):
    """The values every step takes; ``fields_of(node_id)`` are one step's.

    ``own_values`` asks a step's own arguments too: the list is being built. Without
    it (a graph that is not a list, shown read-only) only the product's parameters are
    asked, the values a template left to choose.
    """

    def __init__(
        self,
        *args,
        graph,
        arguments,
        variants=(),
        run_mode="fixed",
        organisation=None,
        inputs=(),
        own_values=True,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.graph, self.arguments = graph, dict(arguments or {})
        self.asked: dict[str, Asked] = {}
        self._names: dict[str, list[str]] = {}
        self.by_node: dict[str, list[str]] = {}
        #: Each step's arguments a field asks, by step: what its card need not show again.
        self.answers: dict[str, set] = {}
        nodes = workflow.nodes(graph)
        by_node = {entry.node_id: entry for entry in inputs}
        given, given_label = _given_span(run_mode)
        for node_id in _ordered(graph):
            node = nodes[node_id]
            entry = process_registry.get(node.get("process_id", ""))
            if entry is None:
                continue
            for parameter in entry.parameters:
                name = parameter["name"]
                kind = entry.field(name)
                if kind in (Field.STEP, Field.HIDDEN, Field.GIVEN, Field.LOOKBACK) or kind not in ASKERS:
                    continue
                value = node.get("arguments", {}).get(name, _MISSING)
                bound = _parameter(value)
                optional = bool(parameter.get("optional"))
                default = parameter.get("default")
                context = {"organisation": organisation}
                if kind == Field.YEARS:
                    # Nothing needs a span: none is all of it.
                    optional = True
                    context.update(given=given, given_label=given_label)
                if bound is not None and not (kind == Field.YEARS and bound == given):
                    if bound in step_list.GIVEN_PARAMETERS or bound in variants:
                        continue
                    # A product's own span (a baseline) is years, never the run mode's.
                    context.pop("given", None)
                    self.answers.setdefault(node_id, set()).add(name)
                    if bound in self.asked:
                        continue
                    key, current, parameter_name = bound, self.arguments.get(bound, default), bound
                else:
                    if not own_values:
                        continue
                    key, parameter_name = f"{node_id}__{name}", ""
                    current = default if value is _MISSING else value
                    if kind == Field.DATASET:
                        read = by_node.get(node_id)
                        if read is not None and read.collection is None and read.maker is not None:
                            # What another product makes: chosen on Inputs.
                            continue
                        current = read.variable if read is not None else None
                    self.answers.setdefault(node_id, set()).add(name)
                    if kind == Field.DATASET:
                        self.answers[node_id] |= {"bands", "units"}
                asker = ASKERS[kind](
                    key,
                    entry.label_of(name),
                    required=not optional,
                    schema=parameter.get("schema", {}),
                    context=context,
                )
                made = asker.fields(current)
                self._names[key] = list(made)
                self.fields.update(made)
                self.asked[key] = Asked(asker, node_id, name, parameter_name)
                self.by_node.setdefault(node_id, []).extend(made)
        self.fields[ANSWERED] = forms.CharField(required=False, widget=forms.HiddenInput, initial="1")
        self.answered = self.data is not None and any(self.add_prefix(n) in self.data for n in self.fields)
        if self.is_bound and not self.answered:
            for found in self.fields.values():
                found.required = False
        #: Values not posted at all keep what they are; a tick box not posted is unticked, as a browser sends it.
        self.kept = set()
        if self.is_bound:
            for key, asked in self.asked.items():
                names = self._names[key]
                if isinstance(asked.asker, BooleanAsker) or any(self.add_prefix(n) in self.data for n in names):
                    continue
                self.kept.add(key)
                for name in names:
                    self.fields[name].required = False

    def fields_of(self, node_id: str) -> list:
        return [self[name] for name in self.by_node.get(node_id, [])]

    def unasked_fields(self) -> list:
        """Every field but the marker, in order: where a list of steps is not shown with them."""
        return [self[name] for name in self.fields if name != ANSWERED]

    def full_clean(self):
        if self.is_bound and not self.answered:
            self._errors, self.cleaned_data = ErrorDict(), {}
            return
        super().full_clean()

    def clean(self):
        cleaned = super().clean()
        self.values = {}
        for key, asked in self.asked.items():
            if key in self.kept or any(name in self._errors for name in self._names[key]):
                continue
            self.values[key] = asked.asker.value(cleaned, self)
        return cleaned

    def apply(self, graph: dict, arguments: dict, *, organisation=None) -> tuple[dict, dict]:
        """``(graph, arguments)`` with the answers written in: a parameter into the arguments, a step's
        own value into its node, a dataset read in its unit now."""
        import copy

        from georiva.processing import products

        if not self.answered:
            return graph, arguments
        graph, arguments = copy.deepcopy(graph), dict(arguments or {})
        for key, asked in self.asked.items():
            if key not in self.values:
                continue
            value = self.values[key]
            if asked.parameter:
                arguments[asked.parameter] = value
            elif isinstance(asked.asker, DatasetAsker):
                if value is not None:
                    graph = products.read_variable(graph, asked.node_id, organisation, value)
            else:
                workflow.nodes(graph)[asked.node_id].setdefault("arguments", {})[asked.name] = value
        return graph, arguments
