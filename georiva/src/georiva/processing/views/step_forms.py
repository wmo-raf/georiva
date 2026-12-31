"""The values a workflow's steps take, asked as forms made from process metadata (ADR 0066 §24).

No form is written for one process. Each parameter a step's process takes is asked
by its kind (``processes.Field``): a dataset picker, years, a season, a calendar slot,
levels, a choice of its enum, a tick, a number or a line of text. The process's
metadata says the kind where its schema does not; its ``labels`` say a parameter's name
in words.

A value may be made a **variant** (ADR 0066 §10): several values, each making its own
output — an Item for each calendar slot, or a collection for each other value. A step's
own value made one becomes a parameter of the product, named after the argument.
Each value that may vary is asked with "One value or several", and the values.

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

from georiva.core.conditional_fields import ConditionalFieldsMixin
from georiva.geoprocessing import slots
from georiva.geoprocessing.temporal import SEASONS
from georiva.processing.products import level_styles
from georiva.processing.workflows import load, refs, step_list
from georiva.processing.workflows import run as workflow
from georiva.processing.workflows.processes import Field, process_registry

from .level_fields import LevelsField

#: Posted with the form, so a form whose every field is an unticked box still says it was answered.
ANSWERED = "steps_form"

_MISSING = object()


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

    def conditions(self) -> dict:
        """What each of its fields is asked for, where it is not always (``ConditionalFieldsMixin``)."""
        return {}

    def value(self, cleaned: dict, form):
        return cleaned.get(self.key)


class ChoiceAsker(Asker):
    def fields(self, current):
        schemas = self.schema if isinstance(self.schema, list) else [self.schema]
        enum = next((s["enum"] for s in schemas if isinstance(s, dict) and s.get("enum")), [])
        # One of a few values, the first when none is given: never none.
        words = self.context.get("choice_label") or (lambda value: value)
        choices = [(v, words(v)) for v in enum]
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
        #: The levels as they are, and the direction they are in: mildest first is told by it.
        self.current = list(current) if isinstance(current, list | tuple) else []
        self.direction = "below" if self.context.get("direction") == "below" else "above"
        rows = {row["level"]: row for row in level_styles.shown(self.context.get("level_styles"), self.current)}
        help_text = _("One area is drawn for each. Colours and names are how maps show it.")
        if self.context.get("live"):
            help_text = _(
                "One area is drawn for each. Colours and names show on the maps as soon as you save; "
                "a level added, changed or removed waits until you publish."
            )
        asked = LevelsField(
            label=self.label,
            required=self.required,
            initial=[rows[level] for level in level_styles.by_severity(rows, self.direction)],
            help_text=help_text,
        )
        return {self.key: asked}

    def value(self, cleaned, form):
        """The levels, mildest first; as they were when they are the same ones, whatever order that was, so
        that a product saved as it is stays as it is."""
        rows = cleaned.get(self.key) or []
        direction = form.answer(self.context.get("node_id"), "direction", self.direction)
        found = level_styles.by_severity([row["level"] for row in rows], direction)
        form.level_styles.update(
            {level_styles.key(row["level"]): {"color": row["color"], "name": row["name"]} for row in rows}
        )
        if direction == self.direction and sorted(found) == sorted(self.current):
            return self.current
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
                help_text=_("10, 11, 12 is October to December."),
            ),
        }

    def conditions(self):
        return {f"{self.key}__months": {self.key: [MONTHS]}}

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


#: Each calendar slot resolution, with its heading in a list of slots.
SLOT_RESOLUTIONS = (
    ("month", gettext_lazy("Months")),
    ("dekad", gettext_lazy("Dekads")),
    ("pentad", gettext_lazy("Pentads")),
)

#: The slots a collection of each cadence holds: a monthly one, months only.
_SLOTS_OF_CADENCE = {"monthly": ("month",), "dekadal": ("dekad",), "pentadal": ("pentad",)}


def slot_resolutions(graph: dict, node_id: str, inputs=()) -> tuple[str, ...]:
    """The slot resolutions a step's data can be chosen by: the period it was aggregated to, else its
    dataset's cadence (a monthly input, months); every one where neither says."""
    nodes = workflow.nodes(graph)
    by_node = {entry.node_id: entry for entry in inputs}
    every = tuple(r for r, _heading in SLOT_RESOLUTIONS)
    seen = set()
    current = node_id
    while current in nodes and current not in seen:
        seen.add(current)
        node = nodes[current]
        arguments = node.get("arguments", {})
        period = arguments.get("period")
        if current != node_id and isinstance(period, str) and period in every:
            return (period,)
        if node.get("process_id") == "load_collection":
            read = by_node.get(current)
            collection = getattr(read, "collection", None)
            return _SLOTS_OF_CADENCE.get(getattr(collection, "time_resolution", ""), every)
        fed = list(refs.nodes_read({"data": arguments.get("data")})) or list(refs.nodes_read(arguments))
        current = fed[0] if fed else None
    return every


def _slot_groups(resolutions, current=(), *, every_one=False) -> list:
    """The slot choices, grouped by resolution: those in ``resolutions``, and any ``current`` is of."""
    held = {v["resolution"] for v in current if slots.is_slot(v)}
    groups = []
    for resolution, heading in SLOT_RESOLUTIONS:
        if resolution not in resolutions and resolution not in held:
            continue
        choices = [(f"{resolution}:{EVERY}", _("Every one of them"))] if every_one else []
        choices += [(f"{s['resolution']}:{s['index']}", slots.label(s)) for s in slots.every(resolution)]
        groups.append((str(heading), choices))
    return groups


class SlotAsker(Asker):
    """One calendar slot: a month, dekad or pentad of the year; those of the data's cadence only."""

    def fields(self, current):
        resolutions = self.context.get("slot_resolutions") or tuple(r for r, _h in SLOT_RESOLUTIONS)
        groups = _slot_groups(resolutions, [current] if slots.is_slot(current) else [])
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
        if refs.parameter_of(current) == given and given:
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

    def conditions(self):
        # With no choice but these years, there is no field to follow, and the two always show.
        return {f"{self.key}__from": {self.key: [YEARS]}, f"{self.key}__to": {self.key: [YEARS]}}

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
        from .forms import grouped_choices, input_match, readable_variables, suitable

        organisation = self.context["organisation"]
        match = input_match(self.context.get("match"), self.context.get("run_mode", ""))
        readable = suitable(
            readable_variables(organisation), match=match, own_origin=self.context.get("own_origin", "")
        )
        if current is not None and current.pk not in {v.pk for v in readable}:
            readable.append(current)  # what it reads already stays offered
        self._variables = {v.pk: v for v in readable}
        choices = [("", "---------"), *grouped_choices(readable, organisation, match)]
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


# ---- variants -----------------------------------------------------------------------------------

#: The kinds of value that may be a variant: Items for each calendar slot, collections for any of them.
VARYING = (Field.SLOT, Field.CHOICE, Field.BOOLEAN, Field.INTEGER, Field.NUMBER, Field.TEXT)
VARIANT, VALUES = "__variant", "__values"
EVERY = "*"


def _slot_value(slot) -> str:
    return f"{slot['resolution']}:{slot['index']}"


class VariantAsker:
    """Whether a value is one, or several each making its own output, and the several."""

    def __init__(self, key, kind, schema, resolutions=None):
        self.key, self.kind, self.schema = key, kind, schema or {}
        self.resolutions = resolutions or tuple(r for r, _h in SLOT_RESOLUTIONS)

    def fields(self, becomes: str, values) -> dict:
        from georiva.processing import products

        choices = [("", _("One value"))]
        if self.kind == Field.SLOT:
            choices.append((products.VARIANT_ITEMS, _("An output for each of several slots")))
        choices.append((products.VARIANT_COLLECTIONS, _("A collection for each of several values")))
        found = {
            f"{self.key}{VARIANT}": forms.ChoiceField(
                label=_("One value or several"),
                choices=choices,
                required=False,
                initial=becomes or "",
            )
        }
        values = values if isinstance(values, list) else []
        if self.kind == Field.SLOT:
            groups = _slot_groups(self.resolutions, values, every_one=True)
            initial = [_slot_value(v) for v in values if slots.is_slot(v)]
            found[f"{self.key}{VALUES}"] = forms.MultipleChoiceField(
                label=_("The slots"),
                choices=groups,
                required=False,
                initial=initial,
                # Tall enough to see a month's slots and choose among them without scrolling a sliver.
                widget=forms.SelectMultiple(attrs={"size": 16}),
            )
        else:
            text = ", ".join("yes" if v is True else "no" if v is False else str(v) for v in values)
            found[f"{self.key}{VALUES}"] = forms.CharField(
                label=_("The values"),
                required=False,
                initial=text,
                help_text=_("Separated by commas: each makes a collection of its own."),
            )
        return found

    def becomes(self, cleaned) -> str:
        return cleaned.get(f"{self.key}{VARIANT}") or ""

    def values(self, cleaned, form) -> list | None:
        name = f"{self.key}{VALUES}"
        raw = cleaned.get(name)
        if self.kind == Field.SLOT:
            found = []
            for chosen in raw or []:
                resolution, _sep, index = chosen.partition(":")
                every = slots.every(resolution) if index == EVERY else [{"resolution": resolution, "index": int(index)}]
                found.extend(s for s in every if s not in found)
        else:
            found = []
            for part in str(raw or "").split(","):
                if not part.strip():
                    continue
                value = self._value(part.strip())
                if value is None:
                    form.add_error(name, _("“%(value)s” is not one of the values this step takes.") % {"value": part})
                    return None
                found.append(value)
        if not found:
            form.add_error(name, _("Choose at least one value."))
            return None
        return found

    def _value(self, text):
        if self.kind == Field.BOOLEAN:
            return {"yes": True, "true": True, "no": False, "false": False}.get(text.lower())
        if self.kind in (Field.INTEGER, Field.NUMBER):
            try:
                number = float(text)
            except ValueError:
                return None
            if self.kind == Field.INTEGER:
                return int(number) if number.is_integer() else None
            return int(number) if number.is_integer() else number
        if self.kind == Field.CHOICE:
            schemas = self.schema if isinstance(self.schema, list) else [self.schema]
            enum = next((s["enum"] for s in schemas if isinstance(s, dict) and s.get("enum")), [])
            return text if text in enum else None
        return text


# ---- the form -----------------------------------------------------------------------------------


@dataclass
class Asked:
    asker: Asker
    node_id: str
    #: The argument of the step it is.
    name: str
    #: The product's parameter it is kept in, or "" for the step's own argument.
    parameter: str = ""
    #: What stands for an answer left empty: the process's default, where no value means nothing else.
    default: object = None
    #: Asks whether it is one value or a variant's several, for a kind that may vary.
    variant: VariantAsker | None = None
    #: What the field showed: a step's own argument it does not write, answered the same, stays unwritten.
    shown: object = None
    #: For a step's own value made a variant: the parameter it becomes.
    new_parameter: str = ""


def _given_span(run_mode: str):
    """``(the parameter a run mode gives a span of time by, that in words)``."""
    from georiva.processing.products import run_modes

    rules = run_modes.rules(run_mode)
    return rules.span_parameter, str(rules.span_words)


def _ordered(graph: dict) -> list[str]:
    try:
        return [s.node_id for s in step_list.every_step(step_list.parse(graph))]
    except step_list.NotAList:
        from .steps import _order

        return _order(workflow.nodes(graph))


def _may_vary(entry, node: dict, variants: dict) -> set:
    """The arguments of a step that are offered as several values: one per step — its calendar slot if
    it has one (a normal varies by slot), else its first that may vary — and any already a variant."""
    names = [p["name"] for p in entry.parameters if entry.field(p["name"]) in VARYING]
    slot = next((n for n in names if entry.field(n) == Field.SLOT), None)
    chosen = {slot} if slot else set(names[:1])
    for name in names:
        bound = refs.parameter_of(node.get("arguments", {}).get(name))
        if bound is not None and bound in variants:
            chosen.add(name)
    return chosen


def _free(name: str, node_id: str, taken: set) -> str:
    """A parameter name for a step's own value made a variant: the argument's, unless another has it."""
    for candidate in (name, f"{node_id}_{name}"):
        if candidate not in taken:
            return candidate
    n = 2
    while f"{node_id}_{name}_{n}" in taken:
        n += 1
    return f"{node_id}_{name}_{n}"


class StepsForm(ConditionalFieldsMixin, forms.Form):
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
        own_origin="",
        matches=None,
        level_styles=None,
        live=False,
        **kwargs,
    ):
        """``level_styles``: how the product's levels are shown now; ``live``: whether it is published, so that
        what is changed here waits, but for these."""
        super().__init__(*args, **kwargs)
        #: How each level answered is to be shown (``DerivedProduct.level_styles``), once cleaned.
        self.level_styles: dict = {}
        self.graph, self.arguments = graph, dict(arguments or {})
        self.variants = dict(variants or {})
        taken = workflow.parameters_named(workflow.nodes(graph)) | set(self.arguments) | set(step_list.GIVEN_PARAMETERS)
        self.asked: dict[str, Asked] = {}
        self._names: dict[str, list[str]] = {}
        self.conditions = {}
        self.by_node: dict[str, list[str]] = {}
        #: Each step's variant fields, by step: drawn apart from its values, folded away until used.
        self.variant_by_node: dict[str, list[str]] = {}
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
            may_vary = _may_vary(entry, node, self.variants)
            for parameter in entry.parameters:
                name = parameter["name"]
                kind = entry.field(name)
                if kind in (Field.STEP, Field.HIDDEN, Field.GIVEN, Field.LOOKBACK) or kind not in ASKERS:
                    continue
                value = node.get("arguments", {}).get(name, _MISSING)
                bound = refs.parameter_of(value)
                optional = bool(parameter.get("optional"))
                default = parameter.get("default")
                context = {
                    "organisation": organisation,
                    "own_origin": own_origin,
                    "choice_label": lambda value, entry=entry, name=name: entry.choice_label(name, value),
                    "match": (matches or {}).get(node_id),
                    "run_mode": run_mode,
                }
                if kind == Field.LEVELS:
                    direction = node.get("arguments", {}).get("direction")
                    named = refs.parameter_of(direction)
                    context.update(
                        node_id=node_id,
                        direction=self.arguments.get(named) if named else direction,
                        level_styles=level_styles,
                        live=live,
                    )
                if kind == Field.SLOT:
                    context["slot_resolutions"] = slot_resolutions(graph, node_id, inputs)
                if kind == Field.YEARS:
                    # Nothing needs a span: none is all of it.
                    optional = True
                    context.update(given=given, given_label=given_label)
                if bound is not None and not (kind == Field.YEARS and bound == given):
                    if bound in step_list.GIVEN_PARAMETERS:
                        continue
                    # A product's own span (a baseline) is years, never the run mode's.
                    context.pop("given", None)
                    self.answers.setdefault(node_id, set()).add(name)
                    if bound in self.asked:
                        continue
                    key, current, parameter_name = bound, self.arguments.get(bound, default), bound
                    if bound in self.variants:
                        values = current if isinstance(current, list) else []
                        current = values[0] if values else default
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
                # Left empty, or kept with no value, it is the process's default.
                fallback = None if entry.takes_none(name) else default
                if current is None:
                    current = fallback
                asker = ASKERS[kind](
                    key,
                    entry.label_of(name),
                    required=not optional,
                    schema=parameter.get("schema", {}),
                    context=context,
                )
                made = asker.fields(current)
                self.conditions |= asker.conditions()
                if name in entry.help_texts:
                    next(iter(made.values())).help_text = entry.help_texts[name]
                varying = None
                if kind in VARYING and name in may_vary:
                    varying = VariantAsker(key, kind, parameter.get("schema"), context.get("slot_resolutions"))
                    becomes = self.variants.get(parameter_name, "") if parameter_name else ""
                    from georiva.processing import products

                    # Either the one value or the several, never both.
                    for single in made:
                        self.conditions[single] = {**self.conditions.get(single, {}), f"{key}{VARIANT}": [""]}
                    self.conditions[f"{key}{VALUES}"] = {
                        f"{key}{VARIANT}": [products.VARIANT_ITEMS, products.VARIANT_COLLECTIONS]
                    }
                    made.update(varying.fields(becomes, self.arguments.get(parameter_name) if becomes else None))
                    if self.is_bound and self.data.get(self.add_prefix(f"{key}{VARIANT}")):
                        # Several values: the one value is not needed.
                        for single in asker.fields(current):
                            made[single].required = False
                self._names[key] = list(made)
                self.fields.update(made)
                self.asked[key] = Asked(asker, node_id, name, parameter_name, fallback, varying, current)
                varied = (f"{key}{VARIANT}", f"{key}{VALUES}")
                self.by_node.setdefault(node_id, []).extend(n for n in made if n not in varied)
                self.variant_by_node.setdefault(node_id, []).extend(n for n in made if n in varied)
                if varying is not None and not parameter_name:
                    # Made a variant, a step's own value is kept as a parameter of the product named after it.
                    self.asked[key].new_parameter = _free(name, node_id, taken)
                    taken.add(self.asked[key].new_parameter)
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

    def variant_fields_of(self, node_id: str) -> list:
        return [self[name] for name in self.variant_by_node.get(node_id, [])]

    def varies(self, node_id: str) -> bool:
        """Whether a value of the step is a variant, or was just posted as one: its variant fields are shown
        unfolded, so that what is wrong with them is seen."""
        posted = self.is_bound and any(
            self[f"{key}{VARIANT}"].value()
            for key, asked in self.asked.items()
            if asked.node_id == node_id and asked.variant is not None
        )
        return bool(posted or self.variant_values(node_id))

    def variant_values(self, node_id: str) -> list:
        """The values of each of the step's variants, as the product has them: what its card says it makes."""
        return [
            self.arguments.get(a.parameter)
            for a in self.asked.values()
            if a.node_id == node_id and a.parameter and a.parameter in self.variants
        ]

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
        self.level_styles = {}
        #: ``{key: (what it becomes, its values)}`` of each value answered as a variant, or as one value ("").
        self.varied = {}
        for key, asked in self.asked.items():
            if key in self.kept or any(name in self._errors for name in self._names[key]):
                continue
            if asked.variant is not None and asked.variant.becomes(cleaned):
                values = asked.variant.values(cleaned, self)
                if values is not None:
                    self.varied[key] = (asked.variant.becomes(cleaned), values)
                continue
            if asked.variant is not None:
                self.varied[key] = ("", None)
            self.values[key] = asked.asker.value(cleaned, self)
        return cleaned

    def answer(self, node_id: str, name: str, otherwise=None):
        """What the step ``node_id`` was answered for its argument ``name``; ``otherwise`` if not one value."""
        for key, asked in self.asked.items():
            if (asked.node_id, asked.name) == (node_id, name) and key not in self.kept:
                several = asked.variant is not None and asked.variant.becomes(self.cleaned_data)
                return otherwise if several else self.cleaned_data.get(key) or otherwise
        return otherwise

    def apply(self, graph: dict, arguments: dict, variants=None, *, organisation=None) -> tuple[dict, dict, dict]:
        """``(graph, arguments, variants)`` with the answers written in: a parameter into the arguments, a
        step's own value into its node — taken out of it when left empty, for the process's default — a dataset
        read in its unit now; a variant's values into the arguments, a step's own value made one bound to a
        parameter of its name."""
        import copy

        from georiva.processing import products

        variants = dict(self.variants if variants is None else variants)
        if not self.answered:
            return graph, arguments, variants
        graph, arguments = copy.deepcopy(graph), dict(arguments or {})
        # A value refused is left as it was: only the right ones are written.
        refused = {key for key, names in self._names.items() if any(n in self.errors for n in names)}
        for key, (becomes, values) in self.varied.items():
            if key in refused:
                continue
            asked = self.asked[key]
            parameter = asked.parameter
            if becomes:
                if not parameter:
                    parameter = asked.new_parameter
                    node_arguments = workflow.nodes(graph)[asked.node_id].setdefault("arguments", {})
                    node_arguments[asked.name] = {"from_parameter": parameter}
                arguments[parameter] = values
                variants[parameter] = becomes
            elif parameter in variants:
                # One value again: what was asked as one is written below.
                del variants[parameter]
        for key, asked in self.asked.items():
            if key not in self.values or key in refused:
                continue
            value = self.values[key]
            empty = asked.default is not None and value in (None, "", [])
            if asked.parameter:
                value = asked.default if empty else value
                arguments[asked.parameter] = value
            elif isinstance(asked.asker, DatasetAsker):
                if value is not None:
                    graph = products.read_variable(graph, asked.node_id, organisation, value)
            else:
                node = workflow.nodes(graph)[asked.node_id]
                written = asked.name in node.get("arguments", {})
                if empty:
                    node.get("arguments", {}).pop(asked.name, None)
                elif written or (value != asked.shown and (asked.default is None or value != asked.default)):
                    # A default the step does not write stays unwritten, no value (a dataset's whole time)
                    # included: writing it would be a change to the graph, and rebuild a product saved as it
                    # was (a process may gain a parameter).
                    node.setdefault("arguments", {})[asked.name] = value
        return graph, arguments, variants
