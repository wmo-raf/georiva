"""The questions a product is set up with: asked by the wizard, asked again on its Settings (ADR 0066 §21).

One form per question, used in both places, so the wizard and Settings cannot
disagree on what is asked or how an answer is checked.
"""

from __future__ import annotations

from datetime import UTC, datetime

from django import forms
from django.forms.utils import ErrorDict
from django.utils.translation import gettext_lazy as _

from georiva.core.models import Catalog, Variable
from georiva.processing import products
from georiva.processing.workflows import load


def readable_variables(organisation):
    """The Variables a product of ``organisation`` may read, by catalog, collection and name."""
    return (
        Variable.objects.filter(collection__in=load.readable_collections(organisation))
        .select_related("collection__catalog__organisation", "unit")
        .order_by("collection__catalog__name", "collection__name", "name")
    )


def variable_label(variable, organisation) -> str:
    collection = variable.collection
    where = f"{collection.catalog.name} › {collection.name} › {variable.name}"
    if collection.catalog.organisation_id != organisation.pk:
        where = f"{collection.catalog.organisation.name} › {where}"
    return f"{where} ({variable.unit.symbol})"


#: The answer to an input another product makes: make that product first.
MAKE_FIRST = "new"
PRODUCT_CHOICE = "product:"


class InputsForm(forms.Form):
    """Which Variable each input reads: one choice per ``load_collection`` step.

    An input another product makes (a template's ``made_by``: an anomaly's normal) is
    answered with a product instead — one of the organisation's made from that template,
    or :data:`MAKE_FIRST`, to make one first (ADR 0066 §22).
    """

    def __init__(self, *args, organisation, slots, makers=None, make_first=True, **kwargs):
        """``slots``: ``(node_id, label, help)`` of each input, in order. ``makers``: for an input another
        product makes, ``(the name of what makes it, the organisation's products that do)``, by its step's id."""
        super().__init__(*args, **kwargs)
        self.organisation = organisation
        self.makers = makers or {}
        self._variables = {v.pk: v for v in readable_variables(organisation)}
        self._products = {}
        choices = [("", "---------")] + [(pk, variable_label(v, organisation)) for pk, v in self._variables.items()]
        for node_id, label, help_text in slots:
            if node_id not in self.makers:
                self.fields[node_id] = forms.TypedChoiceField(
                    label=label, help_text=help_text, choices=choices, coerce=int
                )
                continue
            name, found = self.makers[node_id]
            self._products.update({f"{PRODUCT_CHOICE}{p.pk}": p for p in found})
            offered = [("", "---------")] + [(f"{PRODUCT_CHOICE}{p.pk}", p.name) for p in found]
            if make_first:
                offered.append((MAKE_FIRST, _("Make a new %(name)s first") % {"name": name}))
            self.fields[node_id] = forms.ChoiceField(label=label, help_text=help_text, choices=offered)

    def variables(self) -> dict:
        """The chosen Variable of each input, by its step's id."""
        return {node_id: self._variables[pk] for node_id, pk in self.cleaned_data.items() if node_id not in self.makers}

    def products(self) -> dict:
        """The chosen product of each input another product makes, by its step's id."""
        return {
            node_id: self._products[value]
            for node_id, value in self.cleaned_data.items()
            if node_id in self.makers and value in self._products
        }

    def to_make_first(self) -> str | None:
        """The step id of an input whose product is to be made first, if one is."""
        return next((node for node, value in self.cleaned_data.items() if value == MAKE_FIRST), None)


def _midnight(day) -> str:
    return datetime(day.year, day.month, day.day, tzinfo=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


class RangeForm(forms.Form):
    """When a fixed product runs: once, over a range (ADR 0066 §9)."""

    start = forms.DateField(label=_("From"), widget=forms.DateInput(attrs={"type": "date"}))
    end = forms.DateField(
        label=_("Up to"),
        help_text=_("Not included: a range of January is from 1 January up to 1 February."),
        widget=forms.DateInput(attrs={"type": "date"}),
    )

    def clean(self):
        cleaned = super().clean()
        start, end = cleaned.get("start"), cleaned.get("end")
        if start and end and not start < end:
            raise forms.ValidationError(_("The range ends before it starts."))
        return cleaned

    def arguments(self) -> dict:
        return {"range": [_midnight(self.cleaned_data["start"]), _midnight(self.cleaned_data["end"])]}

    @staticmethod
    def initial_from(arguments: dict) -> dict:
        value = (arguments or {}).get("range") or []
        if len(value) != 2:
            return {}
        try:
            start, end = (datetime.fromisoformat(str(v).replace("Z", "+00:00")).date() for v in value)
        except ValueError:
            return {}
        return {"start": start, "end": end}


class PerRunForm(forms.Form):
    """When a product runs per forecast run: as each run closes, for a number of days of it (ADR 0066 §9)."""

    days = forms.IntegerField(
        label=_("Days of each run"),
        min_value=1,
        max_value=30,
        help_text=_("One output a day, 24 hours from the run's start: 0–24 h, 24–48 h, and so on."),
    )

    def arguments(self) -> dict:
        return {"days": self.cleaned_data["days"]}

    @staticmethod
    def initial_from(arguments: dict) -> dict:
        from georiva.processing.products import DAYS, DEFAULT_DAYS

        return {"days": (arguments or {}).get(DAYS) or DEFAULT_DAYS}


def schedule_form(run_mode: str):
    """The form asking when a product of ``run_mode`` runs."""
    from georiva.processing.models import DerivedProduct

    return PerRunForm if run_mode == DerivedProduct.RunMode.PER_RUN else RangeForm


#: Parameters a run mode or a variant gives the graph, never asked as a step's setting.
NOT_ASKED = frozenset({"range", "run", "window", "days", "period"})

_SUFFIXES = (("_km2", " (km²)"), ("_km", " (km)"))


def _parameter_label(name: str) -> str:
    for suffix, shown in _SUFFIXES:
        if name.endswith(suffix):
            return name.removesuffix(suffix).replace("_", " ").capitalize() + shown
    return name.replace("_", " ").capitalize()


def step_parameters(graph: dict, variants=()) -> list[tuple[str, dict]]:
    """``(parameter, its schema)`` of each value the graph's steps read from the product's arguments, in step
    order: what Settings and the wizard ask. A run mode's and a variant's are left out."""
    from georiva.processing.views.steps import _order
    from georiva.processing.workflows import run as workflow
    from georiva.processing.workflows.processes import process_registry

    nodes = workflow.nodes(graph)
    found = {}
    for node_id in _order(nodes):
        node = nodes[node_id]
        entry = process_registry.get(node.get("process_id", ""))
        schemas = {p["name"]: p.get("schema", {}) for p in (entry.spec.get("parameters", []) if entry else [])}
        for name, value in node.get("arguments", {}).items():
            if isinstance(value, dict) and set(value) == {"from_parameter"}:
                parameter = value["from_parameter"]
                if parameter not in NOT_ASKED and parameter not in variants and parameter not in found:
                    found[parameter] = schemas.get(name, {})
    return list(found.items())


def _numbers(text: str) -> list:
    values = []
    for part in str(text or "").replace(";", ",").split(","):
        if not part.strip():
            continue
        number = float(part)
        values.append(int(number) if number.is_integer() else number)
    return values


class StepArgumentsForm(forms.Form):
    """The values the steps read from the product's arguments: levels, a direction, how much to clean up.

    A field per parameter, made from the schema of the step argument that reads it: a
    choice for one of a few values, a tick for yes or no, a number, or a list of numbers.
    Posted without any of its fields, nothing is answered and nothing changes: the
    steps were only looked at.
    """

    def __init__(self, *args, graph, arguments, variants=(), **kwargs):
        super().__init__(*args, **kwargs)
        arguments = arguments or {}
        self.kinds = {}
        for name, schema in step_parameters(graph, variants):
            value = arguments.get(name)
            schemas = schema if isinstance(schema, list) else [schema]
            types = {s.get("type") for s in schemas if isinstance(s, dict)}
            enum = next((s["enum"] for s in schemas if isinstance(s, dict) and s.get("enum")), None)
            label = _parameter_label(name)
            if enum:
                field, kind = forms.ChoiceField(label=label, choices=[(v, v) for v in enum]), "choice"
            elif "boolean" in types or isinstance(value, bool):
                field, kind = forms.BooleanField(label=label, required=False), "boolean"
            elif "array" in types or isinstance(value, list):
                field = forms.CharField(label=label, help_text=_("Numbers, separated by commas: 30, 50, 100."))
                kind = "numbers"
                value = ", ".join(str(v) for v in value or [])
            elif "integer" in types or isinstance(value, int):
                field, kind = forms.IntegerField(label=label), "integer"
            elif "number" in types or isinstance(value, float):
                field, kind = forms.FloatField(label=label), "number"
            else:
                field, kind = forms.CharField(label=label), "text"
            field.initial = value
            self.fields[name] = field
            self.kinds[name] = kind
        self.answered = self.data is not None and any(self.add_prefix(name) in self.data for name in self.fields)
        if self.is_bound and not self.answered:
            for field in self.fields.values():
                field.required = False

    def full_clean(self):
        if self.is_bound and not self.answered:
            self._errors, self.cleaned_data = ErrorDict(), {}
            return
        super().full_clean()

    def clean(self):
        cleaned = super().clean()
        for name, kind in self.kinds.items():
            if kind == "numbers" and name in cleaned:
                try:
                    cleaned[name] = _numbers(cleaned[name])
                except ValueError:
                    self.add_error(name, _("Write numbers, separated by commas."))
                    continue
                if not cleaned[name]:
                    self.add_error(name, _("Write at least one number."))
        return cleaned

    def arguments(self) -> dict:
        return dict(self.cleaned_data)


class OutputsForm(forms.Form):
    """What the product is called, and where its output collection is made (ADR 0066 §14).

    Once its output collection exists, where it is and its address name are fixed:
    only the name is asked.
    """

    name = forms.CharField(label=_("Name"), max_length=255)
    slug = forms.SlugField(
        label=_("Address name"),
        max_length=100,
        help_text=_("Names the product and its output collection in addresses. Letters, numbers and hyphens."),
    )
    catalog = forms.ModelChoiceField(
        label=_("Catalog"),
        queryset=Catalog.objects.none(),
        help_text=_("Where its output collection is made, private until you share it."),
    )

    def __init__(self, *args, organisation, product=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.organisation = organisation
        self.product = product
        self.fixed = product is not None and products.output_collections(product).exists()
        if self.fixed:
            del self.fields["slug"]
            del self.fields["catalog"]
        else:
            self.fields["catalog"].queryset = Catalog.objects.filter(organisation=organisation).order_by("name")

    def clean_slug(self):
        from georiva.processing.models import DerivedProduct

        slug = self.cleaned_data["slug"]
        taken = DerivedProduct.objects.filter(organisation=self.organisation, slug=slug)
        if self.product is not None:
            taken = taken.exclude(pk=self.product.pk)
        if taken.exists():
            raise forms.ValidationError(_("Another product is already called this."))
        return slug

    def clean(self):
        cleaned = super().clean()
        catalog, slug = cleaned.get("catalog"), cleaned.get("slug")
        if catalog is not None and slug and catalog.collections.filter(slug=slug).exists():
            self.add_error(
                "slug",
                _("%(catalog)s already has a collection called %(slug)s: choose another address name.")
                % {"catalog": catalog.name, "slug": slug},
            )
        return cleaned
