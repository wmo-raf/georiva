"""The questions a product is set up with: asked by the wizard, asked again on its Settings (ADR 0066 §21).

One form per question, used in both places, so the wizard and Settings cannot
disagree on what is asked or how an answer is checked.
"""

from __future__ import annotations

import copy
from collections import Counter
from datetime import UTC, datetime

from django import forms
from django.utils.functional import cached_property
from django.utils.text import slugify
from django.utils.translation import gettext_lazy as _

from georiva.core.boundaries import clipping_of
from georiva.core.models import Catalog, Collection, Variable
from georiva.core.provisioning import catalog_slug_taken, slug_is_valid
from georiva.organisations.ownership import rows_of
from georiva.processing import lineage, products
from georiva.processing.products import run_modes


def readable_variables(organisation):
    """The Variables a product of ``organisation`` may read, by catalog, collection and name."""
    return (
        Variable.objects.filter(collection__in=Collection.objects.readable_by_org(organisation))
        .select_related("collection__catalog__organisation", "unit")
        .order_by("collection__catalog__name", "collection__name", "name")
    )


def variable_label(variable, organisation) -> str:
    collection = variable.collection
    where = f"{collection.catalog.name} › {collection.name} › {variable.name}"
    if collection.catalog.organisation_id != organisation.pk:
        where = f"{collection.catalog.organisation.name} › {where}"
    return f"{where} ({variable.shown_unit})" if variable.shown_unit else where


def suitable(variables, *, match=None, own_origin: str = "") -> list:
    """Those of ``variables`` an input may read: never what the product itself writes (``own_origin``,
    its engine type), and, where the input says whether it reads a forecast (``match.forecast``), only
    data that is or is not one."""
    found = []
    for variable in variables:
        collection = variable.collection
        if own_origin and collection.derived_by == own_origin:
            continue
        if match is not None and match.forecast is not None and collection.is_forecast != match.forecast:
            continue
        found.append(variable)
    return found


def input_match(match, run_mode: str):
    """What an input fits: its template's ``match``, told whether it reads a forecast by the product's
    run mode where it does not say — a product run per forecast run reads one, any other none."""
    import dataclasses

    from georiva.processing.workflows.templates import Match

    forecast = run_modes.rules(run_mode).makes_forecasts
    if match is None:
        return Match(forecast=forecast)
    return match if match.forecast is not None else dataclasses.replace(match, forecast=forecast)


def grouped_choices(variables, organisation, match=None, *, only_fitting=False, scope=()) -> list:
    """The choices of a dataset: what fits the input's ``match`` first, under its own heading — that of the
    collections ``scope`` names (pks) first of it — then the rest, unless ``only_fitting``; one list where the
    input says nothing of what it fits."""
    from georiva.processing.suggestions import collection_keys

    if match is None or not match.asks():
        return variable_choices(variables, organisation)
    keys = collection_keys({v.collection for v in variables})
    fitting = [v for v in variables if match.fits(v, v.collection, keys.get(v.collection_id, ()))]
    others = [v for v in variables if v not in fitting]
    if scope:
        fitting.sort(key=lambda v: v.collection_id not in scope)
    groups = []
    if fitting:
        groups.append((_("Fits this input"), variable_choices(fitting, organisation)))
    if others and not (only_fitting and fitting):
        groups.append((_("Other data") if fitting else _("Data"), variable_choices(others, organisation)))
    return groups


def variable_choices(variables, organisation) -> list[tuple[int, str]]:
    """``(pk, label)`` of each of ``variables``: :func:`variable_label`, with the collection's address name
    added where two would read the same."""
    labelled = [(v, variable_label(v, organisation)) for v in variables]
    seen = Counter(label for _v, label in labelled)
    return [
        (v.pk, f"{label} — {v.collection.catalog.slug}/{v.collection.slug}" if seen[label] > 1 else label)
        for v, label in labelled
    ]


def free_slug(organisation, catalog, slug: str, *, product=None) -> str:
    """``slug``, or the first of ``slug-2``, ``slug-3``… that no other product of ``organisation`` is called
    and no collection of ``catalog`` has: an address name the output can take."""
    from georiva.processing.models import DerivedProduct

    def taken(candidate):
        products_named = rows_of(organisation, DerivedProduct.objects.filter(slug=candidate))
        if product is not None:
            products_named = products_named.exclude(pk=product.pk)
        in_catalog = catalog is not None and catalog.collections.filter(slug=candidate).exists()
        return products_named.exists() or in_catalog

    if not taken(slug):
        return slug
    n = 2
    while taken(f"{slug[:95]}-{n}"):
        n += 1
    return f"{slug[:95]}-{n}"


def name_taken(organisation, name: str, *, product=None) -> bool:
    """Whether another product of ``organisation`` is named ``name`` (case aside)."""
    from georiva.processing.models import DerivedProduct

    found = rows_of(organisation, DerivedProduct.objects.filter(name__iexact=name.strip()))
    if product is not None:
        found = found.exclude(pk=product.pk)
    return found.exists()


def makers_offered(organisation, asked: dict, *, but=None) -> dict:
    """``{step: (name, products)}`` for each step of ``asked``, ``{step: (name, template)}``, reading what a product
    made from ``template`` makes: the organisation's such products a step can read, never ``but``, the product
    reading them."""
    from georiva.processing.models import DerivedProduct

    found = {}
    for node_id, (name, template) in asked.items():
        made = rows_of(organisation, DerivedProduct.objects.filter(template=template)).order_by("name")
        if but is not None:
            made = made.exclude(pk=but.pk)
        found[node_id] = (name, [product for product in made if not products.read_refusal(product)])
    return found


def inputs_initial(entries, makers) -> dict:
    """What each of ``entries`` (``ProductInput``) reads, as :class:`InputsForm` asks it: the product making it
    where ``makers`` has it, else its Variable."""
    initial = {}
    for entry in entries:
        if entry.node_id in makers and entry.maker is not None:
            initial[entry.node_id] = f"{PRODUCT_CHOICE}{entry.maker.pk}"
        elif entry.variable is not None:
            initial[entry.node_id] = entry.variable.pk
    return initial


#: The answer to an input another product makes: make that product first.
MAKE_FIRST = "new"
PRODUCT_CHOICE = "product:"


class InputsForm(forms.Form):
    """Which Variable each input reads: one choice per ``load_collection`` step.

    An input another product makes (a template's ``made_by``: an anomaly's normal) is
    answered with a product instead — one of the organisation's made from that template,
    or :data:`MAKE_FIRST`, to make one first (ADR 0066 §22).
    """

    def __init__(
        self,
        *args,
        organisation,
        slots,
        makers=None,
        make_first=True,
        matches=None,
        own_origin="",
        run_mode="",
        only_fitting=False,
        scope=(),
        **kwargs,
    ):
        """``slots``: ``(node_id, label, help)`` of each input, in order. ``makers``: for an input another
        product makes, ``(the name of what makes it, the organisation's products that do)``, by its step's id.
        ``matches``: what each input fits (a template's ``Match``), by its step's id; ``own_origin``: the
        product's engine type, whose outputs it never reads. ``only_fitting``: an input that says what it
        fits offers nothing else (a suggestion started it), the data of the collections ``scope`` names first."""
        super().__init__(*args, **kwargs)
        self.organisation = organisation
        self.makers = makers or {}
        matches = matches or {}
        readable = suitable(readable_variables(organisation), own_origin=own_origin)
        self._variables = {v.pk: v for v in readable}
        self._products = {}
        for node_id, label, help_text in slots:
            if node_id not in self.makers:
                match = input_match(matches.get(node_id), run_mode) if run_mode else matches.get(node_id)
                offered = suitable(readable, match=match)
                current = self._variables.get(self.initial.get(node_id))
                if current is not None and current not in offered:
                    offered.append(current)  # what it reads already stays offered
                grouped = grouped_choices(offered, organisation, match, only_fitting=only_fitting, scope=scope)
                choices = [("", "---------"), *grouped]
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

    start = forms.DateField(label=_("From"), widget=forms.DateInput(format="%Y-%m-%d", attrs={"type": "date"}))
    end = forms.DateField(
        label=_("Up to"),
        help_text=_("Not included: a range of January is from 1 January up to 1 February."),
        widget=forms.DateInput(format="%Y-%m-%d", attrs={"type": "date"}),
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
        span = run_modes.range_dates(arguments)
        return {"start": span[0], "end": span[1]} if span else {}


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


class ArrivalForm(forms.Form):
    """When a product runs per arrival: as each period arrives. Nothing of its own to ask."""

    def arguments(self) -> dict:
        return {}

    @staticmethod
    def initial_from(arguments: dict) -> dict:
        return {}


#: The form asking when a product of each run mode runs (see ``products.run_modes``).
SCHEDULE_FORMS = {"fixed": RangeForm, "per_run": PerRunForm, "per_arrival": ArrivalForm}


def asks_lookback(run_mode: str, graph: dict | None = None) -> bool:
    """Whether a product reads a number of periods for each output (ADR 0066 §9): one whose workflow
    reads its lookback (a fit to 3-month totals, a 3-dekad total), or one run per arrival with a step
    totalling over a window. One run per arrival reading its own period only reads 1, and is not asked."""
    from georiva.processing.workflows import run as workflow
    from georiva.processing.workflows.processes import Field, process_registry

    has_default = run_modes.rules(run_mode).default_lookback is not None
    if graph is None:
        return has_default
    nodes = workflow.nodes(graph)
    if products.LOOKBACK in workflow.parameters_named(nodes):
        return True
    if not has_default:
        return False
    for node in nodes.values():
        entry = process_registry.get(node.get("process_id", ""))
        if entry is not None and any(entry.field(p["name"]) == Field.LOOKBACK for p in entry.parameters):
            return True
    return False


def schedule_form(run_mode: str, graph: dict | None = None):
    """The form asking when a product of ``run_mode`` runs — and over how many periods, where it reads
    a lookback (:func:`asks_lookback`)."""
    base = SCHEDULE_FORMS[run_modes.rules(run_mode).name]
    if not asks_lookback(run_mode, graph):
        return base

    class WithLookback(base):
        lookback = forms.IntegerField(
            label=_("Periods each output reads"),
            min_value=1,
            max_value=products.MAX_LOOKBACK,
            help_text=_(
                "How many periods of its data each output is made from, its own the last: 3 for a 3-dekad "
                "total or an SPI-3. A step totalling over a window totals over these."
            ),
        )

        def arguments(self) -> dict:
            return {**super().arguments(), products.LOOKBACK: self.cleaned_data[products.LOOKBACK]}

        @staticmethod
        def initial_from(arguments: dict) -> dict:
            return {**base.initial_from(arguments), products.LOOKBACK: (arguments or {}).get(products.LOOKBACK, 1)}

    return WithLookback


class CatalogChoiceField(forms.ModelChoiceField):
    """A catalog, each saying whether what is written to it is clipped, and to what."""

    def label_from_instance(self, obj):
        return f"{obj.name} ({clipping_of(obj)})"


class OutputsForm(forms.Form):
    """What the product is called, and where its output collection is made (ADR 0066 §14).

    Once its output collection exists, where it is and its address name are fixed:
    only the name is asked. While another product reads what it will make, a change
    of either is refused, naming the reader (``lineage.address_problem``).

    With ``may_create_catalog`` (the wizard, for who may add one) the output may go in a new catalog, clipped to a
    boundary of its own: a harvested catalog, whose files stay upstream, has no clipping to set (ADR 0059 §1).
    """

    name = forms.CharField(label=_("Name"), max_length=255)
    slug = forms.SlugField(
        label=_("Address name"),
        max_length=100,
        help_text=_("Names the product and its output collection in addresses. Letters, numbers and hyphens."),
    )
    catalog = CatalogChoiceField(
        label=_("Catalog"),
        queryset=Catalog.objects.none(),
        help_text=_(
            "Where its output collection is made, private until you share it. The output is clipped as its catalog is."
        ),
        widget=forms.Select(attrs={"data-gr-new-catalog": ""}),
    )
    new_catalog = forms.CharField(
        label=_("Name of the new catalog"),
        max_length=255,
        required=False,
        widget=forms.TextInput(attrs={"data-gr-new-catalog-field": ""}),
    )
    new_catalog_boundary = forms.ModelChoiceField(
        label=_("Clip it to"),
        queryset=None,
        required=False,
        help_text=_("The country or area its data is cut to. With none chosen, nothing is clipped."),
    )

    def __init__(self, *args, organisation, product=None, may_create_catalog=False, **kwargs):
        super().__init__(*args, **kwargs)
        self.organisation = organisation
        self.product = product
        self.fixed = product is not None and products.output_collections(product).exists()
        if self.fixed:
            del self.fields["slug"]
            del self.fields["catalog"]
        else:
            catalogs = rows_of(organisation, Catalog.objects.select_related("boundary"))
            self.fields["catalog"].queryset = catalogs.order_by("name")
        if may_create_catalog and not self.fixed:
            from adminboundarymanager.models import AdminBoundary

            from georiva.core.views.viewsets import BoundaryChooserViewSet

            self.fields["catalog"].required = False
            self.fields["catalog"].empty_label = _("A new catalog")
            boundary = self.fields["new_catalog_boundary"]
            boundary.queryset = AdminBoundary.objects.all()
            boundary.widget = BoundaryChooserViewSet("boundary_chooser").widget_class(
                attrs={"data-gr-new-catalog-field": ""}
            )
        else:
            del self.fields["new_catalog"]
            del self.fields["new_catalog_boundary"]

    def clean_name(self):
        name = self.cleaned_data["name"].strip()
        if name_taken(self.organisation, name, product=self.product):
            raise forms.ValidationError(_("Another product is already named this: choose another name."))
        return name

    def clean_new_catalog(self):
        name = self.cleaned_data["new_catalog"].strip()
        if self.cleaned_data.get("catalog") is not None:
            return ""
        if not name:
            raise forms.ValidationError(_("Name the new catalog, or choose one that is there."))
        slug = self.new_catalog_slug(name)
        if not slug_is_valid(Catalog, slug):
            raise forms.ValidationError(_("Use letters (a-z) or digits in the name: its address is made from them."))
        if catalog_slug_taken(self.organisation, slug):
            raise forms.ValidationError(_("There is a catalog with this name already: choose it, or another name."))
        return name

    @staticmethod
    def new_catalog_slug(name: str) -> str:
        return slugify(name)[:100].strip("-")

    @cached_property
    def output_catalog(self):
        """The catalog chosen, or the new one asked for, made now: the form must be valid."""
        if self.cleaned_data["catalog"] is not None:
            return self.cleaned_data["catalog"]
        name = self.cleaned_data["new_catalog"]
        return Catalog.objects.create(
            organisation=self.organisation,
            name=name,
            slug=self.new_catalog_slug(name),
            file_format=Catalog.FileFormat.GEOTIFF,
            boundary=self.cleaned_data["new_catalog_boundary"],
            clip_mode=Catalog.ClipMode.MASK,
        )

    def clean_slug(self):
        from georiva.processing.models import DerivedProduct

        slug = self.cleaned_data["slug"]
        taken = rows_of(self.organisation, DerivedProduct.objects.filter(slug=slug))
        if self.product is not None:
            taken = taken.exclude(pk=self.product.pk)
        if taken.exists():
            free = free_slug(self.organisation, None, slug, product=self.product)
            raise forms.ValidationError(_("Another product is already called this: %(free)s is free.") % {"free": free})
        return slug

    def clean(self):
        cleaned = super().clean()
        catalog, slug = cleaned.get("catalog"), cleaned.get("slug")
        if catalog is not None and slug and catalog.collections.filter(slug=slug).exists():
            free = free_slug(self.organisation, catalog, slug, product=self.product)
            self.add_error(
                "slug",
                _(
                    "%(catalog)s already has a collection called %(slug)s: choose another address name, "
                    "such as %(free)s."
                )
                % {"catalog": catalog.name, "slug": slug, "free": free},
            )
        if self.product is not None and catalog is not None and slug:
            changed = copy.copy(self.product)
            changed.slug, changed.output_catalog = slug, catalog
            if problem := lineage.address_problem(self.product, changed):
                self.add_error(None, problem)
        return cleaned
