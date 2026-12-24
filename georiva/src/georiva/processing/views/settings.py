"""A product's Settings: every question its wizard asked, asked again (ADR 0066 §21, as ADR 0061 for a feed).

A strip of steps following the wizard — Inputs, Steps, When it runs, Outputs —
each with its own address and Save, inside the product's page with Settings
current. Steps is the step list (``builder.py``), as the wizard has it: steps added,
removed and moved, and the values each takes. Where the output collection is and
its address name are fixed once it exists, and say so.

A user who may view but not change a product reads its Settings with the fields
disabled. Inputs and When it runs change what the product computes, so on a
published product they go into its draft (``products.edit``; ADR 0066 §12): the
live version runs as it was until the draft is published or discarded, and these
steps show the draft. Its name is said, not computed, and changes at once.
"""

import copy
from dataclasses import dataclass

from django.contrib import messages
from django.core.exceptions import PermissionDenied
from django.db import transaction
from django.http import Http404
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy

from georiva.core.views.variable_settings import variable_settings
from georiva.organisations.ownership import rows_of
from georiva.processing import products
from georiva.processing.models import DerivedProduct
from georiva.processing.products import run_modes
from georiva.processing.workflows.templates import template_catalogue

from . import builder
from .forms import InputsForm, OutputsForm, inputs_initial, schedule_form
from .product_page import SETTINGS, get_product, may, shell_context

INPUTS, STEPS, SCHEDULE, OUTPUTS = "inputs", "steps", "schedule", "outputs"


@dataclass
class Step:
    slug: str
    label: str


#: The wizard's steps, in its words and order, but its last (publishing is the page's own action).
STEP_LIST = [
    Step(INPUTS, gettext_lazy("Inputs")),
    Step(STEPS, gettext_lazy("Steps")),
    Step(SCHEDULE, gettext_lazy("When it runs")),
    Step(OUTPUTS, gettext_lazy("Outputs")),
]


def step_url(product, slug) -> str:
    return reverse("products_settings_step", args=[product.pk, slug])


def home(request, pk):
    product = get_product(request, pk)
    return redirect(step_url(product, STEP_LIST[0].slug))


def input_slots(product) -> list[tuple[str, str, str]]:
    """``(node_id, label, help)`` of each dataset the product reads."""
    slots = []
    for i, entry in enumerate(products.inputs(product), 1):
        slots.append((entry.node_id, entry.description or _("Dataset %(n)s") % {"n": i}, ""))
    return slots


def _template_matches(product) -> dict:
    """What each of its template's inputs fits, by its step's id; nothing for a product built by hand."""
    template = template_catalogue.get(product.template) if product.template else None
    return {i.node: i.match for i in template.inputs} if template is not None else {}


def _form(product, slug, data):
    organisation = product.organisation
    target = products.edited(product)
    if slug == INPUTS:
        entries = products.inputs(target)
        makers = _makers(product, entries)
        template = template_catalogue.get(product.template) if product.template else None
        matches = {}
        if template is not None:
            matches = {e.node_id: getattr(template.input(e.node_id), "match", None) for e in entries}
        return InputsForm(
            data,
            organisation=organisation,
            slots=input_slots(target),
            makers=makers,
            make_first=False,
            matches=matches,
            run_mode=product.run_mode,
            own_origin=product.engine_type,
            initial=inputs_initial(entries, makers),
        )
    if slug == SCHEDULE:
        schedule = schedule_form(product.run_mode, target.graph)
        return schedule(data, initial=schedule.initial_from(target.arguments))
    if slug == OUTPUTS:
        initial = {"name": product.name, "slug": product.slug, "catalog": products.output_catalog(product)}
        return OutputsForm(data, organisation=organisation, product=product, initial=initial)
    return None


def _makers(product, entries) -> dict:
    """For each input answered with a product: the name of the one making it, and the products it may be changed
    to — the organisation's made from the same template that a step can read. Those are the inputs its template
    has another product make, and those whose collection is not made yet; any other reads a dataset, whoever
    makes it."""
    template = template_catalogue.get(product.template) if product.template else None
    makers = {}
    for entry in entries:
        maker = entry.maker
        if maker is None or maker.organisation_id != product.organisation_id or products.read_refusal(maker):
            continue
        slot = template.input(entry.node_id) if template is not None else None
        if entry.collection is not None and not (slot is not None and slot.made_by):
            continue
        found = [maker]
        if maker.template:
            others = rows_of(product.organisation, DerivedProduct.objects.filter(template=maker.template))
            others = others.exclude(pk=product.pk).order_by("name")
            found = [other for other in others if not products.read_refusal(other)]
        makers[entry.node_id] = (maker.name, found)
    return makers


def _save(product, slug, form) -> None:
    target = products.edited(product)
    if slug == INPUTS:
        graph = target.graph
        for node_id, variable in form.variables().items():
            graph = products.read_variable(graph, node_id, product.organisation, variable)
        for node_id, maker in form.products().items():
            graph = products.read_product(graph, node_id, product.organisation, maker)
        products.edit(product, graph=graph)
    elif slug == SCHEDULE:
        products.edit(product, arguments={**(target.arguments or {}), **form.arguments()})
    elif slug == OUTPUTS:
        product.name = form.cleaned_data["name"]
        fields = ["name", "modified"]
        if not form.fixed:
            product.slug = form.cleaned_data["slug"]
            product.output_catalog = form.cleaned_data["catalog"]
            fields += ["slug", "output_catalog"]
        product.save(update_fields=fields)


def editing(request, product) -> builder.Editing:
    """The product's workflow as its Steps page changes it: its draft, once it is published."""
    target = products.edited(product)

    def save(graph, arguments, variants=None):
        with transaction.atomic():
            products.edit(product, graph=graph, arguments=arguments, variants=variants)

    def inputs_of(graph, arguments):
        shown = copy.copy(target)
        shown.variants = found.variants
        shown.graph, shown.arguments = graph, arguments
        return products.inputs(shown)

    found = builder.Editing(
        organisation=product.organisation,
        graph=target.graph,
        arguments=target.arguments or {},
        variants=target.variants or {},
        run_mode=product.run_mode,
        inputs_of=inputs_of,
        save=save,
        page_url=step_url(product, STEPS),
        add_url=reverse("products_steps_add", args=[product.pk]),
        editable=may(request.user, "change"),
        may_view_json=may(request.user, "view_json"),
        may_change_variables=variable_settings.may_change(request.user),
        own_origin=product.engine_type,
        matches=_template_matches(product),
    )
    return found


def _context(request, product, current, **extra) -> dict:
    context = shell_context(
        request,
        product,
        SETTINGS,
        trail=[{"url": None, "label": _("Settings — %s") % current.label}],
        title=str(current.label),
    )
    context.update(
        {
            "settings_steps": [
                {"label": s.label, "url": step_url(product, s.slug), "active": s.slug == current.slug}
                for s in STEP_LIST
            ],
            "step": current,
            "editable": may(request.user, "change"),
            "live": product.published_digest != "",
            "has_draft": products.has_draft(product),
            **extra,
        }
    )
    return context


def _steps(request, product, current):
    """Settings › Steps: the step list (ADR 0066 §24), as the wizard's."""
    found = editing(request, product)
    form = None
    if request.method == "POST":
        answer = builder.post(request, found)
        if not isinstance(answer, builder.StepsForm):
            return answer
        form = answer
    context = _context(request, product, current, **builder.page_context(found, form))
    if may(request.user, "change"):
        context["preview_url"] = reverse("products_preview", args=[product.pk])
    return render(request, "georivaprocessing/products/settings.html", context)


def add_step(request, pk):
    """Settings › Steps › Add a step: the palette, for one place in the list."""
    product = get_product(request, pk)
    found = editing(request, product)
    if request.method == "POST":
        return builder.add(request, found)
    if not found.editable:
        raise PermissionDenied
    offered = builder.add_context(request, found)
    if offered is None:
        return redirect(step_url(product, STEPS))
    current = next(s for s in STEP_LIST if s.slug == STEPS)
    context = _context(request, product, current, **offered, back_url=step_url(product, STEPS))
    context["breadcrumbs_items"][-1:] = [
        {"url": step_url(product, STEPS), "label": _("Settings — %s") % current.label},
        {"url": None, "label": _("Add a step")},
    ]
    return render(request, "georivaprocessing/products/add_step.html", context)


def step(request, pk, slug):
    product = get_product(request, pk)
    current = next((s for s in STEP_LIST if s.slug == slug), None)
    if current is None:
        raise Http404
    editable = may(request.user, "change")
    if request.method == "POST" and not editable:
        raise PermissionDenied
    if slug == STEPS:
        return _steps(request, product, current)

    form = _form(product, slug, request.POST if request.method == "POST" else None)
    if form is not None and not editable:
        for field in form.fields.values():
            field.disabled = True
    if request.method == "POST" and form is not None and form.is_valid():
        try:
            with transaction.atomic():
                _save(product, slug, form)
        except ValueError as e:
            form.add_error(None, str(e))
        else:
            messages.success(request, _("%(step)s of %(name)s saved.") % {"step": current.label, "name": product.name})
            return redirect(step_url(product, slug))

    context = _context(request, product, current, form=form)
    if slug == OUTPUTS:
        context["output_collections"] = list(products.output_collections(product))
    if slug == SCHEDULE:
        arriving = products.arrival_collection(product)[0]
        context["schedule_note"] = run_modes.run_mode(product).settings_note(arriving.name if arriving else None)
    return render(request, "georivaprocessing/products/settings.html", context)
