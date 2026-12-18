"""The product wizard: a derived product from a template, step by step (ADR 0066 §21).

Template → Inputs → Steps → When it runs → Outputs → Publish. The template's
workflow is shown, not changed (the editable step list is later work); the user
chooses the data it reads, its arguments and where its output goes. Nothing is
created until the last step, which creates the product — as a draft, or
published and running — together or not at all. Every question here has a place
on the product's Settings (``settings.py``), asked with the same form.

What was answered is kept in the session until then, so Back and reloading
lose nothing.

**A template needing another product** (ADR 0066 §22): an input another product
makes (an anomaly's normal) is answered with one of the organisation's products made
from that template, or with making one first. Then the wizard sets the started one
aside and walks through the needed template — its inputs filled with the data
already chosen that it fits — and, once that product is created on its own last
step, comes back to the started one with it wired in. Each product is created on a
last step the user saw.
"""

from django.contrib import messages
from django.core.exceptions import PermissionDenied, ValidationError
from django.db import transaction
from django.http import Http404
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils.text import slugify
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy

from georiva.core.models import Catalog
from georiva.organisations.access import require_active_org
from georiva.processing import products
from georiva.processing.models import DerivedProduct
from georiva.processing.workflows.templates import template_catalogue

from .forms import InputsForm, OutputsForm, RangeForm, StepArgumentsForm, readable_variables, schedule_form
from .forms import variable_label as _variable_label
from .product_page import ICON, may, require
from .steps import step_cards

_SESSION_KEY = "georiva_product_wizard"

TEMPLATE, INPUTS, STEPS, SCHEDULE, OUTPUTS, PUBLISH = "template", "inputs", "steps", "schedule", "outputs", "publish"

#: The steps, in order, with the pill each shows.
STEP_LABELS = {
    TEMPLATE: gettext_lazy("Template"),
    INPUTS: gettext_lazy("Inputs"),
    STEPS: gettext_lazy("Steps"),
    SCHEDULE: gettext_lazy("When it runs"),
    OUTPUTS: gettext_lazy("Outputs"),
    PUBLISH: gettext_lazy("Publish"),
}
ORDER = list(STEP_LABELS)


def _state(request) -> dict:
    return request.session.get(_SESSION_KEY) or {}


def _save_state(request, **changes) -> None:
    request.session[_SESSION_KEY] = {**_state(request), **changes}


def _template(state):
    return template_catalogue.get(state.get("template") or "")


def _missing(state) -> str | None:
    """The first step not yet answered, or None when every one is."""
    if _template(state) is None:
        return TEMPLATE
    if not state.get("inputs") and not state.get("products"):
        return INPUTS
    if "arguments" not in state:
        return SCHEDULE
    if not state.get("name"):
        return OUTPUTS
    return None


def _step_url(step) -> str:
    return reverse("products_new") if step == TEMPLATE else reverse("products_wizard", args=[step])


def _per_arrival(template) -> bool:
    return template is not None and template.run_mode == DerivedProduct.RunMode.PER_ARRIVAL


def _chrome(step, template=None, state=None) -> dict:
    label = STEP_LABELS[step]
    title = _("New derived product — %s") % label
    parent = _template((state or {}).get("parent") or {})
    return {
        "breadcrumbs_items": [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("products_list"), "label": _("Derived products")},
            {"url": None, "label": title},
        ],
        "header_title": title,
        "header_icon": ICON,
        "step": ORDER.index(step) + 1,
        "step_labels": list(STEP_LABELS.values()),
        "back_url": _step_url(ORDER[ORDER.index(step) - 1]) if step != TEMPLATE else reverse("products_list"),
        "template": template,
        # Made first, for the product this one is needed by.
        "needed_by": parent,
        "per_arrival": _per_arrival(template),
    }


def _variables(organisation, state) -> dict:
    """The chosen Variable of each input, by its step's id; one no longer readable is left out."""
    readable = {v.pk: v for v in readable_variables(organisation).filter(pk__in=(state.get("inputs") or {}).values())}
    return {node: readable[pk] for node, pk in (state.get("inputs") or {}).items() if pk in readable}


def _products(organisation, state) -> dict:
    """The chosen product of each input another product makes, by its step's id."""
    chosen = (state.get("products") or {}).items()
    found = {p.pk: p for p in DerivedProduct.objects.filter(organisation=organisation, pk__in=[pk for _, pk in chosen])}
    return {node: found[pk] for node, pk in chosen if pk in found}


def _slots(template):
    return [(i.node, i.label, i.help) for i in template.inputs]


def _makers(organisation, template) -> dict:
    """For each input another product makes: the name of what makes it, and the organisation's such products."""
    makers = {}
    for slot in template.inputs:
        if not slot.made_by:
            continue
        needed = template_catalogue.get(slot.made_by)
        found = DerivedProduct.objects.filter(organisation=organisation, template=slot.made_by).order_by("name")
        makers[slot.node] = (needed.name if needed else slot.made_by, list(found))
    return makers


def _inputs_initial(state) -> dict:
    initial = dict(state.get("inputs") or {})
    initial.update({node: f"product:{pk}" for node, pk in (state.get("products") or {}).items()})
    return initial


def _chosen(organisation, state) -> dict:
    """What each input reads: a Variable, or the product making it, by its step's id."""
    return {**_variables(organisation, state), **_products(organisation, state)}


def _workflow(template, organisation, state) -> tuple[dict, dict, list]:
    """``(graph, arguments, inputs)`` of the product as it would be made: the template's workflow with
    its inputs (a dataset, or what a product makes), its steps' arguments, any running total undone, and
    the arguments chosen so far."""
    graph = template.graph()
    variables = template.filled(_variables(organisation, state))
    made = template.filled(_products(organisation, state))
    for node, variable in variables.items():
        graph = products.read_variable(graph, node, organisation, variable)
    for node, product in made.items():
        graph = products.read_product(graph, node, organisation, product)
    arguments = {**template.arguments, **(state.get("step_arguments") or {}), **(state.get("arguments") or {})}
    for node in state.get("undo") or []:
        if node in variables:
            graph, arguments = products.undo_running_total(graph, arguments, node)
    inputs = [
        products.ProductInput(node, template.input(node).label, {}, variable.collection, variable)
        for node, variable in variables.items()
    ]
    inputs += [products.ProductInput(node, template.input(node).label, {}, maker=p) for node, p in made.items()]
    return graph, arguments, inputs


def _preview(template, organisation, state):
    """The template's steps as the product would have them: its inputs and arguments filled."""
    graph, arguments, inputs = _workflow(template, organisation, state)
    return step_cards(graph, arguments, inputs)


def _make_first(request, organisation, template, node, form) -> None:
    """Set the started product aside and start the template input ``node`` needs, its inputs filled with
    the data already chosen that they fit."""
    from georiva.processing.suggestions import fitting

    needed = template_catalogue.get(template.input(node).made_by)
    if needed is None:
        raise Http404
    parent = {
        **_state(request),
        "inputs": {n: v.pk for n, v in form.variables().items()},
        "products": {n: p.pk for n, p in form.products().items()},
        "waiting": node,
    }
    preset = {}
    for slot in needed.inputs:
        found = next((v for v in form.variables().values() if fitting(slot, v)), None)
        if found is not None:
            preset[slot.node] = found.pk
    request.session[_SESSION_KEY] = {"template": needed.id, "inputs": preset, "parent": parent}


def new(request):
    """The first step: which template to start from.

    A suggestion (ADR 0066 §22) opens it with ``template``, ``input`` and ``variable``: the
    template is chosen, that input reads the Variable, and the wizard goes on to its Inputs.
    """
    require(request, "add")
    organisation = require_active_org(request)
    suggested = template_catalogue.get(request.GET.get("template", ""))
    if request.method == "GET" and suggested is not None:
        state = {"template": suggested.id}
        variable = request.GET.get("variable", "")
        slot = suggested.input(request.GET.get("input", ""))
        if slot is not None and variable.isdigit():
            if readable_variables(organisation).filter(pk=int(variable)).exists():
                state["inputs"] = {slot.node: int(variable)}
        request.session[_SESSION_KEY] = state
        return redirect(_step_url(INPUTS))
    if request.method == "POST":
        template = template_catalogue.get(request.POST.get("template", ""))
        if template is not None:
            request.session[_SESSION_KEY] = {"template": template.id}
            return redirect(_step_url(INPUTS))
        messages.error(request, _("Choose a template to start from."))
    return render(
        request,
        "georivaprocessing/products/wizard/template.html",
        {**_chrome(TEMPLATE), "templates": template_catalogue.all(), "chosen": _state(request).get("template")},
    )


def step(request, step):
    require(request, "add")
    organisation = require_active_org(request)
    if step not in ORDER or step == TEMPLATE:
        raise Http404
    state = _state(request)
    missing = _missing(state)
    if missing is not None and ORDER.index(missing) < ORDER.index(step):
        return redirect(_step_url(missing))
    template = _template(state)
    data = request.POST if request.method == "POST" else None
    context = _chrome(step, template, state)
    next_url = _step_url(ORDER[ORDER.index(step) + 1]) if step != PUBLISH else None

    if step == INPUTS:
        form = InputsForm(
            data,
            organisation=organisation,
            slots=_slots(template),
            makers=_makers(organisation, template),
            initial=_inputs_initial(state),
        )
        if data is not None and form.is_valid():
            first = form.to_make_first()
            if first is not None:
                _make_first(request, organisation, template, first, form)
                return redirect(_step_url(INPUTS))
            _save_state(
                request,
                inputs={node: v.pk for node, v in form.variables().items()},
                products={node: p.pk for node, p in form.products().items()},
            )
            return redirect(next_url)
        context["form"] = form
    elif step == STEPS:
        graph, arguments, inputs = _workflow(template, organisation, state)
        if data is not None and data.get("action") == "undo":
            # Suggested for a running total (ADR 0066 §24): the step is added, and shown.
            node = data.get("node", "")
            if node in {entry.node_id for entry in products.running_totals(graph, inputs)}:
                _save_state(request, undo=[*(state.get("undo") or []), node])
            return redirect(_step_url(STEPS))
        form = StepArgumentsForm(data, graph=graph, arguments=arguments, variants=template.variants)
        if data is not None and form.is_valid():
            _save_state(request, step_arguments=form.arguments())
            return redirect(next_url)
        context.update(
            {
                "form": form,
                "steps": step_cards(graph, arguments, inputs),
                "running_totals": products.running_totals(graph, inputs),
            }
        )
    elif step == SCHEDULE and _per_arrival(template):
        # Nothing to ask: it runs for each period of its arriving input, as it arrives.
        if data is not None:
            _save_state(request, arguments={})
            return redirect(next_url)
        context["arriving"] = _arriving(template, organisation, state)
    elif step == SCHEDULE:
        arguments = {**template.arguments, **(state.get("arguments") or {})}
        schedule = schedule_form(template.run_mode)
        form = schedule(data, initial=schedule.initial_from(arguments))
        if data is not None and form.is_valid():
            _save_state(request, arguments=form.arguments())
            return redirect(next_url)
        context["form"] = form
    elif step == OUTPUTS:
        form = OutputsForm(data, organisation=organisation, initial=_output_initial(organisation, template, state))
        if data is not None and form.is_valid():
            _save_state(
                request,
                name=form.cleaned_data["name"],
                slug=form.cleaned_data["slug"],
                catalog=form.cleaned_data["catalog"].pk,
            )
            return redirect(next_url)
        context["form"] = form
    else:
        return _publish(request, organisation, template, state, context)
    return render(request, f"georivaprocessing/products/wizard/{step}.html", context)


def _arriving(template, organisation, state):
    """The Variable whose periods a per-arrival template's product runs for, once chosen."""
    graph = template.graph()
    found = products._period_loads(graph)
    return _variables(organisation, state).get(found[0]) if len(found) == 1 else None


def _output_initial(organisation, template, state) -> dict:
    if state.get("name"):
        return {"name": state["name"], "slug": state["slug"], "catalog": state.get("catalog")}
    variables = _variables(organisation, state)
    first = variables.get(template.inputs[0].node) if template.inputs else None
    name = f"{template.name}: {first.collection.name}" if first else template.name
    own = first is not None and first.collection.catalog.organisation_id == organisation.pk
    catalog = first.collection.catalog if own else None
    slug = template.display.get("slug") or slugify(name)[:100]
    return {"name": name, "slug": slug, "catalog": catalog.pk if catalog else None}


def _publish(request, organisation, template, state, context):
    """The last step: what will be created, created as a draft or published, together or not at all."""
    may_publish = may(request.user, "publish")
    catalog = Catalog.objects.filter(organisation=organisation, pk=state.get("catalog")).first()
    chosen = _chosen(organisation, state)
    errors = []
    if request.method == "POST":
        publishing = request.POST.get("action") == "publish"
        if publishing and not may_publish:
            raise PermissionDenied
        try:
            with transaction.atomic():
                product = products.from_template(
                    template,
                    organisation=organisation,
                    name=state["name"],
                    slug=state["slug"],
                    inputs=chosen,
                    arguments={**(state.get("step_arguments") or {}), **(state.get("arguments") or {})},
                    output_catalog=catalog,
                )
                for node in state.get("undo") or []:
                    if node in chosen:
                        graph, arguments = products.undo_running_total(product.graph, product.arguments, node)
                        products.edit(product, graph=graph, arguments=arguments)
                if publishing:
                    products.publish(product)
        except (ValidationError, ValueError) as e:
            errors = getattr(e, "messages", [str(e)])
        else:
            request.session.pop(_SESSION_KEY, None)
            if publishing:
                # After the commit, so the units' tasks find the product.
                products.run(product, reason="initial")
                messages.success(request, _("%(name)s is published and running.") % {"name": product.name})
            else:
                messages.success(request, _("%(name)s is saved as a draft.") % {"name": product.name})
            parent = state.get("parent")
            if parent:
                # Back to the product it was made for, wired in.
                waiting = parent.pop("waiting")
                parent["products"] = {**(parent.get("products") or {}), waiting: product.pk}
                request.session[_SESSION_KEY] = parent
                return redirect(_step_url(STEPS))
            return redirect("products_page", product.pk)

    context.update(
        {
            "errors": errors,
            "may_publish": may_publish,
            "name": state.get("name"),
            "slug": state.get("slug"),
            "catalog": catalog,
            "inputs": [(template.input(node).label, _input_text(c, organisation)) for node, c in chosen.items()],
            "range": RangeForm.initial_from(state.get("arguments") or {}),
            "per_run": template.run_mode == "per_run",
            "days": (state.get("arguments") or {}).get("days"),
        }
    )
    return render(request, "georivaprocessing/products/wizard/publish.html", context)


def _input_text(chosen, organisation) -> str:
    if isinstance(chosen, DerivedProduct):
        return _("What %(product)s makes") % {"product": chosen.name}
    return _variable_label(chosen, organisation)
