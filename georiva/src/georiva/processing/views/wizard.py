"""The product wizard: a derived product from a template, step by step (ADR 0066 §21).

Template → Inputs → Steps → When it runs → Outputs → Preview → Publish. A product
starts from a template's steps, or from an empty list and a run mode; on Steps the
list is built (``builder.py``): steps added, removed and moved, and the values each
takes. The user chooses the data it reads, its arguments and where its output goes.
Every question here has place on the product's Settings (``settings.py``), asked
with the same form.

Once its outputs are named the product is saved as a **draft** of the organisation
(the session keeps which, ``draft``), so it can be previewed (ADR 0066 §25): on the
Preview step, and from each step card once there is one. Each later step changes
that draft to the answers as they stand. The last step publishes it as its Publish
page does (``publishing.py``: the units counted, more than a hundred confirmed), or
keeps it as a draft; Discard deletes it.

Once the steps are changed, the workflow as built is kept in the session
(``graph``), and the template's is not read again: a dataset chosen on Inputs
after that is written into it.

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

import copy

from django.contrib import messages
from django.core.exceptions import PermissionDenied, ValidationError
from django.db import IntegrityError, transaction
from django.http import Http404
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils.text import slugify
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy
from wagtail.permission_policies import ModelPermissionPolicy

from georiva.core.boundaries import clipping_of
from georiva.core.models import Catalog
from georiva.core.views.variable_settings import variable_settings
from georiva.organisations.access import require_active_org
from georiva.organisations.ownership import rows_of, scope_rows
from georiva.processing import products
from georiva.processing.models import DerivedProduct
from georiva.processing.products import run_modes
from georiva.processing.workflows import load
from georiva.processing.workflows import run as workflow
from georiva.processing.workflows.templates import ProductTemplate, template_catalogue

from . import builder, publishing
from .forms import (
    InputsForm,
    OutputsForm,
    asks_lookback,
    free_slug,
    inputs_initial,
    makers_offered,
    name_taken,
    readable_variables,
    schedule_form,
)
from .forms import variable_label as _variable_label
from .preview import preview_context
from .product_page import ICON, may, require

_SESSION_KEY = "georiva_product_wizard"

TEMPLATE, INPUTS, STEPS, SCHEDULE, OUTPUTS, PREVIEW, PUBLISH = (
    "template",
    "inputs",
    "steps",
    "schedule",
    "outputs",
    "preview",
    "publish",
)

#: The steps, in order, with the pill each shows.
STEP_LABELS = {
    TEMPLATE: gettext_lazy("Template"),
    INPUTS: gettext_lazy("Inputs"),
    STEPS: gettext_lazy("Steps"),
    SCHEDULE: gettext_lazy("When it runs"),
    OUTPUTS: gettext_lazy("Outputs"),
    PREVIEW: gettext_lazy("Preview"),
    PUBLISH: gettext_lazy("Publish"),
}
ORDER = list(STEP_LABELS)


def _state(request) -> dict:
    return request.session.get(_SESSION_KEY) or {}


def _save_state(request, **changes) -> None:
    request.session[_SESSION_KEY] = {**_state(request), **changes}


#: The run modes a product started from an empty list may have, in words.
RUN_MODES = [(rules.name, rules.label) for rules in run_modes.every()]


def blank_template(run_mode) -> ProductTemplate:
    """What a product started from an empty list is made from: no steps, no inputs, one run mode."""
    return ProductTemplate(
        id="",
        name=str(gettext_lazy("Your own steps")),
        summary="",
        workflow={"process_graph": {}},
        run_mode=run_mode,
    )


def _template(state):
    if state.get("blank") in DerivedProduct.RunMode.values:
        return blank_template(state["blank"])
    return template_catalogue.get(state.get("template") or "")


def _missing(state) -> str | None:
    """The first step not yet answered, or None when every one is."""
    template = _template(state)
    if template is None:
        return TEMPLATE
    if template.inputs and "graph" not in state and not state.get("inputs") and not state.get("products"):
        return INPUTS
    if "arguments" not in state:
        return SCHEDULE
    if not state.get("name"):
        return OUTPUTS
    return None


def _step_url(step) -> str:
    return reverse("products_new") if step == TEMPLATE else reverse("products_wizard", args=[step])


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
    }


def _variables(organisation, state) -> dict:
    """The chosen Variable of each input, by its step's id; one no longer readable is left out."""
    readable = {v.pk: v for v in readable_variables(organisation).filter(pk__in=(state.get("inputs") or {}).values())}
    return {node: readable[pk] for node, pk in (state.get("inputs") or {}).items() if pk in readable}


def _products(organisation, state) -> dict:
    """The chosen product of each input another product makes, by its step's id; one a step can no longer
    read is left out."""
    chosen = (state.get("products") or {}).items()
    found = {p.pk: p for p in rows_of(organisation, DerivedProduct.objects.filter(pk__in=[pk for _, pk in chosen]))}
    readable = {pk for pk, product in found.items() if not products.read_refusal(product)}
    return {node: found[pk] for node, pk in chosen if pk in readable}


def _slots(template, graph=None):
    """``(node_id, label, help)`` of each dataset asked on Inputs: the template's inputs; once its steps are
    changed, each load of the workflow as built, under its template's label when it has one."""
    if graph is None:
        return [(i.node, i.label, i.help) for i in template.inputs]
    found = []
    loads = [n for n, node in workflow.nodes(graph).items() if node.get("process_id") == "load_collection"]
    for i, node in enumerate(loads, 1):
        given = template.input(node)
        if given is not None and given.node != node and given.node in loads:
            continue  # Filled with its input's dataset.
        if given is not None:
            found.append((node, given.label, given.help))
        else:
            description = workflow.nodes(graph)[node].get("description")
            found.append((node, description or _("Dataset %(n)s") % {"n": i}, ""))
    return found


def _input_makers(template) -> dict:
    """``{step: (name, template)}`` for each step another product's output is read by: what makes it."""
    asked = {}
    for slot in template.inputs:
        if slot.made_by:
            needed = template_catalogue.get(slot.made_by)
            asked |= {node: (needed.name if needed else slot.made_by, slot.made_by) for node in slot.nodes}
    return asked


def _inputs_initial(state) -> dict:
    initial = dict(state.get("inputs") or {})
    initial.update({node: f"product:{pk}" for node, pk in (state.get("products") or {}).items()})
    return initial


def _chosen(organisation, state) -> dict:
    """What each input reads: a Variable, or the product making it, by its step's id."""
    return {**_variables(organisation, state), **_products(organisation, state)}


def _read_inputs(graph, template, organisation, variables, made) -> tuple[dict, dict]:
    """``(graph, arguments)``: ``graph`` with each chosen dataset read where it is asked — a Variable, or what
    a product makes — by the steps still in it. A Variable that is a running total since the run's start is
    read undone, and ``arguments`` are what that asks (ADR 0066 §24)."""
    held = workflow.nodes(graph)
    read = {node: variable for node, variable in template.filled(variables).items() if node in held}
    for node, variable in read.items():
        graph = products.read_variable(graph, node, organisation, variable)
    for node, product in template.filled(made).items():
        if node in held:
            graph = products.read_product(graph, node, organisation, product)
    return products.undo_running_totals(graph, read)


def _answered(template, organisation, state, variables, made) -> dict:
    """What the session keeps once Inputs is answered with ``variables`` and the products ``made``: the answers,
    what the data chosen decides — sized by its grid, and what its kind of data asks (ADR 0066 §22) — and the
    workflow as built, reading them. A value decided by the data chosen before is decided again, unless the
    user changed it on Steps."""
    changes = {
        "inputs": {node: variable.pk for node, variable in variables.items()},
        "products": {node: product.pk for node, product in made.items()},
    }
    written = dict(state.get("step_arguments") or {})
    if template.inputs:
        first = variables.get(template.inputs[0].node)
        _graph, undone = _read_inputs(template.graph(), template, organisation, variables, made)
        changes["sized"] = {**products.input_arguments(template, first), **undone}
        before = {**template.arguments, **(state.get("sized") or {})}
        for name in {*(state.get("sized") or {}), *changes["sized"]}:
            if name in written and name in before and written[name] == before[name]:
                del written[name]
    if "graph" in state:
        graph = copy.deepcopy(state["graph"])
        changes["graph"], undone = _read_inputs(graph, template, organisation, variables, made)
        varied = _variants_of(template, state)
        written.update({name: value for name, value in undone.items() if name not in varied})
    if "step_arguments" in state or written:
        changes["step_arguments"] = written
    return changes


def _variants_of(template, state) -> dict:
    """Which arguments multiply the product's units: as set on Steps, else as its template has them."""
    return dict(state["variants"]) if "variants" in state else dict(template.variants or {})


def _inputs_of(organisation, template, variants=None):
    """What each load of a workflow reads, for the steps' cards and their checks."""

    def inputs_of(graph, arguments):
        shown = DerivedProduct(
            organisation=organisation,
            graph=graph,
            arguments=arguments,
            variants=template.variants if variants is None else variants,
        )
        found = products.inputs(shown)
        for entry in found:
            given = template.input(entry.node_id)
            if given is not None:
                entry.description = given.label
        return found

    return inputs_of


def _workflow(template, organisation, state) -> tuple[dict, dict, list]:
    """``(graph, arguments, inputs)`` of the product as it would be made: the workflow as built, or the
    template's with its inputs (a dataset, or what a product makes) read, and the arguments chosen so far."""
    if "graph" in state:
        graph = copy.deepcopy(state["graph"])
    else:
        graph, _undone = _read_inputs(
            template.graph(), template, organisation, _variables(organisation, state), _products(organisation, state)
        )
    arguments = {
        **template.arguments,
        **(state.get("sized") or {}),
        **(state.get("step_arguments") or {}),
        **(state.get("arguments") or {}),
    }
    return graph, arguments, _inputs_of(organisation, template, _variants_of(template, state))(graph, arguments)


def _editing(request, template, organisation, state) -> builder.Editing:
    """The wizard's Steps page: the workflow being built, kept in the session."""
    graph, arguments, _inputs = _workflow(template, organisation, state)

    variants = _variants_of(template, state)

    def save(graph, arguments, variants=None):
        changes = {"graph": graph, "step_arguments": arguments}
        if variants is not None:
            changes["variants"] = variants
        _save_state(request, **changes)

    return builder.Editing(
        organisation=organisation,
        graph=graph,
        arguments=arguments,
        variants=variants,
        run_mode=template.run_mode,
        inputs_of=_inputs_of(organisation, template, variants),
        save=save,
        page_url=_step_url(STEPS),
        add_url=reverse("products_wizard_steps_add"),
        may_view_json=may(request.user, "view_json"),
        may_change_variables=variable_settings.may_change(request.user),
        matches={i.node: i.match for i in template.inputs},
        level_styles=state.get("level_styles") or {},
        save_level_styles=lambda styles: _save_state(
            request, level_styles={**(state.get("level_styles") or {}), **styles}
        ),
    )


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
    With ``fitting``, its inputs offer only the data that fits them, that of the collections
    ``scope`` names (pks, comma separated) first.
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
        if request.GET.get("fitting"):
            state["fitting"] = True
            scope = [int(pk) for pk in request.GET.get("scope", "").split(",") if pk.isdigit()]
            if scope:
                state["scope"] = scope
        request.session[_SESSION_KEY] = state
        return redirect(_step_url(INPUTS))
    if request.method == "POST":
        template = template_catalogue.get(request.POST.get("template", ""))
        if template is not None:
            request.session[_SESSION_KEY] = {"template": template.id}
            return redirect(_step_url(INPUTS))
        run_mode = request.POST.get("blank", "")
        if run_mode in DerivedProduct.RunMode.values:
            # From an empty list: its datasets are chosen in its steps.
            request.session[_SESSION_KEY] = {"blank": run_mode}
            return redirect(_step_url(STEPS))
        messages.error(request, _("Choose a template to start from, or start from an empty list."))
    state = _state(request)
    return render(
        request,
        "georivaprocessing/products/wizard/template.html",
        {
            **_chrome(TEMPLATE),
            "templates": template_catalogue.all(),
            "chosen": state.get("template"),
            "run_modes": RUN_MODES,
            "blank": state.get("blank") or DerivedProduct.RunMode.FIXED,
            "started_blank": bool(state.get("blank")),
        },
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
        built = state.get("graph") if "graph" in state else (template.graph() if not template.inputs else None)
        draft = _draft(request, state)
        makers = makers_offered(organisation, _input_makers(template), but=draft)
        form = InputsForm(
            data,
            organisation=organisation,
            slots=_slots(template, built),
            makers=makers,
            matches={i.node: i.match for i in template.inputs},
            run_mode=template.run_mode,
            own_origin=draft.engine_type if draft is not None else "",
            only_fitting=bool(state.get("fitting")),
            scope=state.get("scope") or (),
            initial=_inputs_initial(state) if built is None else _built_initial(template, organisation, state, makers),
        )
        if data is not None and form.is_valid():
            first = form.to_make_first()
            if first is not None:
                _make_first(request, organisation, template, first, form)
                return redirect(_step_url(INPUTS))
            _save_state(request, **_answered(template, organisation, state, form.variables(), form.products()))
            return redirect(next_url)
        context["form"] = form
    elif step == STEPS:
        editing = _editing(request, template, organisation, state)
        form = None
        if data is not None:
            answer = builder.post(request, editing, next_url=next_url)
            if not isinstance(answer, builder.StepsForm):
                return answer
            form = answer
        context.update(builder.page_context(editing, form))
        if state.get("name"):
            # Its outputs are named: it can be saved as a draft, and each step previewed.
            context["preview_url"] = _step_url(PREVIEW)
    elif step == SCHEDULE:
        graph, arguments, _inputs = _workflow(template, organisation, state)
        schedule = schedule_form(template.run_mode, graph)
        form = schedule(data, initial=schedule.initial_from(arguments))
        rules = run_modes.rules(template.run_mode)
        arriving = _arriving(template, organisation, state) if rules.reads_arrivals else None
        context["intro"] = rules.schedule_intro(arriving.collection.name if arriving else None)
        if data is not None and form.is_valid():
            _save_state(request, arguments=form.arguments())
            return redirect(next_url)
        context["form"] = form
    elif step == OUTPUTS:
        form = OutputsForm(
            data,
            organisation=organisation,
            product=_draft(request, state),
            initial=_output_initial(organisation, template, state),
            may_create_catalog=may_add_catalog(request.user),
        )
        if data is not None and form.is_valid():
            try:
                # A new catalog is kept only with the draft it was made for.
                with transaction.atomic():
                    chosen = form.output_catalog
                    made = state.get("made_catalog")
                    if form.cleaned_data["catalog"] is None:
                        made = chosen.pk
                    _save_state(
                        request,
                        name=form.cleaned_data["name"],
                        slug=form.cleaned_data["slug"],
                        catalog=chosen.pk,
                        made_catalog=made,
                    )
                    _save_draft(request, organisation, template)
                    _drop_made_catalog(organisation, state, but=chosen)
            except DraftRefused as e:
                request.session[_SESSION_KEY] = state
                form.add_error(None, str(e))
            else:
                return redirect(next_url)
        context["form"] = form
    elif step == PREVIEW:
        return _preview(request, organisation, template, context)
    else:
        return _publish(request, organisation, template, state, context)
    return render(request, f"georivaprocessing/products/wizard/{step}.html", context)


def add_step(request):
    """Steps › Add a step: the palette, for one place in the list being built."""
    require(request, "add")
    organisation = require_active_org(request)
    state = _state(request)
    missing = _missing(state)
    if missing is not None and ORDER.index(missing) < ORDER.index(STEPS):
        return redirect(_step_url(missing))
    template = _template(state)
    editing = _editing(request, template, organisation, state)
    if request.method == "POST":
        return builder.add(request, editing)
    offered = builder.add_context(request, editing)
    if offered is None:
        return redirect(_step_url(STEPS))
    context = {**_chrome(STEPS, template, state), **offered, "back_url": _step_url(STEPS)}
    return render(request, "georivaprocessing/products/wizard/add_step.html", context)


def _built_initial(template, organisation, state, makers) -> dict:
    """What each load of the workflow as built reads, as Inputs' answers."""
    _graph, _arguments, inputs = _workflow(template, organisation, state)
    return inputs_initial(inputs, makers)


def _arriving(template, organisation, state):
    """The Variable whose periods a per-arrival product runs for, once chosen."""
    graph, _arguments, inputs = _workflow(template, organisation, state)
    found = products.period_loads(graph)
    return next((e.variable for e in inputs if len(found) == 1 and e.node_id == found[0]), None)


def _first_variable(template, organisation, state):
    """The dataset the product is named after: its template's first input's, else its first load's."""
    variables = _variables(organisation, state)
    first = variables.get(template.inputs[0].node) if template.inputs else None
    if first is None:
        _graph, _arguments, inputs = _workflow(template, organisation, state)
        first = next((e.variable for e in inputs if e.variable is not None), None)
    return first


def _output_initial(organisation, template, state) -> dict:
    if state.get("name"):
        return {"name": state["name"], "slug": state["slug"], "catalog": state.get("catalog")}
    first = _first_variable(template, organisation, state)
    name = f"{template.name}: {first.collection.name}" if first else template.name
    own = first is not None and first.collection.catalog.organisation_id == organisation.pk
    catalog = first.collection.catalog if own else None
    slug = free_slug(organisation, catalog, template.display.get("slug") or slugify(name)[:100])
    return {"name": _free_name(organisation, name), "slug": slug, "catalog": catalog.pk if catalog else None}


def _free_name(organisation, name: str) -> str:
    """``name``, or ``name (2)``, ``name (3)``…: the first no other product of ``organisation`` has."""
    if not name_taken(organisation, name):
        return name
    n = 2
    while name_taken(organisation, f"{name} ({n})"):
        n += 1
    return f"{name} ({n})"


def may_add_catalog(user) -> bool:
    return ModelPermissionPolicy(Catalog).user_has_permission(user, "add")


class DraftRefused(ValueError):
    """The answers so far make no product, in words; ``step`` is where to answer again."""

    def __init__(self, message, step=OUTPUTS):
        super().__init__(message)
        self.step = step


def _draft(request, state):
    """The draft the wizard saved, if it did and it is still a draft of the organisation never published."""
    if not state.get("draft"):
        return None
    return scope_rows(request, DerivedProduct.objects.filter(pk=state["draft"], published_digest="")).first()


def is_being_made(request, product) -> bool:
    """Whether ``product`` is the draft this session's wizard saved, not yet published."""
    draft = _draft(request, _state(request))
    return draft is not None and draft.pk == product.pk


def _save_draft(request, organisation, template):
    """Save the product as the answers stand, as a draft of the organisation — the one saved before, if
    there is one — and keep which in the session. Raises :class:`DraftRefused`, saying why it cannot be."""
    state = _state(request)
    graph, _arguments, inputs = _workflow(template, organisation, state)
    catalog = scope_rows(request, Catalog.objects.filter(pk=state.get("catalog"))).first()
    try:
        with transaction.atomic():
            product = products.from_template(
                template,
                organisation=organisation,
                name=state["name"],
                slug=state["slug"],
                inputs={**_chosen(organisation, state), **{e.node_id: e.variable for e in inputs if e.variable}},
                arguments={
                    **(state.get("sized") or {}),
                    **(state.get("step_arguments") or {}),
                    **(state.get("arguments") or {}),
                },
                output_catalog=catalog,
                graph=graph,
                variants=_variants_of(template, state),
                into=_draft(request, state),
            )
            products.level_styles.save(product, state.get("level_styles") or {})
    except IntegrityError as e:
        raise DraftRefused(_("Another product is already called this.")) from e
    except load.CollectionNotFound as e:
        if any(entry.variable is None and entry.maker is None and not entry.arguments.get("id") for entry in inputs):
            raise DraftRefused(_("A “Load dataset” step has no dataset yet: choose one."), step=STEPS) from e
        raise DraftRefused(str(e), step=STEPS) from e
    except (ValidationError, ValueError) as e:
        raise DraftRefused(" ".join(getattr(e, "messages", [str(e)]))) from e
    _save_state(request, draft=product.pk)
    return product


def _drop_made_catalog(organisation, state, *, but=None) -> None:
    """Delete the catalog the wizard made for its draft, now that the draft goes elsewhere or is gone — unless
    something has been put in it, or is to be, since."""
    catalog = rows_of(organisation, Catalog.objects.filter(pk=state.get("made_catalog"))).first()
    if catalog is None or catalog == but or catalog.collections.exists():
        return
    fed = any(hasattr(catalog, feed) for feed in ("data_feed", "push_feed"))
    if not fed and not DerivedProduct.objects.filter(output_catalog=catalog).exists():
        catalog.delete()


def _discard(request, organisation, state):
    """Delete the draft the wizard saved, and start again: from the product it was needed by, if any."""
    product = _draft(request, state)
    if product is not None:
        try:
            products.delete(product, keep_outputs=False)
        except ValueError as e:
            messages.error(request, str(e))
            return redirect(_step_url(PUBLISH))
    _drop_made_catalog(organisation, state)
    messages.success(request, _("The new product is discarded."))
    parent = state.get("parent")
    if parent:
        parent.pop("waiting", None)
        request.session[_SESSION_KEY] = parent
        return redirect(_step_url(INPUTS))
    request.session.pop(_SESSION_KEY, None)
    return redirect("products_list")


def _finish(request, organisation, state, product):
    """The wizard is done with ``product``: back to the product it was made for, wired in — or asked for again,
    when no step can read what it makes — else to its page."""
    request.session.pop(_SESSION_KEY, None)
    parent = state.get("parent")
    if parent:
        waiting = parent.pop("waiting")
        request.session[_SESSION_KEY] = parent
        if refusal := products.read_refusal(product):
            messages.error(request, refusal)
            return redirect(_step_url(INPUTS))
        made = {**_products(organisation, parent), waiting: product}
        _save_state(
            request,
            **_answered(_template(parent), organisation, parent, _variables(organisation, parent), made),
        )
        return redirect(_step_url(STEPS))
    return redirect("products_page", product.pk)


def _preview(request, organisation, template, context):
    """The Preview step: the draft as the answers stand, previewed up to any of its steps."""
    if request.method == "POST" and request.POST.get("action") == "discard":
        return _discard(request, organisation, _state(request))
    try:
        product = _save_draft(request, organisation, template)
    except DraftRefused as e:
        messages.error(request, str(e))
        return redirect(_step_url(e.step))
    answer = preview_context(request, product, _step_url(PREVIEW))
    if not isinstance(answer, dict):
        return answer
    context.update(answer)
    context.update({"product": product, "next_url": _step_url(PUBLISH)})
    return render(request, "georivaprocessing/products/wizard/preview.html", context)


def _publish(request, organisation, template, state, context):
    """The last step: what will be published, then the draft published and running — as its Publish page
    publishes it — or kept as a draft, or discarded."""
    may_publish = may(request.user, "publish")
    action = request.POST.get("action") if request.method == "POST" else None
    if action == "discard":
        return _discard(request, organisation, state)
    try:
        product = _save_draft(request, organisation, template)
    except DraftRefused as e:
        messages.error(request, str(e))
        return redirect(_step_url(e.step))
    state = _state(request)
    planned = publishing.planned(product)
    if action == "draft":
        messages.success(request, _("%(name)s is saved as a draft.") % {"name": product.name})
        return _finish(request, organisation, state, product)
    if action == "publish":
        if not may_publish:
            raise PermissionDenied
        if publishing.publish(request, planned, reason="initial"):
            messages.success(request, _("%(name)s is published and running.") % {"name": product.name})
            return _finish(request, organisation, state, product)

    graph, arguments, inputs = _workflow(template, organisation, state)
    context.update(
        {
            **planned.context(),
            "may_publish": may_publish,
            "name": product.name,
            "slug": product.slug,
            "catalog": product.output_catalog,
            "clipping": clipping_of(product.output_catalog) if product.output_catalog else "",
            "inputs": [
                (
                    entry.description or _("Dataset %(n)s") % {"n": i},
                    _input_text(entry.variable or entry.maker, organisation),
                )
                for i, entry in enumerate(products.distinct_inputs(inputs), 1)
                if entry.variable is not None or entry.maker is not None
            ],
            "when": run_modes.rules(template.run_mode).when_planned(state.get("arguments") or {}),
            "lookback": arguments.get(products.LOOKBACK) if asks_lookback(template.run_mode, graph) else None,
        }
    )
    return render(request, "georivaprocessing/products/wizard/publish.html", context)


def _input_text(chosen, organisation) -> str:
    if isinstance(chosen, DerivedProduct):
        return _("What %(product)s makes") % {"product": chosen.name}
    return _variable_label(chosen, organisation)
