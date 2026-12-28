"""The Steps page, where a workflow is built as a list of steps (ADR 0066 §24): the wizard's and Settings'.

Both pages are the same page over a different place to keep what is built: the
wizard's session, or the product (its draft once published, ``products.edit``).
:class:`Editing` is that place; :func:`page_context`, :func:`post` and the palette's
:func:`add_context` / :func:`add` are the page.

A workflow that is a list (``workflows.step_list``) is drawn as cards, each with its
own values to choose (``step_forms.StepsForm``), buttons to move it up or down,
remove it, or add a step after it, and what does not fit about it in words. One
that is not a list is drawn read-only, saying why; the values its template left to
choose may still be changed. Every button posts the page's values with it, so
nothing typed is lost to a move.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from urllib.parse import urlencode

from django.contrib import messages
from django.core.exceptions import PermissionDenied
from django.db import transaction
from django.http import HttpResponseRedirect
from django.utils.translation import gettext as _

from georiva.processing import products
from georiva.processing.workflows import step_list
from georiva.processing.workflows.processes import Group

from .step_forms import StepsForm
from .steps import list_cards, step_cards


@dataclass
class Editing:
    """A workflow being built, and where it is kept."""

    organisation: object
    graph: dict
    arguments: dict
    variants: dict
    run_mode: str
    #: What each load reads, for a graph and its arguments: ``ProductInput``s.
    inputs_of: Callable
    #: Keeps a changed graph and arguments, and variants when given (``None``: unchanged).
    save: Callable
    #: Keeps how levels are shown (``products.level_styles``): apart from ``save``, as it never waits in a draft.
    save_level_styles: Callable
    #: The Steps page, and the palette's page.
    page_url: str
    add_url: str
    editable: bool = True
    may_view_json: bool = False
    #: Whether the person may change a Variable's settings: a Variable declared otherwise than its store is linked.
    may_change_variables: bool = False
    #: The engine type of the product being built, once it is saved: what it writes is never offered to read.
    own_origin: str = ""
    #: What each load fits, by its step's id: its template input's ``Match``.
    matches: dict = field(default_factory=dict)
    #: How its levels are shown now.
    level_styles: dict = field(default_factory=dict)
    #: Whether it is published: a change to its steps waits in its draft.
    live: bool = False

    @property
    def inputs(self) -> list:
        return self.inputs_of(self.graph, self.arguments)

    def form(self, data=None, *, listed=True) -> StepsForm:
        return StepsForm(
            data,
            graph=self.graph,
            arguments=self.arguments,
            variants=self.variants or {},
            run_mode=self.run_mode,
            organisation=self.organisation,
            inputs=self.inputs,
            own_values=listed,
            own_origin=self.own_origin,
            matches=self.matches,
            level_styles=self.level_styles,
            live=self.live,
        )


def _parsed(graph):
    """``(steps, why it is not a list)``: one of them is ``None``."""
    try:
        return step_list.parse(graph), None
    except step_list.NotAList as e:
        return None, str(e)


def problems(editing: Editing, graph=None, arguments=None) -> list:
    """What in the workflow does not fit, in words; nothing for one that is not a list."""
    graph = editing.graph if graph is None else graph
    arguments = editing.arguments if arguments is None else arguments
    steps, _why = _parsed(graph)
    if steps is None:
        return []
    found = step_list.problems(
        steps,
        arguments=arguments,
        variants=editing.variants,
        inputs=editing.inputs_of(graph, arguments),
        run_mode=editing.run_mode,
    )
    return found


def page_context(editing: Editing, form: StepsForm | None = None) -> dict:
    """What the Steps page draws: the list's cards with their fields, or the steps read-only."""
    steps, why = _parsed(editing.graph)
    inputs = editing.inputs
    form = form if form is not None else editing.form(listed=steps is not None)
    if not editing.editable:
        for found in form.fields.values():
            found.disabled = True
    context = {
        "form": form,
        "listed": steps is not None,
        "not_a_list": why,
        "editable": editing.editable,
        "running_totals": products.running_totals(editing.graph, inputs),
        "declared_otherwise": _declared_otherwise(editing, inputs),
        "add_url": editing.add_url,
        "graph_json": json.dumps(editing.graph, indent=2) if editing.may_view_json else "",
    }
    if steps is None:
        context["steps"] = step_cards(editing.graph, editing.arguments, inputs)
        return context
    found = step_list.problems(
        steps, arguments=editing.arguments, variants=editing.variants, inputs=inputs, run_mode=editing.run_mode
    )
    context.update(
        {
            "steps": list_cards(
                steps,
                editing.arguments,
                inputs,
                form=form,
                problems=found,
                advice=step_list.advice(steps, editing.arguments),
            ),
            "problems": found,
            "list_problems": [p.message for p in found if not p.node_id],
            "main_needs_data": not (
                steps and (steps[0].loads or steps[0].given_number(steps[0].main_input, editing.arguments))
            ),
        }
    )
    return context


def _declared_otherwise(editing: Editing, inputs) -> list[dict]:
    """Each dataset whose store declares a running total its Variable does not: its name, what the store
    says in words, and its Variable's Time statistic tab when the person may change it."""
    from georiva.core.views.variable_settings import variable_settings
    from georiva.ingestion.run_shortfall import declared_label

    found = []
    for entry, declared in products.declared_otherwise(inputs):
        variable = entry.variable
        url = variable_settings.tab_url(variable, "time-statistic") if editing.may_change_variables else ""
        found.append({"name": variable.name, "store_says": declared_label(declared), "url": url})
    return found


#: The buttons that change the list itself; the values of its steps are checked on Save and Next only.
STRUCTURAL = ("up", "down", "remove", "add")


def _wrong(form: StepsForm) -> str:
    """The values a form refused, in words: each field's label and why."""
    said = []
    for name, errors in form.errors.items():
        label = form.fields[name].label if name in form.fields else ""
        said.append(f"{label}: {' '.join(errors)}" if label else " ".join(errors))
    return "; ".join(said)


def _redirect(url, anchor=""):
    return HttpResponseRedirect(f"{url}#{anchor}" if anchor else url)


def post(request, editing: Editing, *, next_url: str | None = None):
    """Handle the Steps page's form: its values, and the button pressed.

    ``action`` is ``save`` or ``next`` (the wizard's Next, refused while a step does not
    fit; the default when there is a ``next_url``), ``up:<step>``, ``down:<step>``,
    ``remove:<step>``, ``add:<list>:<position>`` (to the palette), or ``undo`` with
    ``node`` (a running total undone). Returns the response, or the form when its values
    do not validate, to draw the page again with what is wrong.
    """
    if not editing.editable:
        raise PermissionDenied
    data = request.POST
    action = data.get("action") or ("next" if next_url else "save")
    if action == "undo":
        node = data.get("node", "")
        if node in {entry.node_id for entry in products.running_totals(editing.graph, editing.inputs)}:
            graph, arguments = products.undo_running_total(editing.graph, editing.arguments, node)
            editing.save(graph, arguments)
            messages.success(request, _("Undo running total is added."))
        return _redirect(editing.page_url)
    steps, _why = _parsed(editing.graph)
    form = editing.form(data, listed=steps is not None)
    kind, _sep, target = action.partition(":")
    if not form.is_valid():
        if kind not in STRUCTURAL:
            return form
        # Moving, removing or adding a step never waits on another step's values: those that are
        # right are kept, the rest said, and asked again when the steps are saved.
        messages.warning(request, _("Some values were not kept: %(what)s") % {"what": _wrong(form)})
    graph, arguments, variants = form.apply(
        editing.graph, editing.arguments, editing.variants, organisation=editing.organisation
    )
    anchor = ""
    if kind in STRUCTURAL and steps is None:
        messages.error(request, _("These steps cannot be changed here: the workflow is not a list."))
        kind = "save"
    try:
        if kind in ("up", "down"):
            graph = step_list.move(graph, target, up=kind == "up")
            anchor = f"step-{target}"
        elif kind == "remove":
            graph = step_list.remove(graph, target)
    except step_list.StepRefused as e:
        messages.error(request, str(e))
    arguments, variants = step_list.only_read(editing.graph, graph, arguments, variants)
    restyled = {level: style for level, style in form.level_styles.items() if editing.level_styles.get(level) != style}
    with transaction.atomic():
        if restyled:
            editing.save_level_styles(restyled)
        if (graph, arguments, variants) != (editing.graph, editing.arguments, editing.variants or {}):
            editing.save(graph, arguments, variants)
            editing.variants = variants
    if kind == "add":
        lane_key, _sep, at = target.rpartition(":")
        return HttpResponseRedirect(f"{editing.add_url}?{urlencode({'lane': lane_key, 'at': at})}")
    if kind == "next":
        found = problems(editing, graph, arguments)  # with the variants as they are now
        if found:
            messages.error(request, _("Some steps do not fit yet: see what each says."))
            return _redirect(editing.page_url)
        # Said on the page Next goes to: the step's card, which says it too, is left behind.
        steps = _parsed(graph)[0] or []
        numbers = step_list.numbers(steps)
        labels = {step.node_id: step.label for step in step_list.every_step(steps)}
        for advised in step_list.advice(steps, arguments):
            said = {"n": numbers[advised.node_id], "label": labels[advised.node_id], "advice": advised.message}
            messages.warning(request, _("Step %(n)s, %(label)s: %(advice)s") % said)
        return HttpResponseRedirect(next_url)
    if kind == "save" and editing.editable:
        messages.success(request, _("The steps are saved."))
    return _redirect(editing.page_url, anchor)


# ---- the palette ------------------------------------------------------------------------------


def _where(steps, lane_key: str, at: int) -> str:
    """Where a step is being added, in words."""
    numbers = step_list.numbers(steps)
    held = step_list.lane(steps, lane_key)
    if lane_key:
        holder, i = step_list.find(steps, lane_key)
        owner = _("the second dataset of step %(n)s, %(label)s") % {
            "n": numbers[lane_key],
            "label": holder[i].label,
        }
    else:
        owner = _("the list")
    if at <= 0:
        return _("At the start of %(owner)s") % {"owner": owner}
    if at >= len(held):
        return _("At the end of %(owner)s, after %(label)s") % {"owner": owner, "label": held[-1].label}
    return _("In %(owner)s, after step %(n)s, %(label)s") % {
        "owner": owner,
        "n": numbers[held[at - 1].node_id],
        "label": held[at - 1].label,
    }


def _position(request) -> tuple[str, int | None]:
    source = request.POST if request.method == "POST" else request.GET
    lane_key = source.get("lane", "")
    at = source.get("at", "")
    return lane_key, int(at) if at.lstrip("-").isdigit() else None


def add_context(request, editing: Editing) -> dict | None:
    """The palette for one place in the list: each step offered, by group, with why one does not fit
    there; ``None`` when the workflow is not a list or the place is not in it."""
    steps, _why = _parsed(editing.graph)
    if steps is None:
        return None
    lane_key, at = _position(request)
    try:
        held = step_list.lane(steps, lane_key)
    except step_list.StepRefused:
        return None
    at = len(held) if at is None else max(0, min(at, len(held)))
    groups = []
    for group in Group:
        offered = [e for e in step_list.palette() if e.group == group]
        if offered:
            rows = [(e, step_list.where_it_fits(steps, lane_key, at, e)) for e in offered]
            groups.append({"label": group.label, "entries": rows})
    return {"groups": groups, "where": _where(steps, lane_key, at), "lane": lane_key, "at": at}


def add(request, editing: Editing):
    """Add the palette's chosen step where asked, and go back to the list at it."""
    if not editing.editable:
        raise PermissionDenied
    lane_key, at = _position(request)
    try:
        graph, node_id = step_list.add(
            editing.graph, request.POST.get("key", ""), lane_key=lane_key, at=at, run_mode=editing.run_mode
        )
    except (step_list.StepRefused, step_list.NotAList) as e:
        messages.error(request, str(e))
        return _redirect(editing.page_url)
    editing.save(graph, editing.arguments)
    return _redirect(editing.page_url, f"step-{node_id}")
