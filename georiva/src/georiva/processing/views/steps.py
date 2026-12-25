"""A workflow as a list of step cards (ADR 0066 §24): what the Workflow tab, the wizard's Steps step
and Settings show.

Each top-level node of the graph is one step card, in the order the graph runs
them; its arguments are shown bound — a parameter by its value, another step by
its number, a dataset by its name, a callback (a reducer) by its process's label.

:func:`step_cards` draws any graph, read-only. :func:`list_cards` draws one that is a
list (``workflows.step_list``) to be changed: each card with its own fields, what
does not fit about it in words, and whether it may move.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime

from django.urls import reverse
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy as _lazy

from georiva.core.unit_utils import shown_unit
from georiva.core.utils import utc_label
from georiva.geoprocessing import slots
from georiva.processing.products import PERIOD, band_label
from georiva.processing.products.constants import RUN, WINDOW
from georiva.processing.workflows import refs, step_list
from georiva.processing.workflows import run as workflow
from georiva.processing.workflows.processes import plain, process_registry


@dataclass
class StepArgument:
    name: str
    value: str
    url: str = ""
    #: Where the value comes from, when it is not written in the step ("the product's range").
    note: str = ""


@dataclass
class StepCard:
    number: str
    node_id: str
    process_id: str
    label: str
    description: str
    arguments: list = field(default_factory=list)
    result: bool = False
    #: The steps of a second dataset this step combines with, shown inside it.
    lane: list = field(default_factory=list)
    #: Being changed: its form's fields, what does not fit about it, where it may go.
    fields: list = field(default_factory=list)
    #: Its values that may be several, each making its own output (a variant), and whether any is.
    variant_fields: list = field(default_factory=list)
    varies: bool = False
    #: Its variants' values, in words.
    variant_text: str = ""
    problems: list = field(default_factory=list)
    #: What it does that may not be expected, in words: said, refusing nothing.
    advice: list = field(default_factory=list)
    can_up: bool = False
    can_down: bool = False
    #: It combines with a second dataset: its lane may be added to, from its first step when it needs one.
    combines: bool = False
    lane_needs_data: bool = False


def _order(nodes: dict) -> list[str]:
    """The nodes in the order they run: each after the steps it reads."""
    done, ordered = set(), []

    def visit(node_id, seen=()):
        if node_id in done or node_id in seen or node_id not in nodes:
            return
        for needed in refs.nodes_read(nodes[node_id].get("arguments", {})):
            visit(needed, (*seen, node_id))
        done.add(node_id)
        ordered.append(node_id)

    for node_id in nodes:
        visit(node_id)
    return ordered


def _label(process_id: str) -> str:
    entry = process_registry.get(process_id)
    return entry.label if entry and entry.label else process_id


def _description(node: dict) -> str:
    """What the step is for: as the workflow says, else as its process does."""
    if node.get("description"):
        return plain(node["description"])
    entry = process_registry.get(node.get("process_id", ""))
    return entry.summary if entry is not None else ""


def _instant(value) -> str:
    """A time in words: a day where it is one's start, as a range of days is written."""
    try:
        moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return str(value)
    if moment.tzinfo is not None:
        moment = moment.astimezone(UTC)
    if (moment.hour, moment.minute, moment.second) == (0, 0, 0):
        return moment.strftime("%Y-%m-%d")
    return utc_label(moment)


def text(value, numbers: dict) -> str:
    """One argument's value, in words."""
    if value is True or value is False:
        return _("yes") if value else _("no")
    if slots.is_slot(value):
        return slots.label(value)
    if isinstance(value, list) and value and all(slots.is_slot(v) for v in value):
        resolution = value[0]["resolution"]
        if value == slots.every(resolution):
            return _("each %(slot)s of the year, %(count)s Items") % {"slot": resolution, "count": len(value)}
        return "; ".join(slots.label(v) for v in value)
    if isinstance(value, dict):
        if refs.is_node_ref(value):
            return _("the result of step %(n)s") % {"n": numbers.get(value["from_node"], value["from_node"])}
        if "process_graph" in value:
            labels = [_label(node.get("process_id", "")) for node in value["process_graph"].values()]
            return ", ".join(labels)
        return ", ".join(f"{k}: {text(v, numbers)}" for k, v in value.items())
    if isinstance(value, list | tuple):
        if len(value) == 2 and all(isinstance(v, str) and v[:1].isdigit() and "-" in v for v in value):
            return f"{_instant(value[0])} → {_instant(value[1])}"
        return ", ".join(text(v, numbers) for v in value)
    if value is None:
        return "—"
    return str(value)


def _reads(node: dict) -> list[str]:
    """The steps ``node`` reads, in the order of its arguments (its data first, as openEO writes it)."""
    found = list(refs.nodes_read(node.get("arguments", {})))
    return found


def _lanes(nodes: dict, order: list[str]) -> tuple[list[str], dict[str, list[str]]]:
    """``(main, lanes)``: the steps from the first load to the output, each through the step it reads first,
    and for each of them the other steps only it reads — a second dataset's own — in the order they run.
    A graph with no output step is one list."""
    result = next((node_id for node_id in order if nodes[node_id].get("result")), None)
    if result is None:
        return order, {}
    main = []
    current = result
    while current in nodes and current not in main:
        main.append(current)
        reads = _reads(nodes[current])
        current = reads[0] if reads else None
    main.reverse()
    lanes, placed = {}, set(main)
    for node_id in main:
        wanted, frontier = set(), list(_reads(nodes[node_id])[1:] if node_id != main[0] else [])
        while frontier:
            needed = frontier.pop()
            if needed in placed or needed in wanted or needed not in nodes:
                continue
            wanted.add(needed)
            frontier.extend(_reads(nodes[needed]))
        lanes[node_id] = [n for n in order if n in wanted]
        placed |= wanted
    # A step the output never reads is listed after it.
    main += [n for n in order if n not in placed]
    return main, lanes


def step_cards(graph: dict, arguments: dict | None, inputs=()) -> list[StepCard]:
    """The steps of ``graph`` with ``arguments`` bound. ``inputs`` are the product's
    :class:`~georiva.processing.products.ProductInput`, naming what each load reads.

    A step combining with a second dataset (an anomaly reading a normal) holds that
    dataset's steps as its **lane**, numbered under it (2.1, 2.2): the list stays a
    list, and the second input is read where it is used."""
    nodes = workflow.nodes(graph)
    main, lanes = _lanes(nodes, _order(nodes))
    numbers = {}
    for i, node_id in enumerate(main, 1):
        numbers[node_id] = str(i)
        for j, inner in enumerate(lanes.get(node_id, []), 1):
            numbers[inner] = f"{i}.{j}"
    by_node = {entry.node_id: entry for entry in inputs}
    arguments = arguments or {}

    def card(node_id) -> StepCard:
        node = nodes[node_id]
        return StepCard(
            number=numbers[node_id],
            node_id=node_id,
            process_id=node.get("process_id", ""),
            label=step_list.step_label(node),
            description=_description(node),
            arguments=_shown(node, arguments, numbers, by_node.get(node_id)),
            result=bool(node.get("result")),
            lane=[card(inner) for inner in lanes.get(node_id, [])],
        )

    return [card(node_id) for node_id in main]


def _shown(node: dict, arguments: dict, numbers: dict, found=None, *, leave_out=()) -> list[StepArgument]:
    """A step's arguments as a card shows them, but those in ``leave_out``."""
    shown = []
    entry = process_registry.get(node.get("process_id", ""))
    for name, value in node.get("arguments", {}).items():
        if name in leave_out:
            continue
        label = entry.label_of(name) if entry is not None else name.replace("_", " ").capitalize()
        note = ""
        if refs.is_parameter_ref(value, PERIOD) and PERIOD not in arguments:
            shown.append(StepArgument(label, _("each period, as it arrives")))
            continue
        given = _GIVEN.get(value.get("from_parameter")) if refs.is_parameter_ref(value) else None
        if given is not None and value["from_parameter"] not in arguments:
            shown.append(StepArgument(label, str(given)))
            continue
        if refs.is_parameter_ref(value):
            note = _parameter_note(value["from_parameter"], name)
            value = arguments.get(value["from_parameter"])
        if name == "units" and isinstance(value, str) and not shown_unit(value):
            continue  # a quantity with no unit is read in none: nothing to say
        shown_value = text(value, numbers)
        if entry is not None and isinstance(value, str) and name in entry.choices:
            shown_value = entry.choice_label(name, value)
        argument = StepArgument(label, shown_value, note=note)
        if found is not None and found.collection is not None and name == "id":
            argument.value = f"{found.collection.catalog.name} › {found.collection.name}"
            argument.url = reverse("collection_items_list", args=[found.collection.pk])
        elif found is not None and found.collection is None and found.maker is not None and name == "id":
            argument.value = _("what %(product)s makes") % {"product": found.maker.name}
            argument.url = reverse("products_page", args=[found.maker.pk])
            argument.note = _("made when it first runs")
        elif found is not None and found.variable is not None and name == "bands":
            argument.value = found.variable.name
        elif found is not None and found.maker is not None and name == "bands" and isinstance(value, list):
            argument.value = ", ".join(band_label(found.maker, str(band)) for band in value)
        shown.append(argument)
    return shown


#: What a product's run gives a step, in words, for a parameter no argument holds.
_GIVEN = {
    RUN: _lazy("each forecast run, as it closes"),
    WINDOW: _lazy("each day of the run, in turn"),
}


def _parameter_note(parameter: str, argument: str) -> str:
    """Where a value bound to the product's ``parameter`` comes from, in words: one the step's own argument
    names (``close_km``) is a setting of the whole product; another (its ``range``) is said by name."""
    if parameter == argument:
        return _("set for the whole product")
    return _("the product's %(name)s") % {"name": parameter.replace("_", " ")}


def list_cards(steps, arguments: dict | None, inputs=(), *, form=None, problems=(), advice=()) -> list[StepCard]:
    """The cards of ``steps``, a list (``step_list.parse``) being changed: each with its fields from
    ``form`` (a ``StepsForm``), its ``problems`` and ``advice`` in words, and whether it may move up or down."""
    numbers = step_list.numbers(steps)
    by_node = {entry.node_id: entry for entry in inputs}
    arguments = arguments or {}

    def by_step(said) -> dict:
        about = {}
        for one in said:
            about.setdefault(one.node_id, []).append(one.message)
        return about

    unfit, advised = by_step(problems), by_step(advice)

    def cards(held) -> list[StepCard]:
        found = []
        for i, step in enumerate(held):
            answered = form.answers.get(step.node_id, set()) if form is not None else set()
            # Another step's output is said by the list itself; a reduction's callback by its label.
            # A number standing where a dataset may is shown: no other step says it.
            by_steps = {name for name in step.entry.step_inputs if not step.given_number(name, arguments)}
            leave_out = set(answered) | by_steps | {"reducer", "dimension"}
            combines = step.lane_input is not None and (
                bool(step.lane) or not step.given_number(step.lane_input, arguments)
            )
            loads_first = bool(held) and held[0].loads
            found.append(
                StepCard(
                    number=numbers[step.node_id],
                    node_id=step.node_id,
                    process_id=step.process_id,
                    label=step.label,
                    description=_description(step.node),
                    arguments=_shown(step.node, arguments, numbers, by_node.get(step.node_id), leave_out=leave_out),
                    result=bool(step.node.get("result")),
                    lane=cards(step.lane),
                    fields=form.fields_of(step.node_id) if form is not None else [],
                    variant_fields=form.variant_fields_of(step.node_id) if form is not None else [],
                    varies=form.varies(step.node_id) if form is not None else False,
                    variant_text="; ".join(text(v, numbers) for v in form.variant_values(step.node_id))
                    if form is not None
                    else "",
                    problems=unfit.get(step.node_id, []),
                    advice=advised.get(step.node_id, []),
                    can_up=i > 0 and not step.loads and not (i == 1 and loads_first),
                    can_down=i < len(held) - 1 and not step.loads,
                    combines=combines,
                    lane_needs_data=combines and not (step.lane and step.lane[0].loads),
                )
            )
        return found

    return cards(steps)


def every_card(cards: list[StepCard]) -> list[StepCard]:
    """Each step once, a lane's after the step holding it: what may be chosen to preview up to."""
    found = []
    for step in cards:
        found.append(step)
        found.extend(every_card(step.lane))
    return found
