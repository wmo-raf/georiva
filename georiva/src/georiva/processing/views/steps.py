"""A workflow as a list of steps, read-only (ADR 0066 §24): what the Workflow tab and the wizard's
Steps step show.

Each top-level node of the graph is one step card, in the order the graph runs
them; its arguments are shown bound — a parameter by its value, another step by
its number, a dataset by its name, a callback (a reducer) by its process's label.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from django.urls import reverse
from django.utils.translation import gettext as _

from georiva.geoprocessing import slots
from georiva.processing.workflows import run as workflow
from georiva.processing.workflows.processes import process_registry


@dataclass
class StepArgument:
    name: str
    value: str
    url: str = ""
    #: Where the value comes from, when it is not written in the step ("the product's range").
    note: str = ""


@dataclass
class StepCard:
    number: int
    node_id: str
    process_id: str
    label: str
    description: str
    arguments: list = field(default_factory=list)
    result: bool = False


def _order(nodes: dict) -> list[str]:
    """The nodes in the order they run: each after the steps it reads."""
    done, ordered = set(), []

    def needs(value):
        if isinstance(value, dict):
            if "from_node" in value and len(value) == 1:
                yield value["from_node"]
            elif "process_graph" not in value:
                for inner in value.values():
                    yield from needs(inner)
        elif isinstance(value, list):
            for inner in value:
                yield from needs(inner)

    def visit(node_id, seen=()):
        if node_id in done or node_id in seen or node_id not in nodes:
            return
        for needed in needs(nodes[node_id].get("arguments", {})):
            visit(needed, (*seen, node_id))
        done.add(node_id)
        ordered.append(node_id)

    for node_id in nodes:
        visit(node_id)
    return ordered


def _label(process_id: str) -> str:
    entry = process_registry.get(process_id)
    return entry.label if entry and entry.label else process_id


def _instant(value) -> str:
    try:
        moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return str(value)
    if (moment.hour, moment.minute, moment.second) == (0, 0, 0):
        return moment.strftime("%Y-%m-%d")
    return moment.strftime("%Y-%m-%d %H:%M")


def text(value, numbers: dict) -> str:
    """One argument's value, in words."""
    if slots.is_slot(value):
        return slots.label(value)
    if isinstance(value, list) and value and all(slots.is_slot(v) for v in value):
        resolution = value[0]["resolution"]
        if value == slots.every(resolution):
            return _("each %(slot)s of the year, %(count)s Items") % {"slot": resolution, "count": len(value)}
        return "; ".join(slots.label(v) for v in value)
    if isinstance(value, dict):
        if set(value) == {"from_node"}:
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


def step_cards(graph: dict, arguments: dict | None, inputs=()) -> list[StepCard]:
    """The steps of ``graph`` with ``arguments`` bound. ``inputs`` are the product's
    :class:`~georiva.processing.products.ProductInput`, naming what each load reads."""
    nodes = workflow.nodes(graph)
    order = _order(nodes)
    numbers = {node_id: i for i, node_id in enumerate(order, 1)}
    by_node = {entry.node_id: entry for entry in inputs}
    arguments = arguments or {}
    cards = []
    for node_id in order:
        node = nodes[node_id]
        process_id = node.get("process_id", "")
        found = by_node.get(node_id)
        shown = []
        for name, value in node.get("arguments", {}).items():
            note = ""
            if isinstance(value, dict) and set(value) == {"from_parameter"}:
                note = _("the product's %(name)s") % {"name": value["from_parameter"]}
                value = arguments.get(value["from_parameter"])
            argument = StepArgument(name, text(value, numbers), note=note)
            if found is not None and found.collection is not None and name == "id":
                argument.value = f"{found.collection.catalog.name} › {found.collection.name}"
                argument.url = reverse("collection_items_list", args=[found.collection.pk])
            elif found is not None and found.variable is not None and name == "bands":
                argument.value = found.variable.name
            shown.append(argument)
        cards.append(
            StepCard(
                number=numbers[node_id],
                node_id=node_id,
                process_id=process_id,
                label=_label(process_id),
                description=node.get("description", ""),
                arguments=shown,
                result=bool(node.get("result")),
            )
        )
    return cards
