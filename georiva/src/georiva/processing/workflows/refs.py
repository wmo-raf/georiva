"""How a graph's argument refers to something else, and the one bounded-integer check.

openEO writes a reference as a one-key object: ``{"from_parameter": name}`` names a
parameter of the graph, ``{"from_node": node_id}`` the result of another step. Every
module that reads a graph asks here, so what counts as a reference is decided once.
"""

from __future__ import annotations


def parameter_of(value) -> str | None:
    """The parameter ``value`` names, if it is ``{"from_parameter": name}``."""
    if isinstance(value, dict) and set(value) == {"from_parameter"}:
        return value["from_parameter"]
    return None


def node_of(value) -> str | None:
    """The step ``value`` reads, if it is ``{"from_node": node_id}``."""
    if isinstance(value, dict) and set(value) == {"from_node"}:
        return value["from_node"]
    return None


def is_parameter_ref(value, name: str | None = None) -> bool:
    """Whether ``value`` names a parameter (``name``, if given)."""
    found = parameter_of(value)
    return found is not None and (name is None or found == name)


def is_node_ref(value, node_id: str | None = None) -> bool:
    """Whether ``value`` reads a step (``node_id``, if given)."""
    found = node_of(value)
    return found is not None and (node_id is None or found == node_id)


def number_of(value, arguments: dict | None = None) -> float | int | None:
    """The number ``value`` is, or that ``arguments`` holds for the parameter it names; ``None`` for anything
    else (a tick is no number)."""
    name = parameter_of(value)
    if name is not None:
        value = (arguments or {}).get(name)
    return value if isinstance(value, int | float) and not isinstance(value, bool) else None


def nodes_read(value):
    """Every step an argument's value reads, at any depth but inside a callback, in order."""
    if isinstance(value, dict):
        if is_node_ref(value):
            yield value["from_node"]
        elif "process_graph" not in value:
            for inner in value.values():
                yield from nodes_read(inner)
    elif isinstance(value, list):
        for inner in value:
            yield from nodes_read(inner)


def bounded_int(value, low: int, high: int | None = None) -> bool:
    """Whether ``value`` is a whole number (not a bool) from ``low`` to ``high`` (no upper bound if None)."""
    if not isinstance(value, int) or isinstance(value, bool):
        return False
    return low <= value and (high is None or value <= high)
