"""Running an openEO process graph to a result, and the digest that says when a result is stale (ADR 0066 §2, §11, §16).

The graph is parsed by ``openeo-pg-parser-networkx`` and run against GeoRiva's
registry (``processes.py``), with ``load_collection`` reading through the reading
session of the run. The cube it returns is computed with dask's synchronous
scheduler, in the calling process: a run is one Celery task on
``georiva-processing`` and spawns no workers of its own, and every read happens on
the thread whose database connection the run holds.

A graph may name **parameters** (``{"from_parameter": "range"}``) at its top level;
their values are a product's fixed arguments, and what its unit adds (a fixed
product's range).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

from .processes import process_registry
from .refs import is_parameter_ref, nodes_read, parameter_of


class UnknownProcess(LookupError):
    """A graph calls a process the registry does not hold."""


@dataclass(frozen=True)
class RunContext:
    """What a run gives the processes that take it: whose data, read through which session,
    and, for a preview, how many cells wide at most each field is read (``None``: as it is).
    ``boundary`` is the shape of the catalog the product writes to, when it has one: what
    its areas are clipped to (a shapely geometry). ``widths_read``, when given, is told the
    full width of each field a load reads, before any reduction: what a preview says it read.
    ``near`` is the box, in degrees, the output is cut to: a field wider than ``max_width`` is
    read around it only, at a finer step than the whole field would allow."""

    organisation: Any
    session: Any
    max_width: int | None = None
    boundary: Any = None
    widths_read: list | None = None
    near: tuple | None = None


def nodes(graph: dict) -> dict:
    """The top-level nodes of ``graph``, given as ``{"process_graph": {...}}`` or the nodes alone."""
    return graph.get("process_graph", graph) if isinstance(graph, dict) else {}


def _callbacks(value):
    """Every callback graph inside an argument's value."""
    if isinstance(value, dict):
        if "process_graph" in value:
            yield value["process_graph"]
            return
        for inner in value.values():
            yield from _callbacks(inner)
    elif isinstance(value, list):
        for inner in value:
            yield from _callbacks(inner)


def process_ids(graph: dict) -> set[str]:
    """Every process id ``graph`` calls, callbacks included."""
    found = set()
    for node in nodes(graph).values():
        found.add(node.get("process_id"))
        for callback in _callbacks(node.get("arguments", {})):
            found |= process_ids(callback)
    return found


def _bound(value, parameters: dict):
    name = parameter_of(value)
    if name is not None:
        if name not in parameters:
            raise ValueError(f"The graph names parameter {name!r}, which has no value")
        return parameters[name]
    return value


def load_nodes(graph: dict, parameters: dict | None = None) -> dict[str, dict]:
    """The arguments of each top-level ``load_collection``, by node id, parameters bound."""
    parameters = parameters or {}
    return {
        node_id: {name: _bound(value, parameters) for name, value in node.get("arguments", {}).items()}
        for node_id, node in sorted(nodes(graph).items())
        if node.get("process_id") == "load_collection"
    }


def upto(graph: dict, node_id: str) -> dict:
    """``graph`` cut after step ``node_id``: the steps it reads, directly or not, and itself as the result."""
    found = nodes(graph)
    if node_id not in found:
        raise ValueError(f"The workflow has no step {node_id!r}")
    kept, waiting = set(), [node_id]
    while waiting:
        current = waiting.pop()
        if current in kept:
            continue
        kept.add(current)
        waiting.extend(nodes_read(found[current].get("arguments", {})))
    cut = {}
    for kept_id in kept:
        node = {name: value for name, value in found[kept_id].items() if name != "result"}
        if kept_id == node_id:
            node["result"] = True
        cut[kept_id] = node
    return {"process_graph": cut}


def parameters_named(value) -> set[str]:
    """Every parameter ``value`` — a graph, a step or an argument — names, its callbacks' included.

    A callback's own parameters (a reducer's ``data``) are among them: what the
    graph's parameters are is for the caller to say.
    """
    if isinstance(value, dict):
        if is_parameter_ref(value):
            return {value["from_parameter"]}
        return set().union(*(parameters_named(inner) for inner in value.values()))
    if isinstance(value, list):
        return set().union(*(parameters_named(inner) for inner in value))
    return set()


def result_node(graph: dict) -> str | None:
    """The id of the step whose result is the graph's."""
    return next((node_id for node_id, node in nodes(graph).items() if node.get("result")), None)


def canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def process_versions(graph: dict, registry=process_registry) -> dict[str, str]:
    """``{process id: version}`` of every process ``graph`` calls, as registered now."""
    versions = {}
    for process_id in sorted(process_ids(graph)):
        entry = registry.get(process_id)
        if entry is None:
            raise UnknownProcess(f"The graph calls {process_id!r}, which no registered process is")
        versions[process_id] = entry.version
    return versions


def digest(
    graph: dict,
    arguments: dict | None = None,
    *,
    variants: dict | None = None,
    versions: dict | None = None,
    registry=process_registry,
) -> str:
    """What a product's output depends on besides its inputs (ADR 0066 §11).

    The canonical graph, its fixed arguments, the id and ``version`` of every
    process it calls, and which arguments are variants, when any is. Package
    versions are not in it: a process's ``version`` is bumped when what it computes
    changes. ``versions`` are those versions as they were (``process_versions``),
    for the digest a graph had then; the registered ones by default.
    """
    if versions is None:
        versions = process_versions(graph, registry)
    payload = {"graph": {"process_graph": nodes(graph)}, "arguments": arguments or {}, "processes": versions}
    if variants:
        payload["variants"] = variants
    return hashlib.sha256(canonical(payload).encode()).hexdigest()


def run_graph(
    graph: dict,
    *,
    organisation,
    session,
    parameters: dict | None = None,
    max_width: int | None = None,
    boundary=None,
    registry=process_registry,
    widths_read: list | None = None,
    near: tuple | None = None,
):
    """The result of ``graph``, computed: an ``xarray.DataArray``.

    Collections are read from what ``organisation`` may read, through ``session``;
    ``parameters`` are the values of the graph's own parameters. ``max_width`` reads
    every field at most that many cells wide (a preview's reduced resolution).
    ``boundary`` is what areas are clipped to; ``widths_read`` gathers each load's full
    width, and ``near`` is the box a field too wide to read whole is read around.
    The result is a computed ``xarray.DataArray``, or areas (``workflows.areas.Areas``)
    for a graph ending in a vector process.
    """
    import dask
    from openeo_pg_parser_networkx import OpenEOProcessGraph

    unknown = sorted(p for p in process_ids(graph) if p not in registry)
    if unknown:
        raise UnknownProcess(f"The graph calls {', '.join(unknown)}, which no registered process is")
    parsed = OpenEOProcessGraph(pg_data={"process_graph": nodes(graph)})
    executable = registry.executable(RunContext(organisation, session, max_width, boundary, widths_read, near))
    # Synchronous throughout: a process that computes its input (areas are drawn on a
    # computed field) reads on this thread too.
    with dask.config.set(scheduler="synchronous"):
        # The values reach the top-level nodes only when the graph's callable is called with them.
        cube = parsed.to_callable(process_registry=executable)(named_parameters=dict(parameters or {}))
        return cube.compute()
