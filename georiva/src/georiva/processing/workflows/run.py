"""Running an openEO process graph to a result (ADR 0066 §2, §16).

The graph is parsed by ``openeo-pg-parser-networkx`` and run against GeoRiva's
registry (``processes.py``), with ``load_collection`` reading through the reading
session given. The cube it returns is computed with dask's synchronous scheduler,
in the calling process: a run is one Celery task on ``georiva-processing`` and
spawns no workers of its own.
"""

from __future__ import annotations

import functools
import hashlib
import json

from . import load, processes


def load_nodes(graph: dict) -> list[dict]:
    """The arguments of each ``load_collection`` in ``graph``'s top level, by node order."""
    return [
        node.get("arguments", {})
        for node in graph.get("process_graph", graph).values()
        if node.get("process_id") == "load_collection"
    ]


def digest(graph: dict) -> str:
    """A digest of the graph's canonical JSON."""
    return hashlib.sha256(json.dumps(graph, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def run_graph(graph: dict, *, organisation, session):
    """The result of ``graph``, computed: an ``xarray.DataArray``.

    ``graph`` is an openEO process graph (``{"process_graph": {...}}``, or the nodes
    alone). Collections are read from ``organisation`` through ``session``.
    """
    import dask
    from openeo_pg_parser_networkx import OpenEOProcessGraph

    flat = graph if "process_graph" in graph else {"process_graph": graph}
    parsed = OpenEOProcessGraph(pg_data=flat)
    registry = processes.registry(
        load_collection=functools.partial(load.load_collection, organisation, session),
    )
    cube = parsed.to_callable(process_registry=registry)()
    with dask.config.set(scheduler="synchronous"):
        return cube.compute()
