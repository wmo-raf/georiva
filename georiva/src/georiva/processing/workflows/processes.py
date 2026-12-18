"""The processes a workflow may call, and the registry they are run from (ADR 0066 §2).

GeoRiva owns the registry: only what is put here runs, and ``run_udf`` never is.
Each process's description is openEO's own, from the specs ``openeo-processes-dask``
ships; the implementations are GeoRiva's.

Why not that package's implementations, one by one, as ADR 0066 first said: none of
its implementation modules can be imported without its ``[implementations]`` extra.
Importing any of them runs ``process_implementations/__init__``, which imports every
cube module — ``load`` needs ``odc-stac``, ``pystac-client``, ``planetary-computer``
and ``stac-validator``, ``data_model`` needs ``geopandas`` and ``dask-geopandas`` —
and ``rioxarray``; even its parameter-resolving ``process`` decorator lives in a
module that imports the whole package. Its specs package imports nothing of that,
so the descriptions are taken and the arithmetic, a few lines of xarray each, is
written here.
"""

from __future__ import annotations

import functools
import inspect
from collections.abc import Callable

#: The standard openEO processes this registry runs, by id.
STANDARD = ("reduce_dimension", "mean", "sum", "min", "max")


def openeo_spec(process_id: str) -> dict:
    """openEO's description of a standard process."""
    from openeo_processes_dask import specs

    # The specs module prefixes a process whose id shadows a Python builtin (``min``, ``max``, ``sum``).
    for name in (process_id, f"_{process_id}"):
        spec = getattr(specs, name, None)
        if isinstance(spec, dict) and spec.get("id") == process_id:
            return spec
    raise LookupError(f"openEO describes no process {process_id!r}")


def resolving_parameters(implementation: Callable) -> Callable:
    """``implementation`` as the parser calls it.

    The parser hands each process its arguments as given in the graph: an argument
    that names a parameter of the enclosing callback (``{"from_parameter": "data"}``)
    arrives as a ``ParameterReference``, and the callback's parameters arrive as
    ``named_parameters``. This resolves the one against the other and passes on
    only the arguments ``implementation`` takes.
    """
    from openeo_pg_parser_networkx.pg_schema import ParameterReference

    accepted = inspect.signature(implementation).parameters
    takes_any = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in accepted.values())

    def resolve(value, named):
        if isinstance(value, ParameterReference):
            if value.from_parameter not in named:
                raise ValueError(f"No value for parameter {value.from_parameter!r}")
            return named[value.from_parameter]
        return value

    @functools.wraps(implementation)
    def called(*args, named_parameters=None, **kwargs):
        named = named_parameters or {}
        args = [resolve(a, named) for a in args]
        kwargs = {k: resolve(v, named) for k, v in kwargs.items() if takes_any or k in accepted}
        return implementation(*args, **kwargs)

    return called


# ---- the standard processes ---------------------------------------------------------


def reduce_dimension(data, reducer, dimension, context=None):
    """openEO ``reduce_dimension``: ``reducer`` applied along ``dimension``, which goes.

    The reducer is a callback graph whose ``data`` parameter is the values along the
    dimension; it is handed the whole cube and the dimension's name, and reduces
    that dimension only. Attributes (``units`` among them) are kept: a mean, a sum, a
    minimum and a maximum are in the unit of what they reduce.
    """
    if dimension not in data.dims:
        raise ValueError(f"The cube has no dimension {dimension!r}; it has {list(data.dims)}")
    reduced = reducer(named_parameters={"data": data, "context": context, "dimension": dimension})
    reduced.attrs = dict(data.attrs)
    return reduced


def _reducing(method: str):
    def reduce(data, ignore_nodata=True, dimension=None):
        if dimension is None:
            raise ValueError(f"{method} reduces a cube along a dimension; call it inside reduce_dimension")
        return getattr(data, method)(dim=dimension, skipna=ignore_nodata, keep_attrs=True)

    reduce.__name__ = method
    return reduce


def _with_dimension(implementation: Callable) -> Callable:
    """A reducer reads the dimension it reduces from its callback's parameters."""

    @functools.wraps(implementation)
    def called(*args, named_parameters=None, **kwargs):
        kwargs.setdefault("dimension", (named_parameters or {}).get("dimension"))
        return implementation(*args, named_parameters=named_parameters, **kwargs)

    return called


IMPLEMENTATIONS: dict[str, Callable] = {
    "reduce_dimension": reduce_dimension,
    "mean": _reducing("mean"),
    "sum": _reducing("sum"),
    "min": _reducing("min"),
    "max": _reducing("max"),
}

#: Processes run inside a reducer, given the dimension they reduce.
_REDUCERS = {"mean", "sum", "min", "max"}


def registry(*, load_collection: Callable):
    """A process registry for one run: the standard processes, and ``load_collection``
    bound to the run's organisation and reading session."""
    from openeo_pg_parser_networkx import Process, ProcessRegistry

    processes = ProcessRegistry()
    for process_id in STANDARD:
        implementation = resolving_parameters(IMPLEMENTATIONS[process_id])
        if process_id in _REDUCERS:
            implementation = _with_dimension(implementation)
        processes[process_id] = Process(spec=openeo_spec(process_id), implementation=implementation)
    processes["load_collection"] = Process(
        spec=openeo_spec("load_collection"), implementation=resolving_parameters(load_collection)
    )
    return processes
