"""The processes a workflow may call, and the registry they are run from (ADR 0066 §2, §3, §5).

A **process** is one operator a graph calls by id. GeoRiva owns the registry: only
what is put here runs, and ``run_udf`` never is.

Every process is a function marked with :func:`process`, which builds its openEO
description — from the function's signature and docstring, or, for one of
openEO's standard processes, openEO's own description from the specs
``openeo-processes-dask`` ships — and the metadata only GeoRiva reads: a
plain-language label, a group, whether the builder's palette offers it, what it
accepts and produces (raster or vector), how its result's unit follows its input's,
and a ``version``. The version is part of every product's digest (§11): bump it
when what the process computes changes, and every product using it is rebuilt.

**A process has no side effects** (§3). It computes; only the engine writes, and
only to its output path. One that declares an effect is refused as it is
decorated, so a plugin module carrying one does not import at all.

Where processes come from is a convention, not a list: core's library
(:data:`CORE_MODULES`), and each plugin's ``processes`` module, found the way
``api_urls`` and ``web_app`` are (ADR 0028, ADR 0039). A plugin whose module will
not import, or that takes an id already taken, loses its own processes and is
logged; it never takes another's.

Why openEO's standard *implementations* are not taken from ``openeo-processes-dask``:
none of its implementation modules imports without its ``[implementations]`` extra,
whose package ``__init__`` pulls every cube module and their dependencies (the
spike, #1018). Its descriptions import on their own, so they are taken and the
arithmetic, a few lines of xarray each, is GeoRiva's.
"""

from __future__ import annotations

import enum
import functools
import importlib
import inspect
import logging
import re
import threading
import types
import typing
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

#: Core's own process library, imported when the registry is first used.
CORE_MODULES = (
    "georiva.processing.workflows.standard",
    "georiva.processing.workflows.load",
    "georiva.processing.workflows.time",
    "georiva.processing.workflows.climate",
    "georiva.processing.workflows.areas",
)

#: The module a plugin publishes to contribute processes.
PROCESSES_MODULE = "processes"

#: Never registered, under any name a graph can call it by: it runs code a graph carries.
NEVER_REGISTERED = frozenset({"run_udf", "run_udf_externally"})


class Group(enum.StrEnum):
    """Where the builder's palette puts a process, in this order (ADR 0066 §24)."""

    LOAD = "load"
    TIME = "time"
    CLIMATE = "climate"
    ARITHMETIC = "arithmetic"
    AREAS = "areas"

    @property
    def label(self) -> str:
        return self.value.capitalize()


class Kind(enum.StrEnum):
    """What a process accepts or produces."""

    RASTER = "raster"
    VECTOR = "vector"
    #: A value that is neither: a number, a list, nothing (``load_collection`` accepts none).
    VALUE = "value"
    NONE = "none"


class UnitRule(enum.StrEnum):
    """How a process's result unit follows its input's."""

    #: The result is in its input's unit (a mean, a sum, a minimum).
    SAME = "same"
    #: A difference of its input's unit (an anomaly).
    DIFFERENCE = "difference"
    #: No unit (a ratio, an index).
    DIMENSIONLESS = "dimensionless"
    #: The process says which (``load_collection`` reads in the unit it is given).
    GIVEN = "given"


class StatisticRule(enum.StrEnum):
    """How a process's result time statistic (ADR 0051) follows its input's: what one value of it is over time."""

    #: Its input's: a mean of monthly totals is a monthly total, an anomaly of them a departure of one.
    SAME = "same"
    #: Its input's statistic, over the interval before each step (a running total undone).
    INTERVAL = "interval"
    #: Its ``statistic`` argument, over the interval before each step (a day's total, a day's highest).
    ARGUMENT = "argument"
    #: A reduction over time: its reducer's statistic over the interval before each step, of values at their
    #: time (the highest of temperatures is a maximum); else its input's (the wettest of monthly totals is a
    #: monthly total). Its reducer is its ``reducer`` argument: a name, or a callback of one process.
    REDUCER = "reducer"
    #: A value at its time, whatever its input was: an index, a fitted parameter, a slope.
    INSTANT = "instant"


class Field(enum.StrEnum):
    """How the step list's form asks a process's parameter (ADR 0066 §24): one kind of field each, never a
    form written for one process. A parameter says nothing and is asked by its schema: a choice of its
    enum, a tick, a whole number, a number, a list of numbers or a line of text."""

    #: Fed by another step: the step before it, or the last of a second dataset's steps (its lane).
    STEP = "step"
    #: A dataset the organisation may read (``load_collection``'s ``id``, with its ``bands`` and ``units``).
    DATASET = "dataset"
    #: A span of time, asked as years: from the first of January of one up to the end of another.
    YEARS = "years"
    #: A meteorological season, every month, or months by number.
    SEASON = "season"
    #: A calendar slot: a month, dekad or pentad of the year.
    SLOT = "slot"
    #: Numbers, separated by commas.
    LEVELS = "levels"
    CHOICE = "choice"
    BOOLEAN = "boolean"
    INTEGER = "integer"
    NUMBER = "number"
    TEXT = "text"
    #: Given by the run mode as the product runs (its range, its run, its window, its period): never asked.
    GIVEN = "given"
    #: A count of periods that is the product's lookback (``lookback``): bound to it, asked with when it runs.
    LOOKBACK = "lookback"
    #: Not asked: fixed where the step is made (the dimension a reduction is over), or not used.
    HIDDEN = "hidden"


class ProcessRefused(Exception):
    """A process that may not be registered: it has a side effect, is ``run_udf``, or takes a taken id."""


@dataclass(frozen=True)
class ProcessEntry:
    """One registered process: its implementation, openEO description and GeoRiva metadata."""

    id: str
    implementation: Callable = field(repr=False, compare=False)
    spec: dict = field(repr=False, compare=False)
    label: str = ""
    group: Group = Group.ARITHMETIC
    palette: bool = False
    accepts: Kind = Kind.RASTER
    produces: Kind = Kind.RASTER
    units: UnitRule = UnitRule.SAME
    #: How its result's time statistic follows its input's (``products.output_statistic``).
    statistic: StatisticRule = StatisticRule.SAME
    version: str = "1"
    #: Run inside a reducer callback, reading the dimension it reduces from the callback's parameters.
    reducer: bool = False
    #: Its implementation takes the run (organisation, reading session) as its first argument.
    takes_run: bool = False
    #: How the step list asks a parameter, where its schema does not say (:class:`Field`), by name.
    fields: dict = field(default_factory=dict, compare=False)
    #: A parameter's name in words, where its own name is not enough, by name.
    labels: dict = field(default_factory=dict, compare=False)
    #: A result of several fields along ``bands`` (a fitted distribution's parameters): each band's name
    #: and how its unit follows the input's. Each is written as a Variable of its own; empty for one field.
    bands: dict = field(default_factory=dict, compare=False)
    #: A choice's values in words, by parameter name then value: ``{"method": {"ML": "Maximum likelihood"}}``.
    choices: dict = field(default_factory=dict, compare=False)
    #: What the step list says under a parameter's field, where its label is not enough to choose by, by name.
    help_texts: dict = field(default_factory=dict, compare=False)
    #: How its result is drawn by default, by band (``""`` for a result of one field): ``{"stops": [[value,
    #: colour], …]}`` fixed, ``{"colours": […]}`` laid over the first field written, or ``{"diverging": […]}``
    #: laid about zero over it (an anomaly, a trend). A product's output
    #: Variable starts with it (``products.display``); a template's ``display["styles"]`` comes first.
    display: dict = field(default_factory=dict, compare=False)

    def band_label(self, band: str) -> str:
        """One field of a result of several, in words: as its ``labels`` say, else its name."""
        return str(self.labels.get(band, band))

    def choice_label(self, name: str, value) -> str:
        """One of parameter ``name``'s choices in words: as declared, else the value itself."""
        return str((self.choices.get(name) or {}).get(value, value))

    @property
    def summary(self) -> str:
        """What it does, in plain words: no reStructuredText or Markdown markup."""
        return plain(self.spec.get("summary", ""))

    @property
    def parameters(self) -> list[dict]:
        return list(self.spec.get("parameters", []))

    def field(self, name: str) -> Field:
        """How the step list asks parameter ``name``: as declared, else as its schema says."""
        if name in self.fields:
            return Field(self.fields[name])
        if name == "data" and self.accepts in (Kind.RASTER, Kind.VECTOR):
            return Field.STEP
        parameter = next((p for p in self.parameters if p.get("name") == name), None)
        if parameter is None:
            return Field.HIDDEN
        return field_of_schema(parameter.get("schema", {}), optional=bool(parameter.get("optional")))

    def takes_none(self, name: str) -> bool:
        """Whether no value (``None``) given for parameter ``name`` means something of its own, as no span of
        years is all of them; else, for a parameter with a default, it is the default, as when not given."""
        parameter = next((p for p in self.parameters if p.get("name") == name), None)
        if parameter is None or parameter.get("default") is None or self.field(name) == Field.YEARS:
            return True
        schema = parameter.get("schema", {})
        types = [s.get("type") for s in (schema if isinstance(schema, list) else [schema]) if isinstance(s, dict)]
        return any(kind == "null" or (isinstance(kind, list) and "null" in kind) for kind in types)

    @property
    def step_inputs(self) -> list[str]:
        """The parameters other steps feed, in order: the step before it first, then a second dataset's."""
        return [p["name"] for p in self.parameters if self.field(p["name"]) == Field.STEP]

    def takes_number(self, name: str) -> bool:
        """Whether parameter ``name`` may be a number, though a step may feed it: a side of an arithmetic."""
        parameter = next((p for p in self.parameters if p.get("name") == name), {})
        return "number" in _schema_types(parameter.get("schema", {}))

    def label_of(self, name: str) -> str:
        """Parameter ``name`` in words: "Min area (km²)"."""
        if name in self.labels:
            return str(self.labels[name])
        for suffix, shown in (("_km2", " (km²)"), ("_km", " (km)")):
            if name.endswith(suffix):
                return name.removesuffix(suffix).replace("_", " ").capitalize() + shown
        return name.replace("_", " ").capitalize()


def _schema_types(schema) -> set:
    """The JSON types ``schema`` (one, or a list of alternatives) allows; ``None`` for one saying none."""
    types = set()
    for s in schema if isinstance(schema, list) else [schema]:
        if isinstance(s, dict):
            kind = s.get("type")
            types |= set(kind) if isinstance(kind, list) else {kind}
    return types


def field_of_schema(schema, *, optional: bool = False) -> Field:
    """The field asking a value of ``schema`` (openEO's JSON schema, or a list of alternatives)."""
    schemas = [s for s in (schema if isinstance(schema, list) else [schema]) if isinstance(s, dict)]
    types = _schema_types(schema)
    if any(s.get("subtype") in ("datacube", "geojson") for s in schemas):
        return Field.STEP
    if any(s.get("subtype") == "process-graph" for s in schemas):
        return Field.HIDDEN
    if any(s.get("enum") for s in schemas):
        return Field.CHOICE
    if "boolean" in types:
        return Field.BOOLEAN
    if "array" in types:
        return Field.LEVELS
    if "integer" in types:
        return Field.INTEGER
    if "number" in types:
        return Field.NUMBER
    if "string" in types:
        return Field.TEXT
    return Field.HIDDEN if optional or not types - {None, "null"} else Field.TEXT


# ---- the decorator --------------------------------------------------------------


_DATACUBE = {"type": "object", "subtype": "datacube"}
_GEOJSON = {"type": "object", "subtype": "geojson"}
_SCHEMAS = {
    float: {"type": "number"},
    int: {"type": "integer"},
    str: {"type": "string"},
    bool: {"type": "boolean"},
    list: {"type": "array"},
    tuple: {"type": "array"},
    dict: {"type": "object"},
}


def _kind_schema(kind: Kind) -> dict:
    return {Kind.RASTER: _DATACUBE, Kind.VECTOR: _GEOJSON}.get(kind, {})


def _schema(annotation) -> dict | list:
    """openEO's JSON schema for a Python annotation; ``{}`` (anything) when it says nothing we know."""
    if annotation is inspect.Parameter.empty:
        return {}
    origin = typing.get_origin(annotation)
    if origin is typing.Literal:
        return {"type": "string", "enum": list(typing.get_args(annotation))}
    if origin in (typing.Union, types.UnionType):
        return [_schema(arg) if arg is not type(None) else {"type": "null"} for arg in typing.get_args(annotation)]
    return dict(_SCHEMAS.get(origin or annotation, {}))


def plain(text: str) -> str:
    """``text`` without the markup of a docstring or openEO's Markdown: ````levels```` and
    ``:func:`x``` are their words, ``**x**`` and ``*x*`` theirs, lines joined."""
    text = re.sub(r":[\w:]+:`~?([^`]*)`", r"\1", text)
    text = re.sub(r"``([^`]*)``", r"\1", text)
    text = re.sub(r"`([^`]*)`", r"\1", text)
    text = re.sub(r"\*\*([^*]+)\*\*", r"\1", text)
    text = re.sub(r"(?<!\w)\*([^*\s][^*]*)\*", r"\1", text)
    return " ".join(text.split())


def _docstring(func) -> tuple[str, str]:
    """``(summary, description)``: the docstring's first paragraph — its whole first sentence, however
    many lines it runs over — and the rest."""
    doc = inspect.getdoc(func) or ""
    summary, _, rest = doc.partition("\n\n")
    return " ".join(summary.split()), rest.strip()


def _described(func, process_id: str, accepts: Kind, produces: Kind, skip: int) -> dict:
    """An openEO process description built from ``func``'s signature and docstring."""
    try:
        hints = typing.get_type_hints(func)
    except Exception:  # an annotation that does not resolve says nothing
        hints = {}
    summary, description = _docstring(func)
    parameters = []
    for i, (name, parameter) in enumerate(inspect.signature(func).parameters.items()):
        if i < skip or parameter.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            continue
        if name == "data":
            schema = _kind_schema(accepts)
        else:
            schema = _schema(hints.get(name, parameter.annotation))
        described = {"name": name, "description": "", "schema": schema}
        if parameter.default is not inspect.Parameter.empty:
            described["optional"] = True
            described["default"] = parameter.default
        parameters.append(described)
    return {
        "id": process_id,
        "summary": summary,
        "description": description,
        "parameters": parameters,
        "returns": {"description": "", "schema": _kind_schema(produces)},
    }


def openeo_spec(process_id: str) -> dict:
    """openEO's description of one of its standard processes."""
    from openeo_processes_dask import specs

    # The specs module prefixes a process whose id shadows a Python builtin (``min``, ``max``, ``sum``).
    for name in (process_id, f"_{process_id}"):
        spec = getattr(specs, name, None)
        if isinstance(spec, dict) and spec.get("id") == process_id:
            return spec
    raise LookupError(f"openEO describes no process {process_id!r}")


def process(
    func: Callable | None = None,
    *,
    id: str | None = None,  # noqa: A002 — openEO's name for it
    label: str,
    group: Group,
    palette: bool = False,
    accepts: Kind | str = Kind.RASTER,
    produces: Kind | str = Kind.RASTER,
    units: UnitRule | str = UnitRule.SAME,
    statistic: StatisticRule | str = StatisticRule.SAME,
    version: str = "1",
    standard: bool = False,
    extra_parameters: Iterable[dict] = (),
    reducer: bool = False,
    takes_run: bool = False,
    fields: dict | None = None,
    labels: dict | None = None,
    effects: Iterable[str] = (),
    bands: dict | None = None,
    choices: dict | None = None,
    help_texts: dict | None = None,
    display: dict | None = None,
):
    """Mark ``func`` as a process. It is registered where it is discovered, not here.

    ``standard`` takes the description from openEO's specs, for one of openEO's own
    processes; ``extra_parameters`` adds to it what GeoRiva's version takes beside.
    ``fields`` says how the step list asks a parameter its schema does not describe
    well enough (:class:`Field`), ``labels`` a parameter's name in words.
    ``effects`` is anything the process would do besides compute — and declaring one
    refuses it (ADR 0066 §3). ``bands`` names the fields of a result of several, along
    its ``bands`` dimension, each with its unit rule. ``choices`` says a choice's values in
    words, by parameter name then value; ``help_texts`` what is said under a parameter's
    field, by name. ``display`` says how its result is drawn by default,
    by band (``""`` for one field). ``statistic`` says how its result's time statistic follows
    its input's (:class:`StatisticRule`).
    """

    def mark(function):
        process_id = id or function.__name__
        if process_id in NEVER_REGISTERED:
            raise ProcessRefused(f"{process_id} is never registered: a graph may not carry code to run")
        if tuple(effects):
            raise ProcessRefused(
                f"Process {process_id} declares a side effect ({', '.join(effects)}). A process computes; "
                "only the engine writes, and only its output (ADR 0066 §3)."
            )
        try:
            kinds = Kind(accepts), Kind(produces)
            rule = UnitRule(units)
            statistic_rule = StatisticRule(statistic)
            in_group = Group(group)
            asked = {name: Field(kind) for name, kind in (fields or {}).items()}
            band_rules = {str(name): UnitRule(r) for name, r in (bands or {}).items()}
        except ValueError as e:
            raise ProcessRefused(f"Process {process_id}: {e}") from e
        if standard:
            spec = dict(openeo_spec(process_id))
            spec["parameters"] = [*spec.get("parameters", []), *extra_parameters]
        else:
            spec = _described(function, process_id, *kinds, skip=1 if takes_run else 0)
        function.process_entry = ProcessEntry(
            id=process_id,
            implementation=function,
            spec=spec,
            label=label,
            group=in_group,
            palette=palette,
            accepts=kinds[0],
            produces=kinds[1],
            units=rule,
            statistic=statistic_rule,
            version=str(version),
            reducer=reducer,
            takes_run=takes_run,
            fields=asked,
            labels=dict(labels or {}),
            bands=band_rules,
            choices={str(name): dict(words) for name, words in (choices or {}).items()},
            help_texts=dict(help_texts or {}),
            display={str(band): dict(hint) for band, hint in (display or {}).items()},
        )
        return function

    return mark(func) if func is not None else mark


# ---- the registry ---------------------------------------------------------------


class ProcessRegistry:
    """The processes a graph may call, by id. Core's library and plugins' are discovered on first use."""

    def __init__(self):
        self._entries: dict[str, ProcessEntry] = {}
        self._discovered = False
        self._lock = threading.Lock()

    def register(self, marked) -> ProcessEntry:
        """Register a function marked with :func:`process` (or its entry)."""
        entry = getattr(marked, "process_entry", marked)
        if not isinstance(entry, ProcessEntry):
            raise ProcessRefused(f"{marked!r} is not marked with @process")
        if entry.id in NEVER_REGISTERED:
            raise ProcessRefused(f"{entry.id} is never registered")
        taken = self._entries.get(entry.id)
        if taken is not None and taken.implementation is not entry.implementation:
            raise ProcessRefused(f"Process id {entry.id!r} is already taken")
        self._entries[entry.id] = entry
        return entry

    def _register_module(self, module) -> None:
        for value in vars(module).values():
            entry = getattr(value, "process_entry", None)
            if isinstance(entry, ProcessEntry) and entry.implementation is value:
                try:
                    self.register(entry)
                except ProcessRefused:
                    logger.error("%s: %s is refused", module.__name__, entry.id, exc_info=True)

    def _discover(self) -> None:
        if self._discovered:
            return
        with self._lock:
            if self._discovered:
                return
            from django.conf import settings

            from georiva.core.plugins import import_plugin_module

            for name in CORE_MODULES:
                self._register_module(importlib.import_module(name))
            for plugin in getattr(settings, "GEORIVA_PLUGIN_NAMES", []) or []:
                module = import_plugin_module(plugin, PROCESSES_MODULE, logger, "processes")
                if module is not None:
                    self._register_module(module)
            self._discovered = True

    def get(self, process_id: str) -> ProcessEntry | None:
        self._discover()
        return self._entries.get(process_id)

    def __contains__(self, process_id: str) -> bool:
        return self.get(process_id) is not None

    def catalogue(self) -> list[ProcessEntry]:
        """Every registered process, by group in palette order, then label."""
        self._discover()
        order = list(Group)
        return sorted(self._entries.values(), key=lambda e: (order.index(e.group), e.label.lower(), e.id))

    def executable(self, run):
        """openEO's registry for one run: each process, with ``run`` given to those that take it."""
        from openeo_pg_parser_networkx import Process
        from openeo_pg_parser_networkx import ProcessRegistry as OpenEORegistry

        self._discover()
        executable = OpenEORegistry()
        for entry in self._entries.values():
            implementation = entry.implementation
            if entry.takes_run:
                implementation = functools.partial(implementation, run)
            defaulted = {p["name"] for p in entry.parameters if not entry.takes_none(p["name"])}
            implementation = resolving_parameters(implementation, defaulted)
            if entry.reducer:
                implementation = _with_dimension(implementation)
            executable[entry.id] = Process(spec=entry.spec, implementation=implementation)
        return executable


#: The registry every product runs against.
process_registry = ProcessRegistry()


# ---- how the parser calls a process ----------------------------------------------


def resolving_parameters(implementation: Callable, defaulted=frozenset()) -> Callable:
    """``implementation`` as the parser calls it.

    The parser hands each process its arguments as given in the graph: an argument
    that names a parameter (``{"from_parameter": "data"}``) — of the enclosing
    callback, or of the graph itself — arrives as a ``ParameterReference``, and the
    parameters' values arrive as ``named_parameters``. This resolves the one against
    the other and passes on only the arguments ``implementation`` takes — none of
    ``defaulted`` given no value (``None``), for which its default stands.
    """
    from openeo_pg_parser_networkx.pg_schema import ParameterReference

    accepted = inspect.signature(implementation).parameters
    takes_any = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in accepted.values())

    defaulted = {k for k in defaulted if k in accepted and accepted[k].default is not inspect.Parameter.empty}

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
        kwargs = {k: v for k, v in kwargs.items() if v is not None or k not in defaulted}
        return implementation(*args, **kwargs)

    return called


def _with_dimension(implementation: Callable) -> Callable:
    """A reducer reads the dimension it reduces from its callback's parameters."""

    @functools.wraps(implementation)
    def called(*args, named_parameters=None, **kwargs):
        kwargs.setdefault("dimension", (named_parameters or {}).get("dimension"))
        return implementation(*args, named_parameters=named_parameters, **kwargs)

    return called
