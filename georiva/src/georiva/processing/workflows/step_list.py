"""A workflow as a list of steps that can be changed (ADR 0066 §24).

A product's graph is openEO JSON; the builder shows and changes it as a **list of
steps**: each step reads the one before it, the first loads a dataset, the last is
the output. A step that combines with a second dataset (an anomaly with its normal,
one field less another) holds that dataset's own steps as its **lane**, a list of the
same kind. There is no other wiring.

:func:`parse` reads a graph as such a list, or raises :class:`NotAList` saying why it
is not one — a step read by two others, a formula of its own, a process not
registered — and such a graph is shown read-only. :func:`build` writes a list back
as a graph, every step reading the one before it, keeping all else each node holds,
so a graph read and written unchanged is the same graph. :func:`add`, :func:`remove`
and :func:`move` change one; :func:`palette` is what may be added, and
:func:`problems` says, in words, what does not fit.

Which of a process's parameters other steps feed is its metadata
(``ProcessEntry.step_inputs``): the first is the step before it, a second is its lane.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field

from django.utils.translation import gettext as _

from georiva.geoprocessing.areas import CELLS

from . import refs
from . import run as workflow
from .processes import Field, Group, Kind, ProcessEntry, process_registry

LOAD = "load_collection"
REDUCE = "reduce_dimension"
#: The dimension a reduction offered by the palette is over.
TIME = "t"
#: The key of a palette entry reducing over time by a reducer: ``reduce:mean``.
REDUCE_PREFIX = "reduce:"
#: The product's argument saying how many periods each output reads (ADR 0066 §9); a step whose window is
#: that many periods (``Field.LOOKBACK``) is bound to it.
LOOKBACK = "lookback"
#: The steps drawing areas and cleaning them up, and the clean-up's sizes: each changes nothing at 0.
AREAS, CLEAN_UP = "contour_areas", "clean_polygons"
CLEAN_UP_SIZES = ("close_km", "min_area_km2", "simplify_km")


class NotAList(ValueError):
    """A graph the step list cannot show as a list: it is shown read-only, and says why."""


class StepRefused(ValueError):
    """A change the step list does not make, in words."""


@dataclass
class Step:
    node_id: str
    node: dict
    entry: ProcessEntry
    #: The steps of the second dataset it combines with, when it takes one.
    lane: list = field(default_factory=list)

    @property
    def process_id(self) -> str:
        return self.node.get("process_id", "")

    @property
    def arguments(self) -> dict:
        return self.node.get("arguments", {})

    @property
    def main_input(self) -> str | None:
        inputs = self.entry.step_inputs
        return inputs[0] if inputs else None

    @property
    def lane_input(self) -> str | None:
        inputs = self.entry.step_inputs
        return inputs[1] if len(inputs) > 1 else None

    @property
    def loads(self) -> bool:
        return self.entry.accepts == Kind.NONE

    def given_number(self, name: str | None, arguments: dict | None) -> bool:
        """Whether its input ``name`` is a number, written in the step or in the product's ``arguments``,
        where a dataset may be (``field - 273.15``)."""
        if name is None or not self.entry.takes_number(name):
            return False
        return refs.number_of(self.arguments.get(name), arguments) is not None

    @property
    def label(self) -> str:
        return step_label(self.node)


def step_label(node: dict) -> str:
    """A step in words: its process's label, or for a reduction over time, "Mean over time"."""
    process_id = node.get("process_id", "")
    reducer = _reducer_of(node)
    if reducer is not None:
        entry = process_registry.get(reducer)
        return _("%(reducer)s over time") % {"reducer": entry.label if entry else reducer}
    entry = process_registry.get(process_id)
    return entry.label if entry is not None and entry.label else process_id


def _reducer_of(node: dict) -> str | None:
    """The reducer of a reduction over time by one reducer (``reduce_dimension`` over ``t`` by ``mean``)."""
    if node.get("process_id") != REDUCE:
        return None
    arguments = node.get("arguments", {})
    callback = arguments.get("reducer")
    if arguments.get("dimension") != TIME or not isinstance(callback, dict):
        return None
    inner = callback.get("process_graph") or {}
    if len(inner) != 1:
        return None
    only = next(iter(inner.values()))
    entry = process_registry.get(only.get("process_id", ""))
    if entry is None or not entry.reducer or not refs.is_parameter_ref(only.get("arguments", {}).get("data"), "data"):
        return None
    return entry.id


def _has_callback(value) -> bool:
    if isinstance(value, dict):
        return "process_graph" in value or any(_has_callback(v) for v in value.values())
    if isinstance(value, list):
        return any(_has_callback(v) for v in value)
    return False


def _checked(node_id: str, node: dict) -> ProcessEntry:
    """The registered process of ``node``, raising :class:`NotAList` for one a list cannot hold."""
    process_id = node.get("process_id", "")
    entry = process_registry.get(process_id)
    if entry is None:
        raise NotAList(
            _("Step %(step)s calls %(process)s, which is not available here.")
            % {
                "step": node_id,
                "process": process_id,
            }
        )
    inputs = entry.step_inputs
    if len(inputs) > 2:
        raise NotAList(_("%(label)s combines more than two datasets.") % {"label": step_label(node)})
    for name, value in node.get("arguments", {}).items():
        if _has_callback(value) and not (process_id == REDUCE and name == "reducer" and _reducer_of(node)):
            raise NotAList(_("%(label)s computes with a formula of its own.") % {"label": step_label(node)})
        if name in inputs:
            if not refs.node_of(value) and list(refs.nodes_read(value)):
                raise NotAList(
                    _("%(label)s reads other steps in a way a list cannot show.") % {"label": step_label(node)}
                )
        elif list(refs.nodes_read(value)):
            raise NotAList(
                _("%(label)s reads another step through its %(name)s.")
                % {
                    "label": step_label(node),
                    "name": name,
                }
            )
    return entry


def parse(graph: dict) -> list[Step]:
    """``graph`` as its main list of steps, each holding its lane. Raises :class:`NotAList`."""
    nodes = workflow.nodes(graph)
    if not nodes:
        return []
    entries = {node_id: _checked(node_id, node) for node_id, node in nodes.items()}
    results = [node_id for node_id, node in nodes.items() if node.get("result")]
    if len(results) != 1:
        raise NotAList(_("It has %(n)s outputs, not one.") % {"n": len(results)})
    placed: set[str] = set()

    def lane_ending(last: str) -> list[Step]:
        chain, current = [], last
        while current is not None:
            if current not in nodes:
                raise NotAList(_("A step reads step %(step)s, which is not there.") % {"step": current})
            if current in placed:
                raise NotAList(_("%(label)s is read by more than one step.") % {"label": step_label(nodes[current])})
            placed.add(current)
            chain.append(current)
            inputs = entries[current].step_inputs
            current = refs.node_of(nodes[current].get("arguments", {}).get(inputs[0])) if inputs else None
        steps = []
        for node_id in reversed(chain):
            step = Step(node_id, copy.deepcopy(nodes[node_id]), entries[node_id])
            if step.lane_input is not None:
                second = refs.node_of(step.arguments.get(step.lane_input))
                step.lane = lane_ending(second) if second is not None else []
            steps.append(step)
        return steps

    steps = lane_ending(results[0])
    unread = [node_id for node_id in nodes if node_id not in placed]
    if unread:
        raise NotAList(_("%(label)s is read by no later step.") % {"label": step_label(nodes[unread[0]])})
    return steps


def is_list(graph: dict) -> bool:
    try:
        parse(graph)
    except NotAList:
        return False
    return True


def build(steps: list[Step], graph: dict | None = None) -> dict:
    """``steps`` as a graph: each step reading the one before it, a lane's last step its step's second
    input, the main list's last the output. All else a node holds is kept."""
    out: dict = {}

    def place(lane: list[Step]) -> str | None:
        previous = None
        for step in lane:
            node = copy.deepcopy(step.node)
            node.pop("result", None)
            arguments = node.setdefault("arguments", {})
            wired = [(step.main_input, previous)]
            if step.lane_input is not None:
                wired.append((step.lane_input, place(step.lane)))
            for name, source in wired:
                if name is None:
                    continue
                if source is not None:
                    arguments[name] = {"from_node": source}
                elif refs.node_of(arguments.get(name)) is not None:
                    del arguments[name]
            out[step.node_id] = node
            previous = step.node_id
        return previous

    last = place(steps)
    if last is not None:
        out[last]["result"] = True
    kept = graph if isinstance(graph, dict) and "process_graph" in graph else {}
    return {**{k: v for k, v in kept.items() if k != "process_graph"}, "process_graph": out}


# ---- finding a step, changing the list ----------------------------------------------------


def every_step(steps: list[Step]):
    for step in steps:
        yield step
        yield from every_step(step.lane)


def find(steps: list[Step], node_id: str) -> tuple[list[Step], int]:
    """``(the list holding step node_id, its position in it)``."""
    for i, step in enumerate(steps):
        if step.node_id == node_id:
            return steps, i
        try:
            return find(step.lane, node_id)
        except LookupError:
            continue
    raise LookupError(node_id)


def lane(steps: list[Step], key: str) -> list[Step]:
    """The list ``key`` names: ``""`` the main one, a step's id that step's lane."""
    if not key:
        return steps
    try:
        held, i = find(steps, key)
    except LookupError:
        raise StepRefused(_("There is no such step.")) from None
    if held[i].lane_input is None:
        raise StepRefused(_("%(label)s combines with no second dataset.") % {"label": held[i].label})
    return held[i].lane


def _new_id(steps: list[Step], graph: dict, base: str) -> str:
    taken = set(workflow.nodes(graph)) | {s.node_id for s in every_step(steps)}
    found, n = base, 1
    while found in taken:
        n += 1
        found = f"{base}_{n}"
    return found


@dataclass(frozen=True)
class PaletteEntry:
    """One thing the builder offers to add (ADR 0066 §24)."""

    key: str
    label: str
    summary: str
    group: Group
    entry: ProcessEntry
    #: A reduction over time's reducer (``mean``); "" for any other.
    reducer: str = ""

    @property
    def loads(self) -> bool:
        return self.entry.accepts == Kind.NONE and not self.reducer

    @property
    def accepts(self) -> Kind:
        return Kind.RASTER if self.reducer else self.entry.accepts

    @property
    def produces(self) -> Kind:
        return Kind.RASTER if self.reducer else self.entry.produces


def palette() -> list[PaletteEntry]:
    """What the builder offers, in its groups' order: each process the registry offers in its palette,
    a reducer as a reduction over time by it ("Mean over time"). Other processes run but are not offered."""
    found = []
    for entry in process_registry.catalogue():
        if not entry.palette:
            continue
        if entry.reducer:
            label = _("%(reducer)s over time") % {"reducer": entry.label}
            found.append(PaletteEntry(f"{REDUCE_PREFIX}{entry.id}", label, entry.summary, entry.group, entry, entry.id))
        else:
            found.append(PaletteEntry(entry.id, entry.label, entry.summary, entry.group, entry))
    return found


def palette_entry(key: str) -> PaletteEntry | None:
    return next((e for e in palette() if e.key == key), None)


def _new_node(offered: PaletteEntry, run_mode: str, *, arriving: bool) -> dict:
    """A step as the palette makes it: a load bound to what its run mode gives, a reduction over time,
    or a process with each value its run mode gives bound to it, and every other left to be chosen."""
    if offered.reducer:
        reducer = {"process_id": offered.reducer, "arguments": {"data": {"from_parameter": "data"}}, "result": True}
        return {
            "process_id": REDUCE,
            "arguments": {"dimension": TIME, "reducer": {"process_graph": {offered.reducer: reducer}}},
        }
    arguments: dict = {}
    if offered.entry.id == LOAD:
        from ..products import run_modes

        rules = run_modes.rules(run_mode)
        span, forecast_run = rules.span_parameter, rules.run_parameter
        arguments = {"id": "", "bands": []}
        if rules.reads_arrivals and not arriving:
            span = None
        arguments["temporal_extent"] = {"from_parameter": span} if span else None
        if forecast_run:
            arguments["reference_time"] = {"from_parameter": forecast_run}
    else:
        for parameter in offered.entry.parameters:
            kind = offered.entry.field(parameter["name"])
            if kind == Field.GIVEN:
                arguments[parameter["name"]] = {"from_parameter": parameter["name"]}
            elif kind == Field.LOOKBACK:
                arguments[parameter["name"]] = {"from_parameter": LOOKBACK}
    return {"process_id": offered.entry.id, "arguments": arguments}


def where_it_fits(steps: list[Step], lane_key: str, at: int, offered: PaletteEntry) -> str:
    """Why ``offered`` may not go at ``at`` in the list ``lane_key`` names, in words; "" when it may."""
    held = lane(steps, lane_key)
    at = max(0, min(at, len(held)))
    if offered.loads:
        if at != 0 or (held and held[0].loads):
            return _("Load dataset starts a list of steps; this one already has its data.")
        return ""
    if at == 0:
        return _("Every step needs data before it: add Load dataset first.")
    before = held[at - 1]
    gives = before.entry.produces if not _reducer_of(before.node) else Kind.RASTER
    if offered.accepts == Kind.RASTER and gives == Kind.VECTOR:
        return _("It takes a field, and %(label)s before it gives areas.") % {"label": before.label}
    if offered.accepts == Kind.VECTOR and gives != Kind.VECTOR:
        return _("It takes areas: add Areas above or below thresholds before it.")
    return ""


def add(graph: dict, key: str, *, lane_key: str = "", at: int | None = None, run_mode: str = "fixed"):
    """``(graph, the new step's id)``: ``graph`` with the palette's ``key`` added at ``at`` (the end, when
    ``None``) of the list ``lane_key`` names."""
    steps = parse(graph)
    offered = palette_entry(key)
    if offered is None:
        raise StepRefused(_("That step is not offered."))
    held = lane(steps, lane_key)
    at = len(held) if at is None else max(0, min(int(at), len(held)))
    refused = where_it_fits(steps, lane_key, at, offered)
    if refused:
        raise StepRefused(refused)
    arriving = not lane_key and not any(
        s.node_id
        for s in every_step(steps)
        if s.process_id == LOAD and refs.is_parameter_ref(s.arguments.get("temporal_extent"), "period")
    )
    node = _new_node(offered, run_mode, arriving=arriving)
    node_id = _new_id(steps, graph, offered.reducer or offered.entry.id.removesuffix("_collection"))
    held.insert(at, Step(node_id, node, process_registry.get(node["process_id"])))
    return build(steps, graph), node_id


def remove(graph: dict, node_id: str) -> dict:
    """``graph`` without step ``node_id``, and the steps of its lane."""
    steps = parse(graph)
    try:
        held, i = find(steps, node_id)
    except LookupError:
        raise StepRefused(_("There is no such step.")) from None
    held.pop(i)
    return build(steps, graph)


def move(graph: dict, node_id: str, *, up: bool) -> dict:
    """``graph`` with step ``node_id`` moved one place up or down its list. A load stays first."""
    steps = parse(graph)
    try:
        held, i = find(steps, node_id)
    except LookupError:
        raise StepRefused(_("There is no such step.")) from None
    j = i - 1 if up else i + 1
    if not 0 <= j < len(held):
        raise StepRefused(_("%(label)s cannot move further.") % {"label": held[i].label})
    if held[i].loads or held[j].loads:
        raise StepRefused(_("Load dataset stays first: every other step needs data before it."))
    held[i], held[j] = held[j], held[i]
    return build(steps, graph)


# ---- what does not fit --------------------------------------------------------------------------


@dataclass(frozen=True)
class Problem:
    """What does not fit, in words; ``node_id`` the step it is about, "" the whole list."""

    message: str
    node_id: str = ""


def numbers(steps: list[Step], prefix: str = "") -> dict[str, str]:
    """Each step's number as the list shows it: 1, 2, and 2.1 for the first of step 2's lane."""
    found = {}
    for i, step in enumerate(steps, 1):
        number = f"{prefix}{i}"
        found[step.node_id] = number
        found.update(numbers(step.lane, f"{number}."))
    return found


#: Parameters a run mode or a variant gives the graph as it runs: never asked, never missing.
GIVEN_PARAMETERS = frozenset({"range", "run", "window", "days", "period", LOOKBACK})


def only_read(before: dict, graph: dict, arguments: dict, variants: dict) -> tuple[dict, dict]:
    """``(arguments, variants)`` without what no step of ``graph`` reads any more: every variant, whose values
    would each make the same output, with its values; and every argument a step of ``before`` read. What the
    run mode gives stays."""
    named = workflow.parameters_named(graph)
    unread = (workflow.parameters_named(before) | set(variants)) - named
    return (
        {name: value for name, value in arguments.items() if name not in unread - GIVEN_PARAMETERS},
        {name: becomes for name, becomes in variants.items() if name in named},
    )


def _missing(value) -> bool:
    return value is None or value == "" or value == []


def _grid(variable):
    """The grid ``variable``'s latest Asset is read on (``Grid.as_read``): size, CRS and edges; ``None`` when it
    records none."""
    from georiva.core.grids import latest_asset

    latest = latest_asset(variable) if variable is not None else None
    if latest is None or latest.grid is None:
        return None
    grid = latest.grid.as_read
    return grid.width, grid.height, grid.crs, tuple(round(float(edge), 6) for edge in grid.bounds)


def problems(steps: list[Step], *, arguments=None, variants=None, inputs=(), run_mode=None) -> list[Problem]:
    """What in ``steps`` will not run, each in words: a step without data, areas where a field is taken,
    a value not chosen, a window other than the lookback, a running total undone that is none, two fields
    on different grids. A number may stand where a dataset does (``field - 273.15``). ``inputs`` are the
    product's ``ProductInput``, saying what each load reads."""
    arguments, variants = arguments or {}, variants or {}
    by_node = {entry.node_id: entry for entry in inputs}
    numbered = numbers(steps)
    found: list[Problem] = []
    if not steps:
        return [Problem(_("There are no steps yet: start with Load dataset."))]

    def first_load(held: list[Step]):
        return by_node.get(held[0].node_id) if held and held[0].loads else None

    def check(held: list[Step]) -> None:
        previous = None
        for step in held:
            label = step.label
            if step.loads or (previous is None and step.given_number(step.main_input, arguments)):
                pass
            elif previous is None:
                found.append(
                    Problem(
                        _("%(label)s needs data before it: add Load dataset first.") % {"label": label}, step.node_id
                    )
                )
            else:
                gives = Kind.RASTER if _reducer_of(previous.node) else previous.entry.produces
                takes = step.entry.accepts
                if takes == Kind.RASTER and gives == Kind.VECTOR:
                    found.append(
                        Problem(
                            _("%(label)s takes a field, and step %(n)s, %(before)s, gives areas.")
                            % {"label": label, "n": numbered[previous.node_id], "before": previous.label},
                            step.node_id,
                        )
                    )
                elif takes == Kind.VECTOR and gives != Kind.VECTOR:
                    found.append(
                        Problem(
                            _("%(label)s takes areas: add Areas above or below thresholds before it.")
                            % {"label": label},
                            step.node_id,
                        )
                    )
            found.extend(_values_missing(step, arguments, variants))
            found.extend(_lookback_mismatch(step, arguments, run_mode))
            if previous is not None and previous.loads and step.process_id == "deaccumulate":
                read = by_node.get(previous.node_id)
                variable = getattr(read, "variable", None)
                if variable is not None and not variable.can_be_undone:
                    found.append(
                        Problem(
                            _("Undo running total takes a running total; %(name)s is not one.")
                            % {"name": variable.name},
                            step.node_id,
                        )
                    )
            if step.lane_input is not None:
                if not step.lane and step.given_number(step.lane_input, arguments):
                    pass
                elif not step.lane:
                    found.append(
                        Problem(
                            _("%(label)s combines with a second dataset: add its steps, starting with Load dataset.")
                            % {"label": label},
                            step.node_id,
                        )
                    )
                else:
                    check(step.lane)
                    found.extend(_grids_differ(step, first_load(held), first_load(step.lane)))
            previous = step

    check(steps)
    return found


def advice(steps: list[Step], arguments=None) -> list[Problem]:
    """What a step does that may not be expected of it, in words. It refuses nothing, unlike :func:`problems`:
    a clean-up whose sizes change areas drawn as whole cells may be just what is wanted."""

    def given(step, name) -> list:
        """The values of a step's argument, written in it or in the product's ``arguments``: one, or a variant's."""
        value = step.arguments.get(name)
        parameter = refs.parameter_of(value)
        value = value if parameter is None else (arguments or {}).get(parameter)
        return value if isinstance(value, list) else [value]

    found, whole_cells = [], False
    for step in steps:
        found += advice(step.lane, arguments)
        if step.process_id == AREAS:
            whole_cells = CELLS in given(step, "outline")
        elif step.process_id == CLEAN_UP and whole_cells and any(any(given(step, size)) for size in CLEAN_UP_SIZES):
            message = _(
                "These areas are whole cells. Closing gaps adds cells that are not at the level, and dropping small "
                "parts or simplifying can lose the smallest areas, such as an alert of a single cell. Set them to 0 "
                "to keep exactly the cells."
            )
            found.append(Problem(message, step.node_id))
    return found


def values_missing(graph: dict, arguments=None, variants=None, run_mode=None) -> list[Problem]:
    """Each value a step of ``graph`` — a list or not — needs and is not given, or a window other than the
    product's lookback, in words."""
    found = []
    for node_id, node in workflow.nodes(graph).items():
        entry = process_registry.get(node.get("process_id", ""))
        if entry is not None and entry.id != LOAD:
            step = Step(node_id, node, entry)
            found.extend(_values_missing(step, arguments or {}, variants or {}))
            found.extend(_lookback_mismatch(step, arguments or {}, run_mode))
    return found


def _periods(count) -> str:
    return _("%(n)s period") % {"n": count} if count == 1 else _("%(n)s periods") % {"n": count}


def _lookback_mismatch(step: Step, arguments: dict, run_mode) -> list[Problem]:
    """A window of ``step`` (``Field.LOOKBACK``) other than the product's lookback: its output would read
    one count of periods and total, say, another. When it names none, its run mode's default (one run per
    arrival reads 1; another has nothing to match)."""
    from ..products import run_modes

    lookback = arguments.get(LOOKBACK)
    if lookback is None:
        lookback = run_modes.rules(run_mode).default_lookback
    if lookback is None:
        return []
    found = []
    for parameter in step.entry.parameters:
        name = parameter["name"]
        if step.entry.field(name) != Field.LOOKBACK:
            continue
        value = step.arguments.get(name)
        if refs.is_parameter_ref(value):
            value = arguments.get(value["from_parameter"]) if value["from_parameter"] != LOOKBACK else lookback
        if value is None or value == lookback:
            continue
        message = _(
            "%(label)s adds up %(size)s, but each output reads %(lookback)s of its data: "
            "make them one lookback, on When it runs."
        ) % {"label": step.label, "size": _periods(value), "lookback": _periods(lookback)}
        found.append(Problem(message, step.node_id))
    return found


def _values_missing(step: Step, arguments: dict, variants: dict) -> list[Problem]:
    found = []
    for parameter in step.entry.parameters:
        name = parameter["name"]
        kind = step.entry.field(name)
        if kind in (Field.STEP, Field.HIDDEN, Field.GIVEN, Field.LOOKBACK):
            continue
        value = step.arguments.get(name)
        bound = refs.parameter_of(value)
        if bound is not None:
            if bound in GIVEN_PARAMETERS or bound in variants:
                continue
            if bound not in arguments:
                value = None
            else:
                value = arguments[bound]
            missing = _missing(value)
        elif kind == Field.YEARS:
            missing = False  # no span: all of it
        else:
            missing = _missing(value) and not parameter.get("optional")
        if not missing:
            continue
        if kind == Field.DATASET:
            message = _("Choose the dataset %(label)s reads.") % {"label": step.label}
        else:
            what = step.entry.label_of(name).lower()
            message = _("Choose %(what)s for %(label)s.") % {"what": what, "label": step.label}
        found.append(Problem(message, step.node_id))
    return found


def _grids_differ(step: Step, first, second) -> list[Problem]:
    if first is None or second is None or first.collection is None or second.collection is None:
        return []
    one_variable, other_variable = getattr(first, "variable", None), getattr(second, "variable", None)
    if one_variable == other_variable:
        return []
    one, other = _grid(one_variable), _grid(other_variable)
    if one is None or other is None or one == other:
        return []
    names = (first.collection.name, second.collection.name)
    if first.collection.pk == second.collection.pk:
        names = (one_variable.name, other_variable.name)
    return [
        Problem(
            _("%(label)s combines two fields on one grid, but %(a)s and %(b)s are on different grids.")
            % {"label": step.label, "a": names[0], "b": names[1]},
            step.node_id,
        )
    ]
