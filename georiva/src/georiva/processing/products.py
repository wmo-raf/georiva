"""Derived products: created, published and run through the Derivation Engine (ADR 0066).

A product is data (``models.DerivedProduct``): its own openEO graph, its fixed
arguments and a run mode. This module is everything done to one:

- :func:`new_product` makes a draft, giving each ``load_collection`` the unit it
  reads in — the Variable's served unit at that moment, kept in the graph and so in
  the digest; a later served-unit change does not change what the product makes.
- :func:`edit` changes it: a product never published as it stands, a published
  one in its **draft**, the live version running as it was until the draft is
  published (:func:`publish`) or discarded (:func:`discard_draft`).
- :func:`plan` says what publishing would do, and :func:`publish` does it: a
  changed digest makes every output stale, so the next run rebuilds them; changed
  variant values only add the new units and retract the outputs of those removed.
- :func:`delete` removes it, keeping its outputs as plain data or retracting them.
- :func:`run_units` runs its units — all, or those chosen — through the engine, inline
  or one task each on ``georiva-processing``. ``rebuild`` takes the digest-change
  path for an unchanged product.

The engine runs products: :class:`ProductUnits` is a product as the engine sees
it, found by its engine type (``product:<pk>``) through :func:`product_units`, so
the sweeps, the input-deletion redispatch and the per-unit task reach a live
product's units. The engine owns the run lock, readiness, idempotency (input
checksums and the digest), the COG, the Item, lineage and retraction; the product
brings its units, their inputs and the graph that computes their output.
Publishing and retracting an output are recorded as ``ProductOutputPublished``
and ``ProductOutputRetracted``.

Run modes (ADR 0066 §9):

- ``fixed``: one unit, over its ``range`` argument (``[start, end)``, ISO 8601),
  whose Item's time is the range's start; the graph reads the range as the
  parameter ``range``. It runs when it is published, or by hand.
- ``per_run``: a unit per closed run of the forecast it reads and per 24-hour
  window of that run, consecutive from the run's start, for its ``days`` argument
  (5 when it names none); the graph reads the run as the parameter ``run`` (its
  reference time) and the window as ``window`` (``[start, end]``); its Item's time
  is the window's end and its reference time the run's. A run's closing runs its
  units (``on_run_closed``).
- ``per_arrival``: one unit per period of one input, run as each period arrives.
  The input is the one ``load_collection`` whose temporal extent is the parameter
  ``period``; a unit gives it that period's instant, and its Item has that time.
  Ingestion publishing a period (``items_published``) and the engine making one
  (``unit_completed``) both reach :func:`on_published`, which queues the units of
  every live product the period arrives for, and wakes the parked units of every
  product reading what was published. Publishing such a product runs it for every
  period already there. Its ``lookback`` argument reads the arriving input over a
  **window** of that many periods, the unit's own the last (a 3-dekad total): the
  unit is ready once every period of its window is there, and a period arriving
  runs every unit whose window it is in (:func:`arrival_units`).

**Recompute follows lineage** (ADR 0066 §13). A published Item that outputs were
made from — a corrected period, a normal made again — makes those outputs stale,
found by their ``DerivationLink``, and they are made again as a changed digest makes
them (:func:`mark_linked_outputs_stale`). What is made again is published in turn,
so a correction runs down a chain of products.

A product's result is a field, written as a COG, or areas (``workflows.areas``),
written as one GeoJSON asset clipped as vectors to its catalog's boundary.

**Variants** (ADR 0066 §10) are list-valued arguments that multiply the units: one
unit per combination of their values, each run with one value of each. A variant is
recorded in ``DerivedProduct.variants`` as what it becomes. ``items`` in the one
output collection is for a value that says the output's time — a calendar slot
(``georiva.geoprocessing.slots``): its Item is timed at the slot's start in the
baseline's first year, a storage key only, and says its slot and baseline in
``georiva:slot`` and ``georiva:baseline`` (§17). Any other variant makes separate
``collections``, one per value (an absolute and a relative anomaly, whose units
differ): the collection's address name is the product's with the value added
(:func:`variant_collection`). A variant's values are not in the digest: changing
them adds the new units and retracts the removed, and rebuilds no other.
"""

from __future__ import annotations

import copy
import itertools
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import numpy as np
from django.core.exceptions import ValidationError
from django.db import transaction
from django.utils import timezone

from georiva.geoprocessing import periods as calendar_periods
from georiva.geoprocessing import slots

from . import lineage
from .units import OutputAsset, OutputItem, ResolvedInput, unit_hash
from .workflows import load, refs
from .workflows import run as workflow

logger = logging.getLogger(__name__)

#: The argument a fixed product's range is in, and the graph parameter it is read as.
RANGE = "range"

#: A per-run unit's run and window, as the graph's parameters read them; and how many days of windows.
RUN = "run"
WINDOW = "window"
DAYS = "days"
DEFAULT_DAYS = 5
WINDOW_HOURS = 24
#: The process a running total is undone with, and the one summing it over a window.
UNDO_RUNNING_TOTAL = "deaccumulate"
WINDOW_STATISTIC = "window_statistic"

#: What a variant becomes: Items in the product's one output collection, or a collection each.
VARIANT_ITEMS = "items"
VARIANT_COLLECTIONS = "collections"
#: The parameter a per-arrival product's arriving input is loaded by: one period's instant.
PERIOD = "period"
#: How long a period's instant is: an arriving input is loaded over ``[time, time + this)``.
PERIOD_INSTANT = timedelta(seconds=1)
#: The argument saying how many periods a per-arrival product's arriving input is read over, its own the
#: last (1 when it names none); and the most it may.
LOOKBACK = "lookback"
MAX_LOOKBACK = 120

#: The processes whose ``slot`` names the calendar slot they read; an input load is read for that slot only.
SLOT_PROCESSES = ("slot_normal", "spi_fit")
#: The processes matching each period to its calendar slot in these inputs: each is read for that slot only.
SLOT_MATCHING = {"slot_anomaly": ("normal",), "spi": ("alpha", "beta", "prob_zero")}
#: The format of an output of areas.
GEOJSON = "geojson"
#: The dimension a result of several fields holds them along (openEO's), each written as a Variable.
BANDS = "bands"


# ---- creating, publishing --------------------------------------------------------


def fill_load_units(graph: dict, organisation, arguments: dict | None = None) -> dict:
    """``graph`` with each ``load_collection`` that names no unit given its Variable's served unit."""
    filled = dict(graph)
    nodes = dict(workflow.nodes(graph))
    bound = workflow.load_nodes(graph, _parameters_known(graph, arguments))
    for node_id, node_arguments in bound.items():
        if node_arguments.get("units"):
            continue
        collection = load.find_collection(organisation, node_arguments["id"])
        variable = load.find_variable(collection, node_arguments.get("bands"))
        node = dict(nodes[node_id])
        node["arguments"] = {**node.get("arguments", {}), "units": variable.unit.symbol}
        nodes[node_id] = node
    if "process_graph" in filled:
        filled["process_graph"] = nodes
        return filled
    return nodes


def _parameters_known(graph: dict, arguments: dict | None) -> dict:
    """The product's arguments, with any other parameter a load names standing as ``None``."""
    known = dict(arguments or {})
    for node in workflow.nodes(graph).values():
        for value in node.get("arguments", {}).values():
            if refs.is_parameter_ref(value):
                known.setdefault(value["from_parameter"], None)
    return known


def new_product(
    *,
    organisation,
    name: str,
    slug: str,
    graph: dict,
    output_variable: str,
    arguments: dict | None = None,
    output_catalog=None,
    run_mode=None,
    variants: dict | None = None,
    description: str = "",
    into=None,
):
    """A draft product of ``organisation``, each load given the unit it reads in; or ``into``, a draft
    never published, made that product instead (the wizard's draft, as its answers change)."""
    from .models import DerivedProduct

    fields = {
        "organisation": organisation,
        "name": name,
        "slug": slug,
        "description": description,
        "graph": fill_load_units(graph, organisation, arguments),
        "arguments": dict(arguments or {}),
        "run_mode": run_mode or DerivedProduct.RunMode.FIXED,
        "variants": dict(variants or {}),
        "output_catalog": output_catalog,
        "output_variable": output_variable,
    }
    if into is None:
        return DerivedProduct.objects.create(**fields)
    if into.published_digest:
        raise ValueError(f"{into.name} is published: it is changed through its draft")
    for name_, value in fields.items():
        setattr(into, name_, value)
    into.draft = None
    into.save()
    return into


def collection_id(organisation, collection) -> str:
    """How a ``load_collection`` of ``organisation`` names ``collection``: by catalog and
    collection slug for its own, with the owner's slug first for another's (ADR 0066 §16)."""
    own = f"{collection.catalog.slug}/{collection.slug}"
    if collection.catalog.organisation_id == organisation.pk:
        return own
    return f"{collection.catalog.organisation.slug}/{own}"


def read_variable(graph: dict, node_id: str, organisation, variable) -> dict:
    """``graph`` with its ``load_collection`` step ``node_id`` reading ``variable``, in the unit
    it is served in now. A step already reading it is left as it is, unit and all."""
    graph = copy.deepcopy(graph)
    node = workflow.nodes(graph)[node_id]
    if node.get("process_id") != "load_collection":
        raise ValueError(f"Step {node_id!r} loads no dataset")
    arguments = node.setdefault("arguments", {})
    wanted = collection_id(organisation, variable.collection)
    if arguments.get("id") == wanted and arguments.get("bands") == [variable.slug] and arguments.get("units"):
        return graph
    arguments.update({"id": wanted, "bands": [variable.slug], "units": variable.unit.symbol})
    return graph


def read_product(graph: dict, node_id: str, organisation, product) -> dict:
    """``graph`` with its ``load_collection`` step ``node_id`` reading what ``product`` makes: its output
    collection and Variable, in the unit its output is in — known before it first runs, from its workflow.

    A product making several fields (``output_bands``) is read one band at a time: the step
    keeps the band it names, else reads the first."""
    if any(becomes == VARIANT_COLLECTIONS for becomes in (product.variants or {}).values()):
        raise ValueError(f"{product.name} makes several collections: a step reads one")
    catalog = output_catalog(product)
    if catalog is None:
        raise ValueError(f"{product.name} has no catalog to make its output in")
    graph = copy.deepcopy(graph)
    node = workflow.nodes(graph)[node_id]
    if node.get("process_id") != "load_collection":
        raise ValueError(f"Step {node_id!r} loads no dataset")
    own = f"{catalog.slug}/{product.slug}"
    wanted = own if product.organisation_id == organisation.pk else f"{product.organisation.slug}/{own}"
    arguments = node.setdefault("arguments", {})
    bands = output_bands(product)
    named = list(arguments.get("bands") or [])
    band = named[0] if len(named) == 1 and named[0] in bands else bands[0]
    arguments.update({"id": wanted, "bands": [band], "units": output_units(product, band)})
    return graph


def output_bands(product) -> list[str]:
    """The Variables ``product`` writes in each output Item: one field's, its ``output_variable``; or each
    band of a result of several (a fitted distribution's parameters), by the band's name."""
    entry = _result_process(product.graph)
    if entry is not None and entry.bands:
        return list(entry.bands)
    return [product.output_variable]


def _result_process(graph: dict):
    """The registered process of ``graph``'s result step, or ``None``."""
    from .workflows.processes import process_registry

    node = workflow.nodes(graph).get(workflow.result_node(graph) or "", {})
    return process_registry.get(node.get("process_id", ""))


def output_units(product, band: str | None = None) -> str:
    """The unit ``product``'s output — or its ``band``, for one of several — is in: its output Variable's,
    once made; before, what its workflow gives, followed from the unit each load reads in through each
    step's unit rule (a band's own, at the result)."""
    from georiva.core.models import Variable
    from georiva.core.unit_utils import difference_unit

    from .workflows.processes import UnitRule, process_registry

    slug = band or product.output_variable
    if product.output_collection_id is not None:
        made = Variable.objects.filter(collection_id=product.output_collection_id, slug=slug)
        made = made.select_related("unit").first()
        if made is not None:
            return made.unit.symbol
    nodes = workflow.nodes(product.graph)
    loads = workflow.load_nodes(product.graph, _parameters_known(product.graph, product.arguments))

    result = workflow.result_node(product.graph) or ""

    def units_of(node_id, seen=()):
        if node_id in seen or node_id not in nodes:
            raise ValueError(f"The unit of {product.name}'s output cannot be followed")
        node = nodes[node_id]
        if node.get("process_id") == "load_collection":
            return loads[node_id].get("units") or ""
        entry = process_registry.get(node.get("process_id", ""))
        rule = entry.units if entry is not None else UnitRule.SAME
        if node_id == result and band and entry is not None and band in entry.bands:
            rule = entry.bands[band]
        if rule == UnitRule.DIMENSIONLESS:
            return "dimensionless"
        data = node.get("arguments", {}).get("data")
        if not refs.is_node_ref(data):
            raise ValueError(f"The unit of {product.name}'s output cannot be followed")
        found = units_of(data["from_node"], (*seen, node_id))
        return difference_unit(found) if rule == UnitRule.DIFFERENCE else found

    found = units_of(result)
    if not found:
        raise ValueError(f"The unit of {product.name}'s output cannot be followed")
    return found


def running_totals(graph: dict, inputs: list) -> list:
    """The inputs (``ProductInput``) read as a running total since the run's start whose step
    nothing undoes: the wizard suggests *Undo running total* for each (ADR 0066 §24)."""
    found = []
    graph_nodes = workflow.nodes(graph)
    for entry in inputs:
        variable = entry.variable
        if variable is None or variable.statistic_window != "run_start":
            continue
        reads_it = {"from_node": entry.node_id}
        readers = [node for node in graph_nodes.values() if node.get("arguments", {}).get("data") == reads_it]
        if not any(node.get("process_id") == UNDO_RUNNING_TOTAL for node in readers):
            found.append(entry)
    return found


def undo_running_total(graph: dict, arguments: dict, node_id: str) -> tuple[dict, dict]:
    """``(graph, arguments)`` with the running total ``node_id`` loads undone before anything reads it.

    Every step reading ``node_id`` reads the amounts per step instead; a window over them
    sums them, since what fell over a window is the sum of what fell over its steps.
    """
    graph = copy.deepcopy(graph)
    arguments = dict(arguments or {})
    graph_nodes = workflow.nodes(graph)
    if graph_nodes.get(node_id, {}).get("process_id") != "load_collection":
        raise ValueError(f"Step {node_id!r} loads no dataset")
    new_id = f"{node_id}_undone"
    while new_id in graph_nodes:
        new_id += "_"
    for node in graph_nodes.values():
        node_arguments = node.get("arguments", {})
        if not refs.is_node_ref(node_arguments.get("data"), node_id):
            continue
        node_arguments["data"] = {"from_node": new_id}
        if node.get("process_id") == WINDOW_STATISTIC:
            statistic = node_arguments.get("statistic")
            if refs.is_parameter_ref(statistic):
                arguments[statistic["from_parameter"]] = "sum"
            else:
                node_arguments["statistic"] = "sum"
    graph_nodes[new_id] = {
        "process_id": UNDO_RUNNING_TOTAL,
        "description": "What fell over each step, the running total undone",
        "arguments": {"data": {"from_node": node_id}},
    }
    return graph, arguments


def from_template(
    template,
    *,
    organisation,
    name: str,
    slug: str,
    inputs: dict,
    arguments: dict | None = None,
    output_catalog=None,
    description: str = "",
    graph: dict | None = None,
    variants: dict | None = None,
    into=None,
):
    """A draft product of ``organisation`` made from ``template`` (ADR 0066 §1).

    ``inputs`` is the Variable each of the template's inputs reads, by its step's id —
    or, for an input another product makes (``made_by``), that product;
    ``arguments`` the values of the workflow's parameters, over the template's
    suggestions. The product owns a copy of the workflow: a later version of the
    template changes nothing here.

    ``graph`` is the template's workflow as it was changed on the way (its steps
    added to, moved or removed; ADR 0066 §24), its datasets already chosen. A product
    started from an empty list has a template with no workflow and no inputs.
    ``variants`` are its variants as they were changed on the way, the template's by default.
    ``into`` is a draft never published to make it into instead of a new one (``new_product``).
    """
    from .models import DerivedProduct

    if graph is None:
        missing = [i.label for i in template.inputs if i.node not in inputs]
        if missing:
            raise ValueError(f"Choose the data for: {', '.join(missing)}")
        graph = template.graph()
        for node_id, chosen in template.filled(inputs).items():
            if isinstance(chosen, DerivedProduct):
                graph = read_product(graph, node_id, organisation, chosen)
            else:
                graph = read_variable(graph, node_id, organisation, chosen)
    first = inputs.get(template.inputs[0].node) if template.inputs else None
    if first is None:
        first = next((chosen for chosen in inputs.values() if not isinstance(chosen, DerivedProduct)), None)
    product = new_product(
        organisation=organisation,
        name=name,
        slug=slug,
        description=description or template.summary,
        graph=graph,
        arguments={**template.arguments, **(arguments or {})},
        output_catalog=output_catalog,
        run_mode=template.run_mode,
        variants=template.variants if variants is None else variants,
        output_variable=template.display.get("output_variable") or (first.slug if first else slug),
        into=into,
    )
    product.template = template.id
    product.save(update_fields=["template"])
    return product


def _range(product) -> tuple[datetime, datetime]:
    value = (product.arguments or {}).get(RANGE)
    if not isinstance(value, list | tuple) or len(value) != 2 or not all(value):
        raise ValidationError(f"A fixed product names its range: '{RANGE}': [start, end], not {value!r}")
    try:
        start, end = (load._instant(end) for end in value)
    except ValueError as e:
        raise ValidationError(f"The range {value!r} is not two ISO 8601 times") from e
    if not start < end:
        raise ValidationError(f"The range {value!r} ends before it starts")
    return start, end


def _first_input_collection(product):
    """The first collection the product reads that is there: its arriving input's first, if it has one."""
    loads = workflow.load_nodes(product.graph, _parameters_known(product.graph, product.arguments))
    arriving = _period_loads(product.graph)
    for node_id in [*arriving, *(n for n in loads if n not in arriving)]:
        try:
            return load.find_collection(product.organisation, loads[node_id]["id"])
        except load.CollectionNotFound:
            continue
    return None


def output_catalog(product):
    """Where the product's output collection is created: its chosen catalog, else
    the first input's, when that is the organisation's own (ADR 0066 §14)."""
    if product.output_catalog_id:
        return product.output_catalog
    first = _first_input_collection(product)
    if first is not None and first.catalog.organisation_id == product.organisation_id:
        return first.catalog
    return None


def validate(product) -> None:
    """Raise ``ValidationError`` with every reason ``product`` cannot run."""
    errors = []
    try:
        product.digest()
    except workflow.UnknownProcess as e:
        errors.append(str(e))
    try:
        loads = workflow.load_nodes(product.graph, _parameters_known(product.graph, product.arguments))
    except ValueError as e:
        errors.append(str(e))
        loads = {}
    if not loads:
        errors.append("The workflow loads no dataset")
    for node_id, arguments in loads.items():
        if not arguments.get("units"):
            errors.append(f"Step {node_id!r} names no unit to read {arguments.get('id')!r} in")
        try:
            load.find_variable(load.find_collection(product.organisation, arguments.get("id")), arguments.get("bands"))
        except load.CollectionNotFound as e:
            if maker_of(product.organisation, arguments.get("id")) in (None, product):
                errors.append(str(e))
        except ValueError as e:
            errors.append(str(e))
    errors.extend(run_mode(product).problems(product))
    errors.extend(_variant_problems(product))
    errors.extend(message for message in _step_problems(product) if message not in errors)
    errors.extend(_matched_lookback_problems(product))
    if problem := lineage.cycle_problem(product):
        errors.append(problem)
    if product.output_collection_id is None and not errors:
        catalog = output_catalog(product)
        if catalog is None:
            errors.append("Name a catalog of this organisation for the output: no input is in one")
        elif catalog.organisation_id != product.organisation_id:
            errors.append("The output catalog is another organisation's")
    if errors:
        raise ValidationError(errors)


def _step_problems(product) -> list[str]:
    """What does not fit in a workflow that is a list of steps, in the words the step list says it
    (ADR 0066 §24); a workflow that is not one is checked by running it."""
    from .workflows import step_list

    try:
        steps = step_list.parse(product.graph)
    except step_list.NotAList:
        # Not a list: each step still takes every value it needs (levels to draw areas at, say).
        found = step_list.values_missing(product.graph, product.arguments, product.variants, product.run_mode)
    else:
        found = step_list.problems(
            steps,
            arguments=product.arguments,
            variants=product.variants,
            inputs=inputs(product),
            run_mode=product.run_mode,
        )
    return [problem.message for problem in found]


def _matched_lookback_problems(product) -> list[str]:
    """A product matching each period to what another product made for its slot (an index to its fit, an
    anomaly to its normal) reads that many periods as the other was made from: an SPI-3 reads three months as
    its fit was fitted to 3-month totals. Checked where the other product names a lookback."""
    matched = set()
    for node in workflow.nodes(product.graph).values():
        for name in SLOT_MATCHING.get(node.get("process_id"), ()):
            read = node.get("arguments", {}).get(name)
            if refs.is_node_ref(read):
                matched.add(read["from_node"])
    if not matched:
        return []
    problems = []
    for entry in inputs(product):
        maker = entry.maker
        if entry.node_id not in matched or maker is None or maker == product:
            continue
        if LOOKBACK not in (maker.arguments or {}) or maker in [m for m, _ in problems]:
            continue
        theirs, ours = lookback(maker), lookback(product)
        if theirs != ours:
            problems.append(
                (
                    maker,
                    f"{product.name} reads {_periods(ours)} of its data, but {maker.name} is made from totals over "
                    f"{_periods(theirs)}: give both one lookback",
                )
            )
    return [message for _, message in problems]


def _periods(count) -> str:
    return f"{count} period" if count == 1 else f"{count} periods"


def lookback(product) -> int:
    """How many periods a per-arrival product reads its arriving input over, the unit's own the last."""
    return (product.arguments or {}).get(LOOKBACK, 1)


def _lookback_problems(product) -> list[str]:
    count = lookback(product)
    if not refs.bounded_int(count, 1, MAX_LOOKBACK):
        return [f"A product reads its arriving dataset over 1 to {MAX_LOOKBACK} periods, not {count!r}"]
    collection, _ = arrival_collection(product)
    if count > 1 and collection is not None and not calendar_periods.steppable(collection.time_resolution):
        return [
            f"A product reading {count} periods of {collection.name} counts back through its periods: its time "
            f"resolution ({collection.get_time_resolution_display() or 'none'}) has none of a fixed length"
        ]
    return []


def window(product, period) -> list[tuple[datetime, datetime]]:
    """The periods a per-arrival unit for ``period`` reads, oldest first, its own the last."""
    moment = load._instant(period)
    count = lookback(product)
    if count == 1:
        return [(moment, moment + PERIOD_INSTANT)]
    collection, _ = arrival_collection(product)
    return calendar_periods.window(moment, count, collection.time_resolution if collection else "")


def _period_loads(graph: dict) -> list[str]:
    """The ``load_collection`` steps whose temporal extent is the arriving period."""
    return sorted(
        node_id
        for node_id, node in workflow.nodes(graph).items()
        if node.get("process_id") == "load_collection"
        and refs.is_parameter_ref(node.get("arguments", {}).get("temporal_extent"), PERIOD)
    )


def _variant_problems(product) -> list[str]:
    arguments = product.arguments or {}
    problems = []
    for name, becomes in sorted((product.variants or {}).items()):
        values = arguments.get(name)
        if not isinstance(values, list) or not values:
            problems.append(f"The variant {name!r} names no list of values in the product's arguments")
            continue
        if becomes == VARIANT_COLLECTIONS:
            names = [_value_slug(name, value) for value in values]
            if len(set(names)) != len(names):
                problems.append(f"The values of {name!r} make two collections of one address name")
        elif not run_mode(product).variant_items and becomes == VARIANT_ITEMS:
            problems.append(f"Each arriving period is an Item of its own: {name!r} can make collections only")
        elif becomes != VARIANT_ITEMS:
            problems.append(f"The variant {name!r} becomes {becomes!r}: Items or collections")
        elif not all(slots.is_slot(value) for value in values):
            problems.append(f"Each value of {name!r} is a calendar slot, to make Items in one collection")
        elif len({value["resolution"] for value in values}) > 1:
            problems.append(f"The calendar slots of {name!r} are of one resolution")
    if len(_slot_variants(product)) > 1:
        problems.append("One variant says an output's calendar slot, not several")
    return problems


def _days(product) -> int:
    return (product.arguments or {}).get(DAYS) or DEFAULT_DAYS


def _per_run_problems(product) -> list[str]:
    problems = []
    days = (product.arguments or {}).get(DAYS, DEFAULT_DAYS)
    if not refs.bounded_int(days, 1, 30):
        problems.append(f"A product run per forecast run makes 1 to 30 days of windows, not {days!r}")
    if not _run_loads(product.graph):
        problems.append("A product run per forecast run loads a forecast one run at a time: no step reads the run")
    for node_id in _run_loads(product.graph):
        arguments = workflow.load_nodes(product.graph, _parameters_known(product.graph, product.arguments))[node_id]
        try:
            collection = load.find_collection(product.organisation, arguments.get("id"))
        except load.CollectionNotFound:
            continue
        if not collection.is_forecast:
            problems.append(
                f"A product run per forecast run reads a forecast; step {node_id!r} reads {collection.name}, "
                "which is not"
            )
    return problems


def _run_loads(graph: dict) -> list[str]:
    """The ``load_collection`` steps that read the unit's forecast run (``reference_time`` from ``run``)."""
    return sorted(
        node_id
        for node_id, node in workflow.nodes(graph).items()
        if node.get("process_id") == "load_collection"
        and refs.is_parameter_ref(node.get("arguments", {}).get("reference_time"), RUN)
    )


def _slot_variants(product) -> list[str]:
    """The variants whose values are the calendar slot of the output Item."""
    return sorted(name for name, becomes in (product.variants or {}).items() if becomes == VARIANT_ITEMS)


@dataclass
class PublishPlan:
    """What publishing a product does (ADR 0066 §12)."""

    #: The digest it is published at.
    digest: str
    #: It was never published: every unit runs.
    first: bool
    #: Its digest changed: every output is made again.
    rebuild: bool
    #: The units that run.
    run: list
    #: The units whose outputs are withdrawn: no longer made.
    retract: list


def plan(product) -> PublishPlan:
    """What publishing ``product`` — its draft, if it has one — would do. Raises
    ``ValidationError`` with every reason it cannot be published."""
    target = edited(product)
    validate(target)
    digest = target.digest()
    wanted = units(target)
    if not product.published_digest:
        return PublishPlan(digest, first=True, rebuild=False, run=wanted, retract=[])
    rebuild = digest != product.published_digest
    kept = {unit_hash(unit) for unit in wanted}
    made = _made_units(product)
    retract = [unit for unit in made if unit_hash(unit) not in kept]
    if rebuild:
        return PublishPlan(digest, first=False, rebuild=True, run=wanted, retract=retract)
    live = {unit_hash(unit) for unit in units(product)}
    added = [unit for unit in wanted if unit_hash(unit) not in live]
    return PublishPlan(digest, first=False, rebuild=False, run=added, retract=retract)


def _made_units(product) -> list[dict]:
    """The units of ``product`` with an output, as the engine recorded them."""
    from .models import DerivationRun

    runs = DerivationRun.objects.filter(engine_type=product.engine_type, produced_item__isnull=False)
    return [run.unit_key for run in runs.order_by("pk")]


def publish(product) -> PublishPlan:
    """Validate ``product`` and make it — its draft, if it has one — live at its digest (ADR 0066 §12).

    A changed digest makes every output stale; the next run rebuilds them, and an
    output no unit makes any more is retracted. Changed variant values only
    retract the outputs of the removed units; the new ones are the plan's to run.
    """
    from .models import DerivedProduct

    planned = plan(product)
    target = edited(product)
    with transaction.atomic():
        product.graph, product.arguments, product.variants = target.graph, target.arguments, target.variants
        product.draft = None
        product.published_digest = planned.digest
        product.published_versions = workflow.process_versions(product.graph)
        product.published_at = timezone.now()
        product.state = DerivedProduct.State.LIVE
        product.save()
        if planned.rebuild:
            mark_outputs_stale(product)
        # The outputs of the units gone first, recorded with their unit; then any other output
        # no unit makes any more (a range that moved).
        _retract_units(product, planned.retract)
        if not planned.first:
            _retract_unmade(product)
    return planned


# ---- the draft beside the live version ------------------------------------------------


def has_draft(product) -> bool:
    """Whether ``product`` has edits waiting to be published."""
    return product.draft is not None


def edited(product):
    """``product`` as it is once its draft is published: itself when it has none.

    A copy, never saved: only :func:`publish` makes a draft live.
    """
    if product.draft is None:
        return product
    shown = copy.copy(product)
    shown.graph = product.draft["graph"]
    shown.arguments = product.draft["arguments"]
    shown.variants = product.draft.get("variants", product.variants)
    shown.draft = None
    return shown


def edit(product, *, graph=None, arguments=None, variants=None) -> None:
    """Change ``product``'s workflow, its arguments or its variants (which arguments multiply its units).

    A product never published changes as it stands. A published one keeps
    running as it was published: the change goes into its draft, which a later
    change adds to, and which goes away when edited back to the live version.
    """
    current = edited(product)
    graph = current.graph if graph is None else graph
    arguments = current.arguments if arguments is None else arguments
    variants = (current.variants or {}) if variants is None else variants
    if not product.published_digest:
        product.graph, product.arguments, product.variants, product.draft = graph, arguments, variants, None
    elif (graph, arguments, variants) == (product.graph, product.arguments, product.variants or {}):
        product.draft = None
    else:
        product.draft = {"graph": graph, "arguments": arguments, "variants": variants}
    product.save(update_fields=["graph", "arguments", "variants", "draft", "modified"])


def discard_draft(product) -> None:
    """Drop ``product``'s draft: the live version is all there is again."""
    product.draft = None
    product.save(update_fields=["draft", "modified"])


def mark_outputs_stale(product) -> int:
    """Every output of ``product`` is computed again on its next run, whatever its inputs did."""
    from georiva.core.models import Item

    stale = 0
    for item in Item.objects.filter(collection__in=output_collections(product)):
        properties = dict(item.properties or {})
        derivation = dict(properties.get("derivation") or {})
        derivation["input_hash"] = ""
        properties["derivation"] = derivation
        item.properties = properties
        item.save(update_fields=["properties"])
        stale += 1
    return stale


def _retract_unmade(product) -> None:
    """Withdraw the outputs no unit of ``product`` makes any more (a fixed range that moved)."""
    from georiva.core.models import Item
    from georiva.events.context import ensure_context

    made = {}
    for unit in units(product):
        made.setdefault(variant_collection(product, unit)[0], set()).add(_output_key(product, unit))
    with ensure_context(actor="system:products", organisation_id=product.organisation_id):
        for collection in output_collections(product):
            kept = made.get(collection.slug, set())
            found = Item.objects.filter(collection=collection)
            for item in [item for item in found if (item.time, item.reference_time) not in kept]:
                record_retracted(product, {}, item)
                Item.objects.filter(pk=item.pk).delete_locked()


def _retract_units(product, gone: list) -> None:
    """Withdraw the outputs of the units no longer made, and forget their runs, so no sweep makes them again."""
    from georiva.core.models import Item
    from georiva.events.context import ensure_context

    from .models import DerivationRun

    hashes = [unit_hash(unit) for unit in gone]
    if not hashes:
        return
    runs = DerivationRun.objects.filter(engine_type=product.engine_type, unit_hash__in=hashes)
    with ensure_context(actor="system:products", organisation_id=product.organisation_id):
        for found in runs.select_related("produced_item__collection__catalog"):
            item = found.produced_item
            if item is not None:
                record_retracted(product, found.unit_key, item)
                Item.objects.filter(pk=item.pk).delete_locked()
        runs.delete()


def changed_since_published(product) -> bool:
    """Whether publishing ``product`` again changes it: it has a draft, or its live version changed
    otherwise than by a later version of a process it calls — which it follows by itself
    (:func:`follow_process_versions`)."""
    if not product.published_digest:
        return False
    if has_draft(product):
        return True
    try:
        return product.digest() != product.published_digest and not _only_versions_changed(product)
    except workflow.UnknownProcess:
        return True


def _only_versions_changed(product) -> bool:
    """Whether ``product``'s digest differs from its published one only because a process it calls has a
    later version: its graph, arguments and variants are as published."""
    if not product.published_digest or not product.published_versions:
        return False
    try:
        current = product.digest()
    except workflow.UnknownProcess:
        return False
    return current != product.published_digest and (
        product.digest(versions=product.published_versions) == product.published_digest
    )


def adopt_process_versions(product) -> bool:
    """Bring a live ``product`` whose only change is a later version of a process it calls to that
    version: published at its new digest, every output stale, so its next run makes each again
    (ADR 0066 §11). Whether it did."""
    from .models import DerivedProduct

    if product.state != DerivedProduct.State.LIVE or not _only_versions_changed(product):
        return False
    with transaction.atomic():
        product.published_digest = product.digest()
        product.published_versions = workflow.process_versions(product.graph)
        product.save(update_fields=["published_digest", "published_versions", "modified"])
        mark_outputs_stale(product)
    logger.info("%s calls a later version of a process: every output is made again", product)
    return True


def follow_process_versions(product, *, dispatch=True) -> bool:
    """Rebuild ``product`` if a process it calls changed and nothing else did: every unit with an output
    run again, whatever its run mode. Whether it did."""
    from .models import DerivationRun

    if not adopt_process_versions(product):
        return False
    made = _made_units(product)
    if made:
        with ensure_product_context(product):
            run_units(product, only=made, dispatch=dispatch, reason=DerivationRun.RetryReason.INPUT_STALE)
    return True


def follow_every_process_version(*, dispatch=True) -> int:
    """:func:`follow_process_versions` for every live product: the number rebuilt."""
    from .models import DerivedProduct

    rebuilt = 0
    for product in DerivedProduct.objects.filter(state=DerivedProduct.State.LIVE).select_related("organisation"):
        try:
            rebuilt += follow_process_versions(product, dispatch=dispatch)
        except Exception:  # one product that cannot run costs only itself
            logger.exception("Product %s could not follow its processes' versions", product.pk)
    return rebuilt


def delete(product, *, keep_outputs: bool) -> None:
    """Remove ``product`` (ADR 0066 §14).

    ``keep_outputs`` keeps its output collection and Items as plain data, written by
    no product; otherwise each output is retracted, recorded as such, and the
    collection goes with them. Its runs go either way.
    """
    from georiva.core.models import Item
    from georiva.events.context import ensure_context

    from .models import DerivationRun

    with transaction.atomic(), ensure_context(actor="system:products", organisation_id=product.organisation_id):
        for collection in output_collections(product):
            if keep_outputs:
                type(collection).objects.filter(pk=collection.pk).update(derived_by="")
                continue
            for item in Item.objects.filter(collection=collection).select_related("collection__catalog"):
                record_retracted(product, {}, item)
                Item.objects.filter(pk=item.pk).delete_locked()
            collection.delete()
        DerivationRun.objects.filter(engine_type=product.engine_type).delete()
        product.delete()


def start(product, *, reason="manual_rerun"):
    """Publish ``product`` and run its units, one task each on ``georiva-processing``.

    A fixed product runs when it is published (ADR 0066 §9); a republished one runs
    what its plan says. Raises ``ValidationError`` when it cannot be published.
    """
    planned = publish(product)
    if not planned.run:
        return []
    return run_units(product, only=planned.run, reason=reason)


def pause(product) -> None:
    """Stop ``product`` running, its outputs kept (ADR 0066 §12). Only a live product pauses."""
    from .models import DerivedProduct

    if product.state != DerivedProduct.State.LIVE:
        raise ValueError(f"{product.name} is not live")
    product.state = DerivedProduct.State.PAUSED
    product.save(update_fields=["state", "modified"])


def resume(product) -> None:
    """Make a paused ``product`` live again, at the digest it was published at."""
    from .models import DerivedProduct

    if product.state != DerivedProduct.State.PAUSED:
        raise ValueError(f"{product.name} is not paused")
    product.state = DerivedProduct.State.LIVE
    product.save(update_fields=["state", "modified"])


# ---- what a product reads, and who reads what it makes ------------------------------


@dataclass
class ProductInput:
    """One dataset a product reads: its ``load_collection`` step, and what that step finds."""

    node_id: str
    #: What the step says it reads, from the workflow ("The data to average"); may be "".
    description: str
    arguments: dict
    #: ``None`` when the organisation can no longer read it.
    collection: object = None
    variable: object = None
    problem: str = ""
    #: The product that writes it (or will, when it first runs), if one does.
    maker: object = None


def inputs(product) -> list[ProductInput]:
    """The datasets ``product`` reads, in its workflow's order."""
    found = []
    graph_nodes = workflow.nodes(product.graph)
    loads = workflow.load_nodes(product.graph, _parameters_known(product.graph, product.arguments))
    for node_id, arguments in loads.items():
        entry = ProductInput(node_id, graph_nodes[node_id].get("description", ""), arguments)
        try:
            entry.collection = load.find_collection(product.organisation, arguments.get("id"))
            entry.variable = load.find_variable(entry.collection, arguments.get("bands"))
        except (load.CollectionNotFound, ValueError) as e:
            entry.maker = maker_of(product.organisation, arguments.get("id"))
            if entry.maker is not None and entry.maker != product:
                entry.problem = f"Made by {entry.maker.name} when it first runs"
            else:
                entry.problem = str(e)
        else:
            entry.maker = producer_of(entry.collection)
        found.append(entry)
    return found


def output_collections(product):
    """The collections ``product`` writes: one, or one per value of a variant making collections."""
    from georiva.core.models import Collection

    return Collection.objects.filter(derived_by=product.engine_type).select_related("catalog").order_by("pk")


def producer_of(collection):
    """The product writing ``collection``, or ``None``."""
    from .models import DerivedProduct

    if collection is None:
        return None
    return DerivedProduct.for_origin(collection.derived_by or "")


def maker_of(organisation, collection_id):
    """The product of ``organisation`` that will write the collection ``collection_id`` names when it
    first runs — its output catalog and address name — or ``None``."""
    from .models import DerivedProduct

    try:
        ref = load.CollectionRef.parse(collection_id)
    except load.CollectionNotFound:
        return None
    if ref.organisation not in (None, organisation.slug):
        return None
    for product in DerivedProduct.objects.filter(organisation=organisation).select_related("output_catalog"):
        try:
            catalog = output_catalog(product)
        except (load.CollectionNotFound, ValueError):
            continue
        if catalog is not None and catalog.slug == ref.catalog and ref.collection in _output_slugs(product):
            return product
    return None


def _output_slugs(product) -> set[str]:
    return {variant_collection(product, unit)[0] for unit in _variant_combinations(product)}


def readers_of(collection, organisation) -> list:
    """The products of ``organisation`` that read ``collection``: its direct neighbours downstream."""
    from .models import DerivedProduct

    readers = []
    for product in DerivedProduct.objects.filter(organisation=organisation).select_related("organisation"):
        if any(entry.collection == collection for entry in inputs(product)):
            readers.append(product)
    return readers


# ---- units -------------------------------------------------------------------


def engine_type(product) -> str:
    return product.engine_type


def _variant_combinations(product) -> list[dict]:
    """``{"product": pk}`` with one value of each variant, for each combination of their values."""
    arguments = product.arguments or {}
    names = sorted(product.variants or {})
    combinations = itertools.product(*(arguments.get(name) or [] for name in names))
    return [{"product": product.pk, **dict(zip(names, values, strict=True))} for values in combinations]


def units(product, *, runs=None) -> list[dict]:
    """The product's units, each the identity of one output Item: one per combination of its variants' values;
    for a ``per_run`` product, per closed run (or each of ``runs``, reference times) and window of it; for a
    product run per arrival, per period already arrived."""
    return run_mode(product).units(product, _variant_combinations(product), runs=runs)


def why_no_units(product) -> str:
    """Why ``product`` has no unit yet, in words: what it waits for, or a variant naming no values."""
    waiting = run_mode(product).waiting_for(product)
    if waiting:
        return waiting
    if not _variant_combinations(product):
        return "It has no unit: a variant names no values."
    return ""


def run_windows(product, reference_time: datetime) -> list[dict]:
    """``{"run": …, "window": [start, end]}`` of each window of the run at ``reference_time``, in order."""
    start = load._instant(reference_time)
    found = []
    for day in range(_days(product)):
        begins = start + timedelta(hours=WINDOW_HOURS * day)
        ends = begins + timedelta(hours=WINDOW_HOURS)
        found.append({RUN: _iso(start), WINDOW: [_iso(begins), _iso(ends)]})
    return found


def _iso(moment: datetime) -> str:
    return load._instant(moment).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def run_collections(product) -> list:
    """The forecast collections whose runs ``product`` is run per."""
    loads = workflow.load_nodes(product.graph, _parameters_known(product.graph, product.arguments))
    found = []
    for node_id in _run_loads(product.graph):
        try:
            found.append(load.find_collection(product.organisation, loads[node_id].get("id")))
        except load.CollectionNotFound:
            continue
    return found


def closed_runs(product) -> list[datetime]:
    """The reference times of the runs ``product`` makes outputs of: those closed in every forecast it reads."""
    from georiva.ingestion.models import RunIngestion

    collections = run_collections(product)
    if not collections:
        return []
    closed = None
    for collection in collections:
        times = set(RunIngestion.closed(collection).values_list("reference_time", flat=True))
        closed = times if closed is None else closed & times
    return sorted(closed)


def arrival_collection(product):
    """The collection and Variable whose periods a per-arrival product runs for, or ``(None, None)``."""
    found = _period_loads(product.graph)
    if len(found) != 1:
        return None, None
    arguments = workflow.load_nodes(product.graph, _parameters_known(product.graph, product.arguments))[found[0]]
    try:
        collection = load.find_collection(product.organisation, arguments.get("id"))
        return collection, load.find_variable(collection, arguments.get("bands"))
    except (load.CollectionNotFound, ValueError):
        return None, None


def arrived(product, items=None) -> list[str]:
    """The periods (ISO 8601) of the arriving input a per-arrival product has: all, or those of ``items``."""
    collection, variable = arrival_collection(product)
    if collection is None:
        return []
    pairs = load.load_inputs(collection, variable)
    if items is not None:
        wanted = {item.pk for item in items}
        pairs = [(item, asset) for item, asset in pairs if item.pk in wanted]
    return sorted({item.time.isoformat() for item, _ in pairs})


def variant_collection(product, unit) -> tuple[str, str]:
    """``(address name, name)`` of the collection ``unit``'s output is in: the product's own, with each value
    of a variant that makes collections added — ``relative: true`` is ``<slug>-relative``, ``false`` adds
    nothing, any other value its own words."""
    slug, labels = [product.slug], []
    for name, becomes in sorted((product.variants or {}).items()):
        if becomes != VARIANT_COLLECTIONS or name not in unit:
            continue
        part = _value_slug(name, unit[name])
        if part:
            slug.append(part)
            labels.append(name.replace("_", " ") if unit[name] is True else str(unit[name]))
    name = f"{product.name} ({', '.join(labels)})" if labels else product.name
    return "-".join(slug), name


def _value_slug(name: str, value) -> str:
    from django.utils.text import slugify

    if value is True:
        return slugify(name)
    if value is False or value is None:
        return ""
    return slugify(str(value))


def unit_slot(product, unit) -> dict | None:
    """The calendar slot ``unit`` makes an Item of, if a variant says one."""
    for name in _slot_variants(product):
        if slots.is_slot(unit.get(name)):
            return unit[name]
    return None


def baseline(product) -> list[int]:
    """The years ``[first, last]`` a fixed product's range spans."""
    return slots.baseline_of(*_range(product))


def unit_parameters(product, unit: dict) -> dict:
    """The values of the graph's parameters for ``unit``: the fixed arguments, its variants' values,
    and a per-run unit's run and window."""
    parameters = dict(product.arguments or {})
    for name in [*(product.variants or {}), RUN, WINDOW]:
        if name in unit:
            parameters[name] = unit[name]
    if unit.get(PERIOD):
        # The window's first period up to the unit's own instant: a later period of the
        # window's last is not read.
        moment = load._instant(unit[PERIOD])
        first = window(product, moment)[0][0]
        parameters[PERIOD] = [first.isoformat(), (moment + PERIOD_INSTANT).isoformat()]
    return parameters


def unit_label(unit: dict) -> str:
    """How an operator names a unit: the first eight characters of its hash."""
    return unit_hash(unit)[:8]


def _output_key(product, unit) -> tuple[datetime, datetime | None]:
    """``(time, reference_time)`` of ``unit``'s output Item: a per-run unit's window end and run."""
    if WINDOW in unit:
        return load._instant(unit[WINDOW][1]), load._instant(unit[RUN])
    return _output_time(product, unit), None


def _output_time(product, unit) -> datetime:
    """The range's start; for a calendar slot, the slot's start in the baseline's first year (ADR 0066 §17);
    for an arriving period, its time."""
    if unit.get(PERIOD):
        return load._instant(unit[PERIOD])
    start = _range(product)[0]
    slot = unit_slot(product, unit)
    if slot is not None:
        return slots.start(slot, start.year)
    return start


def run_units(product, *, unit_labels=None, only=None, rebuild=False, dispatch=True, reason="manual_rerun"):
    """Run ``product``'s units — all, those whose label starts one of ``unit_labels``, or ``only`` those given.

    ``rebuild`` makes the outputs stale first, as a changed digest does. Raises
    ``ValueError`` when the product cannot run as it stands.
    """
    from .engine import run as run_engine
    from .models import DerivedProduct

    if product.state == DerivedProduct.State.DRAFT:
        raise ValueError(f"{product.name} is a draft; publish it first")
    if product.state == DerivedProduct.State.PAUSED:
        raise ValueError(f"{product.name} is paused")
    # A later version of a process it calls is followed: its outputs are stale, and made again.
    adopt_process_versions(product)
    if product.digest() != product.published_digest:
        raise ValueError(f"{product.name} has changed since it was published; publish it first")
    chosen = list(only) if only is not None else units(product)
    if unit_labels:
        chosen = [u for u in chosen if any(unit_hash(u).startswith(label) for label in unit_labels)]
        if not chosen:
            raise ValueError(f"{product.name} has no unit {', '.join(unit_labels)}")
    if rebuild:
        mark_outputs_stale(product)
    return run_engine(
        ProductUnits(product), {"units": chosen}, dispatch=dispatch, origin=product.engine_type, reason=reason
    )


def product_units(engine_type: str):
    """The engine's view of the live product ``engine_type`` names, or ``None``."""
    from .models import DerivedProduct

    product = DerivedProduct.for_origin(engine_type)
    if product is None or product.state != DerivedProduct.State.LIVE:
        return None
    return ProductUnits(product)


def organisation_for_origin(origin: str):
    """The organisation owning the product an origin names, or ``None``."""
    from .models import DerivedProduct

    product = DerivedProduct.for_origin(origin)
    return product.organisation_id if product else None


# ---- arrivals --------------------------------------------------------------------------


def on_published(collection, items, *, dispatch=True) -> int:
    """``items`` of ``collection`` were published — ingested, or made by a product: queue the units of every
    live product run per arrival that they are periods of, and wake the parked units of every live product
    reading ``collection`` (one that waited for a normal, say). Returns the number of units queued."""
    from .invocation import resurrect_not_ready_units
    from .models import DerivationRun, DerivedProduct

    queued = 0
    readers = []
    # What was made from what was published is made again first (ADR 0066 §13).
    stale = {}
    for product, found in mark_linked_outputs_stale(items):
        stale[product.pk] = {unit_hash(unit) for unit in found}
        queued += _run_units(product, found, dispatch=dispatch, reason=DerivationRun.RetryReason.INPUT_STALE)
    for product in DerivedProduct.objects.filter(state=DerivedProduct.State.LIVE).select_related("organisation"):
        try:
            reads = any(entry.collection == collection for entry in inputs(product))
        except Exception:  # one product that cannot be read never stops another's arrivals
            logger.exception("Cannot tell what product %s reads", product.pk)
            continue
        if not reads:
            continue
        readers.append(product)
        made_again = stale.get(product.pk, set())
        reached = run_mode(product).arrival_units(product, collection, items)
        arriving = [unit for unit in reached if unit_hash(unit) not in made_again]
        queued += _run_units(product, arriving, dispatch=dispatch, reason=DerivationRun.RetryReason.INPUT_ARRIVED)
    if readers:
        with ensure_product_context(readers[0]):
            resurrect_not_ready_units(
                dispatch=dispatch,
                origins=[product.engine_type for product in readers],
                reason=DerivationRun.RetryReason.INPUT_ARRIVED,
            )
    return queued


def _run_units(product, chosen, *, dispatch, reason) -> int:
    if not chosen:
        return 0
    if not _runnable(product):
        logger.warning("%s changed since it was published: its arrivals wait for it to be published", product)
        return 0
    with ensure_product_context(product):
        run_units(product, only=chosen, dispatch=dispatch, reason=reason)
    return len(chosen)


def _runnable(product) -> bool:
    """Whether ``product`` runs as it was published: live, and nothing it calls changed since."""
    from .models import DerivedProduct

    if product.state != DerivedProduct.State.LIVE:
        return False
    if follow_process_versions(product):
        return True
    try:
        return product.digest() == product.published_digest
    except workflow.UnknownProcess:
        return False


def arrival_units(product, items) -> list[dict]:
    """The units of a per-arrival product that ``items`` of its arriving input reach: each one's own, and
    those of the periods after it that are there, whose windows it is in (ADR 0066 §9)."""
    arriving = arrived(product, items)
    count = lookback(product)
    if count == 1 or not arriving:
        return units_for_periods(product, arriving)
    collection, variable = arrival_collection(product)
    reached = set(arriving)
    for period in arriving:
        after = calendar_periods.following(load._instant(period), count, collection.time_resolution)
        pairs = load.load_inputs(collection, variable, [after[0][0], after[-1][1]])
        reached.update(item.time.isoformat() for item, _ in pairs)
    return units_for_periods(product, reached)


def mark_linked_outputs_stale(items) -> list[tuple]:
    """Make stale every output of a live product made from any of ``items`` — found by its
    ``DerivationLink`` — and say whose units they are: ``[(product, [unit, …])]`` (ADR 0066 §13).

    Stale, each is made again on its unit's next run, as after a changed digest. A
    product paused, or changed since it was published, is left as it is: it makes
    nothing until it is published or resumed.
    """
    from georiva.core.models import Item

    from .models import DerivationLink, DerivationRun, DerivedProduct

    prefix = DerivedProduct.ORIGIN_PREFIX
    derived = DerivationLink.objects.filter(
        source_item__in=[item.pk for item in items], engine_type__startswith=prefix
    ).values("derived_item")
    runs = DerivationRun.objects.filter(produced_item__in=derived, engine_type__startswith=prefix)
    found = {}
    for engine_type in sorted(set(runs.values_list("engine_type", flat=True))):
        product = DerivedProduct.for_origin(engine_type)
        if product is None or not _runnable(product):
            continue
        chosen = list(runs.filter(engine_type=engine_type).order_by("pk"))
        for made in Item.objects.filter(pk__in=[r.produced_item_id for r in chosen]):
            properties = dict(made.properties or {})
            properties["derivation"] = {**(properties.get("derivation") or {}), "input_hash": ""}
            made.properties = properties
            made.save(update_fields=["properties"])
        found[engine_type] = (product, [r.unit_key for r in chosen])
    return list(found.values())


def units_for_periods(product, periods) -> list[dict]:
    """The units of a per-arrival product for each of ``periods`` (ISO 8601), its variants multiplied."""
    combinations = _variant_combinations(product)
    return [{**combination, PERIOD: period} for period in sorted(periods) for combination in combinations]


def ensure_product_context(product):
    """Run under a context owned by ``product``'s organisation: an active chain is continued, its owner set."""
    from dataclasses import replace

    from georiva.events.context import current_context, new_context, use_context

    active = current_context()
    if active is not None:
        return use_context(replace(active, organisation_id=product.organisation_id))
    return use_context(new_context(actor="system:products", organisation_id=product.organisation_id))


def on_items_published(sender, *, collection, items, **kwargs):
    """Receiver of ingestion's ``items_published``: best-effort, an arrival never fails an ingestion."""
    try:
        on_published(collection, items)
    except Exception:
        logger.exception("Running products for items published into %s failed", collection.pk)


def on_unit_completed(sender, *, item=None, event=None, **kwargs):
    """Receiver of the engine's ``unit_completed``: what a product made is an arrival too."""
    from contextlib import nullcontext

    from georiva.events.context import caused_by, current_context

    if item is None:
        return
    try:
        with caused_by(event) if event is not None and current_context() is not None else nullcontext():
            on_published(item.collection, [item])
    except Exception:
        logger.exception("Running products for item %s failed", item.pk)


def on_run_closed(sender, run, **kwargs) -> None:
    """A forecast run closed: run each live per-run product reading it for that run's windows (ADR 0066 §9).

    A run that reopens and closes again runs them again; unchanged outputs are skipped as current.
    """
    from georiva.events.context import ensure_context

    from .engine import run as run_engine
    from .models import DerivedProduct

    live = DerivedProduct.objects.filter(state=DerivedProduct.State.LIVE, run_mode=DerivedProduct.RunMode.PER_RUN)
    trigger = {"run_closed": {"collection": run.collection_id, "reference_time": _iso(run.reference_time)}}
    for product in live.select_related("organisation"):
        if run.collection_id not in {c.pk for c in run_collections(product)}:
            continue
        if not _runnable(product):
            logger.warning("%s changed since it was published: its runs wait for it to be published", product)
            continue
        with ensure_context(actor="system:products", organisation_id=product.organisation_id):
            try:
                run_engine(ProductUnits(product), trigger, origin=product.engine_type, reason="input_arrived")
            except Exception:
                # One product that cannot run costs only itself.
                logger.exception("Product %s could not run for the closed run %s", product.pk, run.pk)


# ---- run modes ----------------------------------------------------------------------


class RunModeRules:
    """What a run mode decides, in one place (ADR 0066 §9): what else it checks, which units it has and
    what it waits for, which loads its units read by run or period, which units an arrival or a closing
    run starts, and when a unit is ready. :func:`run_mode` gives a product's; ``fixed`` is this class."""

    #: Whether its outputs are forecasts, pruned with their runs.
    makes_forecasts = False
    #: Whether a variant may become Items in its one output collection.
    variant_items = True

    def problems(self, product) -> list[str]:
        try:
            _range(product)
        except ValidationError as e:
            return list(e.messages)
        return []

    def units(self, product, combinations: list[dict], *, runs=None) -> list[dict]:
        return combinations

    def waiting_for(self, product) -> str:
        """What it waits for before it has a unit, in words; empty when it waits for nothing."""
        return ""

    def run_loads(self, product) -> set[str]:
        return set()

    def period_loads(self, product) -> set[str]:
        return set()

    def closed_run_units(self, product, closed: dict) -> list[dict] | None:
        """The units a forecast run closing starts (``closed`` as the trigger says it); ``None``: none."""
        return None

    def arrival_units(self, product, collection, items) -> list[dict]:
        """The units ``items`` arriving in ``collection`` start."""
        return []

    def ready(self, product, unit: dict, resolved: dict, *, run_loads, period_loads) -> bool:
        """Whether ``unit`` may run, every required input present."""
        return True


class PerRun(RunModeRules):
    makes_forecasts = True

    def problems(self, product) -> list[str]:
        return _per_run_problems(product)

    def units(self, product, combinations, *, runs=None):
        if runs is None:
            runs = closed_runs(product)
        return [
            {**unit, **window} for unit in combinations for run in sorted(runs) for window in run_windows(product, run)
        ]

    def waiting_for(self, product) -> str:
        if not closed_runs(product):
            return "No run of its forecast has closed yet: it has nothing to make until one does."
        return ""

    def run_loads(self, product):
        return set(_run_loads(product.graph))

    def closed_run_units(self, product, closed):
        if closed.get("collection") not in {c.pk for c in run_collections(product)}:
            return []
        reference_time = load._instant(closed["reference_time"])
        if reference_time not in closed_runs(product):
            return []
        return units(product, runs=[reference_time])

    def ready(self, product, unit, resolved, *, run_loads, period_loads):
        """A window of a run is covered: the run holds its end, and its start (unless the start is the
        run's own, when nothing has fallen yet)."""
        if WINDOW not in unit:
            return True
        begins, ends = (load._instant(end) for end in unit[WINDOW])
        run_start = load._instant(unit[RUN])
        for node_id in run_loads:
            times = {item.time for item in resolved[node_id].items}
            if ends not in times or (begins != run_start and begins not in times):
                return False
        return True


class PerArrival(RunModeRules):
    variant_items = False

    def problems(self, product) -> list[str]:
        found = _period_loads(product.graph)
        if len(found) != 1:
            return [
                f"A product run for each arriving period loads one dataset by the parameter '{PERIOD}' "
                f"(temporal_extent), not {len(found)}"
            ]
        return _lookback_problems(product)

    def units(self, product, combinations, *, runs=None):
        return units_for_periods(product, arrived(product))

    def waiting_for(self, product) -> str:
        if not arrived(product):
            return "No period of its data has arrived yet: it has nothing to make until one does."
        return ""

    def period_loads(self, product):
        return set(_period_loads(product.graph))

    def arrival_units(self, product, collection, items):
        if arrival_collection(product)[0] != collection:
            return []
        return arrival_units(product, items)

    def ready(self, product, unit, resolved, *, run_loads, period_loads):
        """Every period of its lookback window there."""
        if not unit.get(PERIOD) or lookback(product) == 1:
            return True
        held = window(product, unit[PERIOD])
        for node_id in period_loads:
            times = [item.time for item in resolved[node_id].items]
            if not all(any(calendar_periods.holds(period, time) for time in times) for period in held):
                return False
        return True


_RUN_MODES = {"fixed": RunModeRules(), "per_run": PerRun(), "per_arrival": PerArrival()}


def run_mode(product) -> RunModeRules:
    """The rules of ``product``'s run mode."""
    return _RUN_MODES[product.run_mode]


# ---- the product as the engine sees it ----------------------------------------------


class ProductUnits:
    """A live product as the engine runs it: its units, their inputs, their output Item and the graph
    that computes it."""

    def __init__(self, product):
        self.product = product
        self.type = product.engine_type
        # The idempotency key of a unit is its input checksums and this (ADR 0066 §11).
        self.version = product.published_digest
        self.parameters = dict(product.arguments or {})
        self.slot_loads = _slot_loads(product.graph)
        self.slot_matched = _slot_matched_loads(product.graph)
        self.mode = run_mode(product)
        self.run_loads = self.mode.run_loads(product)
        self.period_loads = self.mode.period_loads(product)

    def readiness(self, unit, resolved) -> bool:
        """Every input present, and what its run mode asks besides (:meth:`RunModeRules.ready`)."""
        if not all(ri.present for ri in resolved.values() if ri.required):
            return False
        return self.mode.ready(
            self.product, unit or {}, resolved, run_loads=self.run_loads, period_loads=self.period_loads
        )

    def parameters_of(self, unit) -> dict:
        """The graph's parameters for ``unit``: the fixed arguments, and its one value of each variant."""
        return unit_parameters(self.product, unit or {})

    # -- units

    def candidate_units(self, trigger):
        # A fixed product runs when it is published or run by hand, never for an arrival;
        # a per-run product, besides, for a run that closed in a forecast it reads.
        trigger = trigger or {}
        closed = trigger.get("run_closed")
        found = self.mode.closed_run_units(self.product, closed) if closed else None
        if found is not None:
            return found
        return list(trigger.get("units") or [])

    # -- inputs

    def resolve_inputs(self, unit) -> dict[str, ResolvedInput]:
        resolved = {}
        unit = unit or {}
        parameters = _parameters_known(self.product.graph, self.parameters_of(unit))
        for node_id, arguments in workflow.load_nodes(self.product.graph, parameters).items():
            try:
                collection = load.find_collection(self.product.organisation, arguments["id"])
                variable = load.find_variable(collection, arguments.get("bands"))
                pairs = load.load_inputs(
                    collection, variable, arguments.get("temporal_extent"), arguments.get("reference_time")
                )
            except load.CollectionNotFound:
                # A collection gone, or no longer visible to the organisation: the input is absent.
                pairs = []
            slot = parameters.get(self.slot_loads.get(node_id, ""))
            if slots.is_slot(slot):
                # What the slot's process reads of it: lineage and readiness are of the slot's steps only.
                pairs = [(item, asset) for item, asset in pairs if _in_slot(item.time, slot)]
            if node_id in self.slot_matched and unit.get(PERIOD):
                # A normal matched to the period's calendar slot: only that slot's normal is read.
                moment = load._instant(unit[PERIOD])
                pairs = [(item, asset) for item, asset in pairs if _holds(item, moment)]
            if node_id in self.run_loads and WINDOW in (unit or {}):
                # What the window holds: its steps, and the step its start is (what a running total is undone from).
                begins, ends = (load._instant(end) for end in unit[WINDOW])
                pairs = [(item, asset) for item, asset in pairs if begins <= item.time <= ends]
            resolved[node_id] = ResolvedInput(
                node_id, required=True, items=[item for item, _ in pairs], assets=[asset for _, asset in pairs]
            )
        return resolved

    # -- output

    def outputs(self, unit) -> OutputItem:
        properties = {"georiva:product": self.product.slug}
        if unit.get(PERIOD):
            properties["georiva:period"] = unit[PERIOD]
        elif WINDOW in (unit or {}):
            properties["georiva:window"] = list(unit[WINDOW])
        else:
            start, end = _range(self.product)
            properties["georiva:range"] = [start.isoformat(), end.isoformat()]
        slot = unit_slot(self.product, unit)
        if slot is not None:
            properties.update({"georiva:slot": slot, "georiva:baseline": baseline(self.product)})
        time, reference_time = _output_key(self.product, unit)
        return OutputItem(
            collection=self.provision_collection(unit),
            time=time,
            reference_time=reference_time,
            properties=properties,
        )

    def provision_collection(self, unit=None):
        """The collection ``unit``'s output is in, created ``private`` the first time it is written
        (ADR 0066 §14). A product without a variant making collections has one, its ``output_collection``."""
        from georiva.core.models import Collection

        product = self.product
        slug, name = variant_collection(product, unit or {})
        one = slug == product.slug
        if one and product.output_collection_id is not None:
            return product.output_collection
        catalog = output_catalog(product)
        if catalog is None or catalog.organisation_id != product.organisation_id:
            raise ValueError(f"{product.name} has no catalog of its organisation to write its output in")
        with transaction.atomic():
            collection, _ = Collection.objects.get_or_create(
                catalog=catalog,
                slug=slug,
                defaults={
                    "name": name,
                    "description": product.description,
                    "visibility": Collection.Visibility.PRIVATE,
                    "derived_by": product.engine_type,
                    # A run's windows are forecasts: retention prunes them as it does the run.
                    "is_forecast": run_mode(product).makes_forecasts,
                },
            )
            if collection.derived_by != product.engine_type:
                raise ValueError(f"Collection {catalog.slug}/{collection.slug} is written by another product")
            if one:
                type(product).objects.filter(pk=product.pk).update(output_collection=collection)
                product.output_collection = collection
        return collection

    def output_variable(self, units: str, unit=None, band: str | None = None):
        """The output Variable — or that of ``band``, for a result of several fields — created in the
        result's unit the first time it is written."""
        from georiva.core.models import Unit, Variable

        found, _ = Unit.objects.get_or_create(symbol=units, defaults={"name": units})
        collection = self.provision_collection(unit)
        name = f"{collection.name}: {band}" if band else collection.name
        variable, _ = Variable.objects.get_or_create(
            collection=collection,
            slug=band or self.product.output_variable,
            defaults={"name": name, "source_unit": found, "unit": found},
        )
        if variable.source_unit_id != found.pk:
            raise ValueError(
                f"Output Variable {variable.slug!r} holds {variable.source_unit.symbol}; the workflow gives {units}"
            )
        return variable

    def transform(self, unit, resolved) -> list[OutputAsset]:
        from .workflows.areas import Areas

        session = next(iter(resolved.values())).session
        boundary = _catalog_boundary(self.provision_collection(unit).catalog)
        result = workflow.run_graph(
            self.product.graph,
            organisation=self.product.organisation,
            session=session,
            parameters=self.parameters_of(unit),
            boundary=_shape(boundary) if boundary is not None else None,
        )
        if isinstance(result, Areas):
            return [self._areas_asset(result, unit)]
        if "t" in result.dims and unit.get(PERIOD):
            # The period a unit run per arrival is for: the last of a lookback window.
            result = _at(result, unit[PERIOD])
        elif "t" in result.dims and result.sizes["t"] == 1:
            result = result.isel(t=0, drop=True)
        if BANDS in result.dims:
            # Several fields (a fitted distribution's parameters): a Variable each, in its own unit.
            band_units = result.attrs.get("band_units") or {}
            return [
                self._field_asset(result.sel({BANDS: band}, drop=True), band_units.get(str(band)), unit, str(band))
                for band in result[BANDS].values
            ]
        return [self._field_asset(result, result.attrs.get("units"), unit)]

    def _field_asset(self, result, units, unit=None, band=None) -> OutputAsset:
        if set(result.dims) != {"y", "x"}:
            dims = tuple(result.dims)
            raise ValueError(f"A product's result is one field (y, x), or several along bands, not {dims}")
        if not units:
            raise ValueError(f"The workflow's result says no unit{f' for {band}' if band else ''}")
        result = result.transpose("y", "x")
        array = np.asarray(result.values, dtype="float32")
        return OutputAsset(
            variable=self.output_variable(units, unit, band),
            array=array,
            bounds=_bounds(result),
            crs=result.attrs.get("crs", "EPSG:4326"),
            width=array.shape[1],
            height=array.shape[0],
        )

    def _areas_asset(self, result, unit=None) -> OutputAsset:
        """Areas as one GeoJSON asset, clipped as vectors as the catalog clips its rasters (ADR 0066 §18)."""
        catalog = self.provision_collection(unit).catalog
        boundary = _catalog_boundary(catalog)
        if boundary is not None and catalog.clip_mode != "none":
            from shapely.geometry import box

            shape = _shape(boundary) if catalog.clip_mode == "mask" else box(*boundary.bbox)
            result = result.clipped(shape)
        units = result.units
        if not units:
            raise ValueError("The workflow's result says no unit")
        return OutputAsset(
            variable=self.output_variable(units, unit),
            format=GEOJSON,
            document=result.feature_collection(),
            summary=result.summary(),
            bounds=result.bounds(),
            crs=result.attrs.get("crs", "EPSG:4326"),
        )

    # -- what the engine tells a product it did

    def published(self, unit, item, assets) -> None:
        record_published(self.product, unit, item, assets)

    def retracted(self, unit, item) -> None:
        record_retracted(self.product, unit, item)


def _at(result, period):
    """The step of ``result`` at ``period``'s time."""
    moment = np.datetime64(load._instant(period).astimezone(UTC).replace(tzinfo=None), "ns")
    found = np.flatnonzero(result["t"].values == moment)
    if not len(found):
        raise ValueError(f"The workflow's result holds no time step at the period {period}")
    return result.isel(t=int(found[0]), drop=True)


def _catalog_boundary(catalog):
    """The catalog's boundary (an ``AdminBoundary``), or ``None``."""
    return catalog.boundary if catalog.boundary_id is not None else None


def _shape(boundary):
    """A boundary's shape, as shapely."""
    from shapely import wkt

    return wkt.loads(boundary.geom.wkt)


def _slot_loads(graph: dict) -> dict[str, str]:
    """``{load node: parameter}`` of each load a slot process reads directly, its slot named by that parameter."""
    nodes = workflow.nodes(graph)
    found = {}
    for node in nodes.values():
        if node.get("process_id") not in SLOT_PROCESSES:
            continue
        arguments = node.get("arguments", {})
        data, slot = arguments.get("data"), arguments.get("slot")
        if not (refs.is_node_ref(data) and refs.is_parameter_ref(slot)):
            continue
        source = nodes.get(data["from_node"], {})
        if source.get("process_id") == "load_collection":
            found[data["from_node"]] = slot["from_parameter"]
    return found


def _slot_matched_loads(graph: dict) -> set[str]:
    """The loads a slot-matching process reads directly as an input it matches by slot (a ``normal``)."""
    nodes = workflow.nodes(graph)
    found = set()
    for node in nodes.values():
        for name in SLOT_MATCHING.get(node.get("process_id"), ()):
            read = node.get("arguments", {}).get(name)
            source = nodes.get(read["from_node"], {}) if refs.is_node_ref(read) else {}
            if source.get("process_id") == "load_collection":
                found.add(read["from_node"])
    return found


def _holds(item, moment) -> bool:
    """Whether ``item`` is the normal of the calendar slot ``moment`` is in, whatever its year."""
    slot = (item.properties or {}).get("georiva:slot")
    return slots.is_slot(slot) and slots.index(moment, slot["resolution"]) == slot["index"]


def _in_slot(moment, slot) -> bool:
    return slots.index(moment, slot["resolution"]) == slot["index"]


def _bounds(result) -> list[float]:
    """``[west, south, east, north]`` of a regular grid from its cell-centre coordinates."""
    x, y = result["x"].values, result["y"].values
    dx = abs(x[1] - x[0]) if len(x) > 1 else 0.0
    dy = abs(y[0] - y[1]) if len(y) > 1 else 0.0
    return [float(x.min() - dx / 2), float(y.min() - dy / 2), float(x.max() + dx / 2), float(y.max() + dy / 2)]


# ---- the events ------------------------------------------------------------------


def raster_summary(assets) -> dict:
    """``min``, ``max``, ``mean`` and ``valid_cells`` of the output as written (after any clip)."""
    from georiva.core import values

    readable = [a for a in assets if values.readable(type(a).objects.filter(pk=a.pk)).exists()]
    if not readable:
        return {}
    data = values.field(readable[0]).data
    valid = np.isfinite(data)
    count = int(valid.sum())
    if not count:
        return {"min": None, "max": None, "mean": None, "valid_cells": 0}
    cells = data[valid].astype("float64")
    return {"min": float(cells.min()), "max": float(cells.max()), "mean": float(cells.mean()), "valid_cells": count}


def _snapshot(product, unit, item) -> dict:
    collection = item.collection
    return {
        "product": product,
        "product_slug": product.slug,
        "product_name": product.name,
        "unit_hash": unit_hash(unit) if unit else "",
        "unit_key": unit or {},
        "collection": collection,
        "collection_slug": collection.slug,
        "catalog_slug": collection.catalog.slug,
        "produced_item_id": item.pk,
        "item_time": item.time,
    }


def areas_summary(assets) -> dict | None:
    """What a GeoJSON output holds, per level (ADR 0066 §15), as it was written; ``None`` for a raster output."""
    for asset in assets:
        if asset.format == GEOJSON:
            return dict((asset.extra_fields or {}).get("areas") or {})
    return None


def record_published(product, unit, item, assets):
    from georiva.events.recording import record

    from .models import ProductOutputPublished

    summary = areas_summary(assets)
    if summary is None:
        summary = raster_summary(assets)
    return record(ProductOutputPublished, output_summary=summary, **_snapshot(product, unit, item))


def record_retracted(product, unit, item):
    """Recorded with the summary the Item was last published with: what was withdrawn."""
    from georiva.events.recording import record

    from .models import ProductOutputPublished, ProductOutputRetracted

    last = ProductOutputPublished.objects.filter(produced_item_id=item.pk).order_by("-occurred_at").first()
    snapshot = _snapshot(product, unit, item)
    if not unit and last is not None:
        snapshot.update(unit_hash=last.unit_hash, unit_key=last.unit_key)
    return record(ProductOutputRetracted, output_summary=last.output_summary if last else {}, **snapshot)
