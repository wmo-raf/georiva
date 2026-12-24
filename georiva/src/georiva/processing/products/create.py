"""Creating a product: its graph's inputs read, a template made into a draft, what its output holds."""

from __future__ import annotations

import copy
from datetime import datetime

from django.core.exceptions import ValidationError
from django.db import transaction

from ..workflows import load, refs
from ..workflows import run as workflow
from . import checks, drafts
from .constants import RANGE, UNDO_RUNNING_TOTAL, VARIANT_COLLECTIONS, WINDOW_STATISTIC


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
    never published, made that product instead (the wizard's draft, as its answers change).

    Raises ``ValueError`` for a draft published since, or one others read whose address would change
    (``lineage.address_problem``)."""
    from .. import lineage
    from ..models import DerivedProduct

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
    with transaction.atomic():
        drafts.lock(into)
        if into.published_digest:
            raise ValueError(f"{into.name} is published: it is changed through its draft")
        before = copy.copy(into)
        for name_, value in fields.items():
            setattr(into, name_, value)
        if problem := lineage.address_problem(before, into):
            raise ValueError(problem)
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


def read_refusal(product) -> str:
    """Why no step can read what ``product`` makes, in words; "" when one can (:func:`read_product`)."""
    step = {"process_graph": {"load": {"process_id": "load_collection", "arguments": {}}}}
    try:
        read_product(step, "load", product.organisation, product)
    except (load.CollectionNotFound, ValueError) as e:
        return str(e)
    return ""


def output_bands(product) -> list[str]:
    """The Variables ``product`` writes in each output Item: one field's, its ``output_variable``; or each
    band of a result of several (a fitted distribution's parameters), by the band's name."""
    entry = _result_process(product.graph)
    if entry is not None and entry.bands:
        return list(entry.bands)
    return [product.output_variable]


def band_label(product, band: str) -> str:
    """``band`` of ``product``'s output in words ("Shape of the distribution"), as its result's process says."""
    entry = _result_process(product.graph)
    return entry.band_label(band) if entry is not None and band in entry.bands else band


def draws_areas(product) -> bool:
    """Whether ``product``'s output is areas (outlines, a vector result), not a field of values."""
    from ..workflows.processes import Kind

    entry = _result_process(product.graph)
    return entry is not None and entry.produces == Kind.VECTOR


def _result_process(graph: dict):
    """The registered process of ``graph``'s result step, or ``None``."""
    from ..workflows.processes import process_registry

    node = workflow.nodes(graph).get(workflow.result_node(graph) or "", {})
    return process_registry.get(node.get("process_id", ""))


def output_units(product, band: str | None = None) -> str:
    """The unit ``product``'s output — or its ``band``, for one of several — is in: its output Variable's,
    once made; before, what its workflow gives, followed from the unit each load reads in through each
    step's unit rule (a band's own, at the result)."""
    from georiva.core.models import Variable
    from georiva.core.unit_utils import difference_unit

    from ..workflows.processes import UnitRule, process_registry
    from ..workflows.standard import ratio_unit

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
        arguments = node.get("arguments", {})
        # With a number on its other side a field keeps its unit (100 - field, field / 10), but under one (10 / field).
        sides = [refs.number_of(arguments.get(name), product.arguments) for name in entry.step_inputs] if entry else []
        with_number = any(side is not None for side in sides)
        if rule == UnitRule.DIMENSIONLESS and not with_number:
            return DIMENSIONLESS
        read = _first_step_input(arguments, entry)
        if read is None:
            raise ValueError(f"The unit of {product.name}'s output cannot be followed")
        found = units_of(read, (*seen, node_id))
        if with_number:
            under_one = rule == UnitRule.DIMENSIONLESS and sides[0] is not None
            return ratio_unit(None, found) if under_one else found
        return difference_unit(found) if rule == UnitRule.DIFFERENCE else found

    found = units_of(result)
    if not found:
        raise ValueError(f"The unit of {product.name}'s output cannot be followed")
    return found


def _template_display(product) -> dict:
    """What ``product``'s template says of how its output is shown, or nothing."""
    from ..workflows.templates import template_catalogue

    template = template_catalogue.get(product.template) if product.template else None
    return dict(template.display or {}) if template is not None else {}


def output_name(product) -> str | None:
    """The name ``product``'s template gives its output Variable (``display["name"]``), or ``None``: then it
    is named after its collection."""
    return _template_display(product).get("name") or None


def output_statistic(product, units: str | None = None):
    """What one value of ``product``'s output is over time (ADR 0051), as its output Variable is made with it.

    Its template's ``display["statistic"]`` (``"instant"``, or ``[statistic, window]``) when it says; a value
    at its time when the result has no unit (``units``: a ratio, a relative anomaly — added up, its values
    would mean nothing); else followed from the result back to the data it reads, through each step's rule
    (``StatisticRule``): a mean of monthly totals is a monthly total, a day of a running total undone is a
    day's total, an index is a value at its time. Where it cannot be followed, a value at its time.
    """
    from georiva.core.time_statistic import INSTANT, INSTANT_STATISTIC, PRECEDING_INTERVAL, Declared

    from ..workflows.processes import StatisticRule, process_registry

    declared = _template_display(product).get("statistic")
    if declared:
        return INSTANT if declared == INSTANT_STATISTIC else Declared(*declared)
    if units == DIMENSIONLESS:
        return INSTANT
    nodes = workflow.nodes(product.graph)
    parameters = dict(product.arguments or {})

    def follow(node_id, seen=()):
        node = nodes.get(node_id)
        if node is None or node_id in seen:
            return INSTANT
        arguments = node.get("arguments", {})
        if node.get("process_id") == "load_collection":
            return _load_statistic(product, arguments, parameters)
        entry = process_registry.get(node.get("process_id", ""))
        rule = entry.statistic if entry is not None else StatisticRule.SAME
        if rule == StatisticRule.INSTANT:
            return INSTANT
        if rule == StatisticRule.REDUCER:
            read = _first_step_input(arguments, entry)
            found = follow(read, (*seen, node_id)) if read else INSTANT
            reducer = _reducer(arguments.get("reducer"), parameters)
            return Declared(reducer, PRECEDING_INTERVAL) if found.is_instant and reducer else found
        if rule == StatisticRule.ARGUMENT:
            statistic = arguments.get("statistic")
            if refs.is_parameter_ref(statistic):
                statistic = parameters.get(statistic["from_parameter"])
            return Declared(statistic, PRECEDING_INTERVAL) if statistic else INSTANT
        read = _first_step_input(arguments, entry)
        found = follow(read, (*seen, node_id)) if read else INSTANT
        if rule == StatisticRule.INTERVAL and not found.is_instant:
            return Declared(found.statistic, PRECEDING_INTERVAL)
        return found

    return follow(workflow.result_node(product.graph) or "")


#: The unit of a result that has none: a ratio of one unit to itself.
DIMENSIONLESS = "dimensionless"

#: The reducers whose name is a time statistic.
TIME_REDUCERS = ("sum", "mean", "max", "min")


def _reducer(value, parameters: dict) -> str | None:
    """The time statistic a reduction's ``reducer`` is: a name (``aggregate_period``'s, or a parameter giving
    it), or a callback of one process (``reduce_dimension``'s); ``None`` for any other."""
    if refs.is_parameter_ref(value):
        value = parameters.get(value["from_parameter"])
    if isinstance(value, dict):
        callback = list(workflow.nodes(value).values())
        value = callback[0].get("process_id") if len(callback) == 1 else None
    return value if value in TIME_REDUCERS else None


def _first_step_input(arguments: dict, entry) -> str | None:
    """The step a step reads first: its ``data``, else its first parameter another step feeds (``x``)."""
    names = ["data", *(p.get("name") for p in (entry.parameters if entry is not None else []))]
    for name in names:
        if refs.is_node_ref(arguments.get(name)):
            return arguments[name]["from_node"]
    return next((value["from_node"] for value in arguments.values() if refs.is_node_ref(value)), None)


def _load_statistic(product, arguments: dict, parameters: dict):
    """The time statistic of the Variable a ``load_collection`` step reads: a value at its time when it cannot
    be found (a product's output not made yet, a collection gone)."""
    from georiva.core.time_statistic import INSTANT

    collection_id = arguments.get("id")
    if refs.is_parameter_ref(collection_id):
        collection_id = parameters.get(collection_id["from_parameter"])
    if not collection_id:
        return INSTANT
    try:
        collection = load.find_collection(product.organisation, collection_id)
        return load.find_variable(collection, arguments.get("bands")).declared
    except (load.CollectionNotFound, ValueError):
        return INSTANT


def running_totals(graph: dict, inputs: list) -> list:
    """The inputs (``ProductInput``) read as a running total — since the run's start, or since its
    last reset — whose step nothing undoes: the wizard suggests *Undo running total* for each (ADR 0066 §24)."""
    return [entry for entry in inputs if _running_total(entry.variable) and not _undone(graph, entry.node_id)]


def _running_total(variable) -> bool:
    return variable is not None and variable.can_be_undone


def _undone(graph: dict, node_id: str) -> bool:
    """Whether a step reading ``node_id`` undoes its running total."""
    nodes = workflow.nodes(graph).values()
    readers = [n for n in nodes if refs.is_node_ref(n.get("arguments", {}).get("data"), node_id)]
    return any(node.get("process_id") == UNDO_RUNNING_TOTAL for node in readers)


def undo_running_totals(graph: dict, chosen: dict) -> tuple[dict, dict]:
    """``(graph, arguments)``: ``graph`` with each running total among ``chosen``
    (the Variable each load step reads) undone before anything reads it, and the arguments that asks
    (a window over it sums). A template's workflow reads amounts over its windows: a template's dataset
    that is a running total is read undone when the product is made, never summed as it is (ADR 0066 §24)."""
    arguments: dict = {}
    for node_id, variable in chosen.items():
        if _running_total(variable) and node_id in workflow.nodes(graph) and not _undone(graph, node_id):
            graph, arguments = undo_running_total(graph, arguments, node_id)
    return graph, arguments


def declared_otherwise(inputs: list) -> list:
    """``(input, what its store says)`` for each input (``ProductInput``) whose Variable is not a running
    total since the run's start though the store it is harvested from declares one: its days would not be
    what fell in them. The Variable's own statistic decides (ADR 0051, ADR 0062); this says where to change it."""
    from georiva.core.time_statistic import RUN_START
    from georiva.harvest.models import VariableMapping

    variables = {entry.variable.pk: entry for entry in inputs if entry.variable is not None}
    found = []
    mappings = VariableMapping.objects.filter(variable_id__in=variables).select_related("variable")
    for mapping in mappings:
        entry = variables[mapping.variable_id]
        declared = mapping.declared_by_store
        if declared is not None and declared.window == RUN_START and entry.variable.statistic_window != RUN_START:
            found.append((entry, declared))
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
    from ..models import DerivedProduct

    undone = {}
    if graph is None:
        missing = [i.label for i in template.inputs if i.node not in inputs]
        if missing:
            raise ValueError(f"Choose the data for: {', '.join(missing)}")
        graph = template.graph()
        read = {}
        for node_id, chosen in template.filled(inputs).items():
            if isinstance(chosen, DerivedProduct):
                graph = read_product(graph, node_id, organisation, chosen)
            else:
                graph = read_variable(graph, node_id, organisation, chosen)
                read[node_id] = chosen
        graph, undone = undo_running_totals(graph, read)
    first = inputs.get(template.inputs[0].node) if template.inputs else None
    if first is None:
        first = next((chosen for chosen in inputs.values() if not isinstance(chosen, DerivedProduct)), None)
    arguments = arguments or {}
    decided = {} if isinstance(first, DerivedProduct) else input_arguments(template, first, given=arguments)
    product = new_product(
        organisation=organisation,
        name=name,
        slug=slug,
        description=description or template.summary,
        graph=graph,
        arguments={**template.arguments, **decided, **undone, **arguments},
        output_catalog=output_catalog,
        run_mode=template.run_mode,
        variants=template.variants if variants is None else variants,
        output_variable=template.display.get("output_variable") or (first.slug if first else slug),
        into=into,
    )
    product.template = template.id
    product.save(update_fields=["template"])
    return product


#: Kilometres in a degree of latitude, on the sphere.
KM_PER_DEGREE = 111.32


def cell_km(variable) -> float | None:
    """The side of a cell of ``variable``'s grid, in km (the root of its area at the grid's middle), or
    ``None`` when it cannot be told: from the grid its latest Asset records, else from a
    small window of its latest field read through ``core.values`` (a harvested one records none)."""
    import math

    from georiva.core import values
    from georiva.core.grids import latest_asset
    from georiva.core.models import Asset

    if variable is None:
        return None
    latest = latest_asset(variable)
    grid = latest.grid if latest is not None else None
    if grid is not None:
        width, height, (west, south, east, north) = grid.width, grid.height, grid.extent
        dx, dy, middle = (east - west) / width, (north - south) / height, (north + south) / 2
    else:
        asset = values.readable(Asset.objects.filter(variable=variable)).order_by("-item__time", "-pk").first()
        if asset is None or not asset.item.bounds:
            return None
        west, south, east, north = asset.item.bounds
        lon, lat = (west + east) / 2, (south + north) / 2
        try:
            field = values.window(asset, (lon - 1, lat - 1, lon + 1, lat + 1))
        except Exception:  # noqa: BLE001 — a grid that cannot be read leaves the template's values
            return None
        dx, dy, middle = abs(field.transform.a), abs(field.transform.e), lat
    if not dx or not dy:
        return None
    side = math.sqrt(dx * dy * math.cos(math.radians(middle))) * KM_PER_DEGREE
    return side if math.isfinite(side) and side > 0 else None


def _round(value: float) -> float:
    """``value`` to two significant figures: what a default a person reads and edits needs."""
    if value <= 0:
        return 0
    rounded = float(f"{value:.2g}")
    return int(rounded) if rounded.is_integer() else rounded


def input_arguments(template, variable, given=()) -> dict:
    """The arguments ``template`` decides by the data its first input reads, ``variable``, when a product is
    made: those sized by its grid (``per_cell``, unless every one is ``given``), and what its kind of data
    asks (``from_input``: a day's total of rain, the highest of a temperature)."""
    if variable is None:
        return {}
    decided = {}
    if template.per_cell and not set(template.per_cell) <= set(given):
        decided.update(cell_arguments(template, variable))
    if template.from_input is not None:
        decided.update(template.from_input(variable))
    return decided


def cell_arguments(template, variable) -> dict:
    """The arguments ``template`` sizes by the grid (``per_cell``), for data on ``variable``'s grid: none
    when its cell size cannot be told."""
    if not template.per_cell:
        return {}
    km = cell_km(variable)
    if km is None:
        return {}
    return {name: _round(cells * km**power) for name, (cells, power) in template.per_cell.items()}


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
    arriving = checks.period_loads(product.graph)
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
