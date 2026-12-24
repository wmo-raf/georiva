"""What :func:`validate` refuses, in words: a product's steps, run mode, lookback and variants."""

from __future__ import annotations

from datetime import datetime

from django.core.exceptions import ValidationError

from georiva.geoprocessing import periods as calendar_periods
from georiva.geoprocessing import slots

from .. import lineage
from ..workflows import load, refs
from ..workflows import run as workflow
from . import create, reading, run_modes, unit_list
from .constants import (
    DAYS,
    DEFAULT_DAYS,
    LOOKBACK,
    MAX_LOOKBACK,
    PERIOD,
    PERIOD_INSTANT,
    RUN,
    SLOT_MATCHING,
    VARIANT_COLLECTIONS,
    VARIANT_ITEMS,
)


def validate(product) -> None:
    """Raise ``ValidationError`` with every reason ``product`` cannot run."""
    errors = []
    try:
        product.digest()
    except workflow.UnknownProcess as e:
        errors.append(str(e))
    try:
        loads = workflow.load_nodes(product.graph, create._parameters_known(product.graph, product.arguments))
    except ValueError as e:
        errors.append(str(e))
        loads = {}
    if not loads:
        errors.append("The workflow loads no dataset")
    for node_id, arguments in loads.items():
        if not arguments.get("units"):
            errors.append(f"Step {node_id!r} names no unit to read {arguments.get('id')!r} in")
        try:
            collection = load.find_collection(product.organisation, arguments.get("id"))
            load.find_variable(collection, arguments.get("bands"))
            errors.append(_run_not_named(node_id, collection, product.graph))
        except load.CollectionNotFound as e:
            if reading.maker_of(product.organisation, arguments.get("id")) in (None, product):
                errors.append(str(e))
        except ValueError as e:
            errors.append(str(e))
    errors = [error for error in errors if error]
    errors.extend(run_modes.run_mode(product).problems(product))
    errors.extend(_variant_problems(product))
    errors.extend(message for message in _step_problems(product) if message not in errors)
    errors.extend(_matched_lookback_problems(product))
    if problem := lineage.cycle_problem(product):
        errors.append(problem)
    if product.output_collection_id is None and not errors:
        catalog = create.output_catalog(product)
        if catalog is None:
            errors.append("Name a catalog of this organisation for the output: no input is in one")
        elif catalog.organisation_id != product.organisation_id:
            errors.append("The output catalog is another organisation's")
    if errors:
        raise ValidationError(errors)


def _run_not_named(node_id: str, collection, graph: dict) -> str:
    """Why the load ``node_id`` cannot read ``collection``, in words, when it holds runs and the load names none:
    a forecast, or a reanalysis or hindcast, which has runs without being marked one. Empty when it can."""
    if workflow.nodes(graph)[node_id].get("arguments", {}).get("reference_time") or not collection.has_runs():
        return ""
    return (
        f"{collection.name} holds model runs, and step {node_id!r} reads it without naming one: a product run "
        "for each forecast run reads one run at a time"
    )


def _step_problems(product) -> list[str]:
    """What does not fit in a workflow that is a list of steps, in the words the step list says it
    (ADR 0066 §24); a workflow that is not one is checked by running it."""
    from ..workflows import step_list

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
            inputs=reading.inputs(product),
            run_mode=product.run_mode,
        )
    return [problem.message for problem in found]


def held_back(product) -> str:
    """Why a published ``product`` does not run, though live: a product it matches by slot was published
    with another lookback since, and comparing the two would give wrong values (ADR 0066 §9). Empty when it
    runs. What it made stands until both have one lookback."""
    return "; ".join(_matched_lookback_problems(product))


def readers_held_by(target) -> list[str]:
    """Why each live product reading what ``target`` makes would be :func:`held_back` once ``target``
    — a draft, as it will be — is published."""
    found = []
    for reader in lineage.downstream(target):
        if reader.state == reader.State.LIVE:
            found.extend(_matched_lookback_problems(reader, instead=target))
    return found


def held_by(maker) -> list:
    """The live products :func:`held_back` by ``maker`` as it is stored, of any organisation reading it."""
    from ..models import DerivedProduct

    live = DerivedProduct.objects.filter(state=DerivedProduct.State.LIVE).exclude(pk=maker.pk)
    return [
        reader for reader in live.select_related("organisation") if _matched_lookback_problems(reader, instead=maker)
    ]


def _matched_lookback_problems(product, instead=None) -> list[str]:
    """A product matching each period to what another product made for its slot (an index to its fit, an
    anomaly to its normal) reads that many periods as the other was made from: an SPI-3 reads three months as
    its fit was fitted to 3-month totals. Checked where the other product names a lookback. ``instead`` stands in
    for the stored product with its pk, and only what is read of it is checked."""
    matched = set()
    for node in workflow.nodes(product.graph).values():
        for name in SLOT_MATCHING.get(node.get("process_id"), ()):
            read = node.get("arguments", {}).get(name)
            if refs.is_node_ref(read):
                matched.add(read["from_node"])
    if not matched:
        return []
    problems = []
    for entry in reading.inputs(product):
        maker = entry.maker
        if entry.node_id not in matched or maker is None or maker == product:
            continue
        if instead is not None:
            if maker != instead:
                continue
            maker = instead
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
    collection, _ = unit_list.arrival_collection(product)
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
    collection, _ = unit_list.arrival_collection(product)
    return calendar_periods.window(moment, count, collection.time_resolution if collection else "")


def period_loads(graph: dict) -> list[str]:
    """The ``load_collection`` steps whose temporal extent is the arriving period."""
    return sorted(
        node_id
        for node_id, node in workflow.nodes(graph).items()
        if node.get("process_id") == "load_collection"
        and refs.is_parameter_ref(node.get("arguments", {}).get("temporal_extent"), PERIOD)
    )


def _variant_problems(product) -> list[str]:
    arguments = product.arguments or {}
    read = workflow.parameters_named(product.graph)
    problems = []
    for name, becomes in sorted((product.variants or {}).items()):
        if name not in read:
            problems.append(
                f"No step reads the variant {name!r}: each of its values would make the same output. "
                "Saving the product's Steps takes it away"
            )
        values = arguments.get(name)
        if not isinstance(values, list) or not values:
            problems.append(f"The variant {name!r} names no list of values in the product's arguments")
            continue
        if becomes == VARIANT_COLLECTIONS:
            names = [unit_list._value_slug(name, value) for value in values]
            if len(set(names)) != len(names):
                problems.append(f"The values of {name!r} make two collections of one address name")
        elif not run_modes.run_mode(product).variant_items and becomes == VARIANT_ITEMS:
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
        known = create._parameters_known(product.graph, product.arguments)
        arguments = workflow.load_nodes(product.graph, known)[node_id]
        try:
            collection = load.find_collection(product.organisation, arguments.get("id"))
        except load.CollectionNotFound:
            # What another product will make when it first runs.
            read = reading.maker_of(product.organisation, arguments.get("id"))
            forecast = read is None or run_modes.run_mode(read).makes_forecasts
        else:
            read, forecast = collection, collection.is_forecast
        if not forecast:
            problems.append(
                f"A product run per forecast run reads a forecast; step {node_id!r} reads {read.name}, which is not"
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
