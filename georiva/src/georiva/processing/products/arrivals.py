"""Arrivals: what a period published, or an output made again, runs (ADR 0066 §9, §13)."""

from __future__ import annotations

import logging

from georiva.geoprocessing import periods as calendar_periods

from ..units import unit_hash
from ..workflows import load
from ..workflows import run as workflow
from . import checks, lifecycle, reading, run_modes, signals, unit_list
from .constants import PERIOD

logger = logging.getLogger(__name__)


def on_published(collection, items, *, dispatch=True) -> int:
    """``items`` of ``collection`` were published — ingested, or made by a product: queue the units of every
    live product run per arrival whose windows they are in, and wake the parked units of every other live
    product reading ``collection`` (one that waited for a normal, say). Returns the number of units queued."""
    from ..invocation import resurrect_not_ready_units
    from ..models import DerivationRun, DerivedProduct

    queued = 0
    readers = []
    # What was made from what was published is made again first (ADR 0066 §13).
    stale = {}
    for product, found in mark_linked_outputs_stale(items):
        stale[product.pk] = {unit_hash(unit) for unit in found}
        queued += _run_units(product, found, dispatch=dispatch, reason=DerivationRun.RetryReason.INPUT_STALE)
    for product in DerivedProduct.objects.filter(state=DerivedProduct.State.LIVE).select_related("organisation"):
        try:
            readings = [entry for entry in reading.inputs(product) if entry.collection == collection]
        except Exception:  # one product that cannot be read never stops another's arrivals
            logger.exception("Cannot tell what product %s reads", product.pk)
            continue
        if not readings:
            continue
        mode = run_modes.run_mode(product)
        if mode.wakes_parked_units(product, readings):
            readers.append(product)
        made_again = stale.get(product.pk, set())
        reached = mode.arrival_units(product, collection, items)
        arriving = [unit for unit in reached if unit_hash(unit) not in made_again]
        queued += _run_units(product, arriving, dispatch=dispatch, reason=DerivationRun.RetryReason.INPUT_ARRIVED)
    if readers:
        with signals.ensure_product_context(readers[0]):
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
        logger.warning("%s does not run as it is: its arrivals wait for it to be published", product)
        return 0
    with signals.ensure_product_context(product):
        unit_list.run_units(product, only=chosen, dispatch=dispatch, reason=reason)
    return len(chosen)


def _runnable(product) -> bool:
    """Whether ``product`` runs as it was published: live, nothing it calls changed since, and not held back
    by a product it reads (``checks.held_back``)."""
    from ..models import DerivedProduct

    if product.state != DerivedProduct.State.LIVE or checks.held_back(product):
        return False
    if lifecycle.follow_process_versions(product):
        return True
    try:
        return product.digest() == product.published_digest
    except workflow.UnknownProcess:
        return False


def arrival_units(product, items) -> list[dict]:
    """The units of a per-arrival product that ``items`` of its arriving input reach: each one's own, and
    those of the periods after it that are there, whose windows it is in (ADR 0066 §9)."""
    arriving = unit_list.arrived(product, items)
    count = checks.lookback(product)
    if count == 1 or not arriving:
        return units_for_periods(product, arriving)
    collection, variable = unit_list.arrival_collection(product)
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
    product paused, held back, or changed since it was published, is left as it is: it
    makes nothing until it is published or resumed.
    """
    from georiva.core.models import Item

    from ..models import DerivationLink, DerivationRun, DerivedProduct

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
    combinations = unit_list._variant_combinations(product)
    return [{**combination, PERIOD: period} for period in sorted(periods) for combination in combinations]
