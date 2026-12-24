"""The forecast runs a per-run product is run for: which are ready to be made of, and which are there at all.

A forecast that is ingested or harvested says so itself, by its :class:`RunIngestion` rows. One a per-run
product makes has none (#1078): its runs are those its collection holds an output of, and one is **closed**
once the runs its product reads are, and that product has ended every unit it makes of it. A unit that failed
or was not ready has ended: the days there are made, and the missing one's reader waits for it alone.
"""

from __future__ import annotations

from datetime import datetime

from georiva.core import retention

from ..workflows import load
from ..workflows import run as workflow
from . import checks, create, reading, run_modes, unit_list
from .constants import RUN


def run_collections(product) -> list:
    """The forecast collections whose runs ``product`` is run per."""
    return [collection for collection in _read(product) if collection is not None]


def _read(product) -> list:
    """The collection each step of ``product`` reading its run loads; ``None`` for one not there, or not made yet."""
    loads = workflow.load_nodes(product.graph, create._parameters_known(product.graph, product.arguments))
    found = []
    for node_id in checks._run_loads(product.graph):
        try:
            found.append(load.find_collection(product.organisation, loads[node_id].get("id")))
        except load.CollectionNotFound:
            found.append(None)
    return found


def closed_runs(product, *, among=None, _seen=()) -> list[datetime]:
    """The reference times of the runs ``product`` makes outputs of: those closed in every forecast it reads.
    ``among`` asks about those runs only."""
    forecasts = _read(product)
    if not forecasts or None in forecasts:
        return []
    return sorted(set.intersection(*(_closed(collection, among, _seen) for collection in forecasts)))


def known_runs(product, *, among=None, _seen=()) -> list[datetime]:
    """The reference times of the runs every forecast ``product`` reads has, closed or open."""
    forecasts = run_collections(product)
    if not forecasts:
        return []
    return sorted(set.intersection(*(_known(collection, among, _seen) for collection in forecasts)))


def open_runs(product, *, among, _seen=()) -> set[datetime]:
    """Those of the runs ``among`` that are open in a forecast ``product`` reads: opened again, where ``product``
    has outputs of one, which stand until it closes and are made anew then (ADR 0066 §12). A run no forecast
    has a record of any more has aged out, and is not open."""
    found = set()
    for collection in run_collections(product) if among else ():
        found |= _open(collection, among, _seen)
    return found


def is_of_run(unit: dict, runs) -> bool:
    """Whether ``unit`` is of one of ``runs`` (reference times)."""
    return bool(runs) and RUN in unit and load._instant(unit[RUN]) in runs


def aged_out(product, runs, *, read, now) -> set[datetime]:
    """Those of ``runs`` a forecast ``product`` reads has no record of any more because they aged out of it.
    What was made of one stays until it ages out of its own collection (ADR 0041).

    ``read`` are the forecasts the outputs were made from: a run that is not in another one never aged out of it.
    """
    runs = set(runs)
    for collection in run_collections(product) if runs else ():
        gone = runs - _known(collection, runs)
        if collection not in read:
            runs -= gone
        else:
            runs -= {run for run in gone if not retention.releases(collection, time=run, reference_time=run, now=now)}
    return runs


def maker(collection):
    """The per-run product making the forecast ``collection``, or ``None`` for one ingested or harvested."""
    found = reading.producer_of(collection)
    return found if found is not None and run_modes.run_mode(found).makes_forecasts else None


def _closed(collection, among=None, seen=()) -> set[datetime]:
    from georiva.ingestion.models import RunIngestion

    made_by = maker(collection)
    if made_by is None:
        return _times(RunIngestion.closed(collection), among)
    if collection.pk in seen:  # a cycle, which cannot be published
        return set()
    seen = (*seen, collection.pk)
    held = _held(collection, among)
    if not held:
        return held
    # A run its product's forecast has forgotten aged out of it: what was made of it is all there will be.
    known = set(known_runs(made_by, among=held, _seen=seen))
    return (held - known) | _ended(made_by, collection, closed_runs(made_by, among=held, _seen=seen))


def _open(collection, among, seen) -> set[datetime]:
    from georiva.ingestion.models import RunIngestion

    made_by = maker(collection)
    if made_by is None:
        known = RunIngestion.objects.filter(collection=collection)
        return _times(known.exclude(status=RunIngestion.COMPLETE_STATUS), among)
    if collection.pk in seen:
        return set()
    seen = (*seen, collection.pk)
    upstream = open_runs(made_by, among=among, _seen=seen)
    # Closed for its product, which has not ended every unit of it yet.
    held = _held(collection, among) - upstream
    closed = set(closed_runs(made_by, among=held, _seen=seen)) if held else set()
    return upstream | (closed - _ended(made_by, collection, closed))


def _known(collection, among=None, seen=()) -> set[datetime]:
    from georiva.ingestion.models import RunIngestion

    made_by = maker(collection)
    if made_by is None:
        return _times(RunIngestion.objects.filter(collection=collection), among)
    if collection.pk in seen:
        return set()
    return _held(collection, among) | set(known_runs(made_by, among=among, _seen=(*seen, collection.pk)))


def _held(collection, among) -> set[datetime]:
    """The runs ``collection`` holds an Item of."""
    from georiva.core.models import Item

    return _times(Item.objects.filter(collection=collection, reference_time__isnull=False), among)


def _times(rows, among) -> set[datetime]:
    if among is not None:
        rows = rows.filter(reference_time__in=list(among))
    return set(rows.order_by().values_list("reference_time", flat=True).distinct())


def _ended(product, collection, runs) -> set[datetime]:
    """Those of ``runs`` that ``product`` has ended every unit of that it writes to ``collection``."""
    from ..models import DerivationRun

    if not runs:
        return set()
    units = {}
    for unit in unit_list.units(product, runs=runs):
        if unit_list.variant_collection(product, unit)[0] == collection.slug:
            units[unit_list.unit_hash(unit)] = load._instant(unit[RUN])
    found = DerivationRun.objects.filter(engine_type=product.engine_type, unit_hash__in=list(units))
    ended = found.filter(status__in=DerivationRun.ENDED).exclude(DerivationRun.waiting_q())
    under_way = {units[uhash] for uhash in units.keys() - set(ended.values_list("unit_hash", flat=True))}
    return set(units.values()) - under_way
