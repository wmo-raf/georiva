"""The forecast runs a per-run product is run for: which are ready to be made of, and which are there at all.

A forecast that is ingested or harvested says so itself, by its :class:`RunIngestion` rows. One a per-run
product makes has none (#1078): its runs are those its collection holds an output of, and one is **closed**
once the runs its product reads are, and that product has ended every unit it makes of it. A unit that failed
or was not ready has ended: the days there are made, and the missing one's reader waits for it alone.

A closed run may lack what it was to hold. Whoever drops an older run for a newer asks :func:`whole_runs`.
"""

from __future__ import annotations

from datetime import datetime

from django.db.models import Max

from georiva.core import retention

from ..workflows import load
from ..workflows import run as workflow
from . import checks, create, reading, run_modes, unit_list
from .constants import RUN, WINDOW


def run_collections(product) -> list:
    """The forecast collections whose runs ``product`` is run per."""
    return [collection for collection in _read(product) if collection is not None]


def _read(product) -> list:
    """The collection each step of ``product`` reading its run loads; ``None`` for one not there, or not made yet."""
    loads = workflow.load_nodes(product.graph, create._parameters_known(product.graph, product.arguments))
    found = []
    for node_id in checks.run_loads(product.graph):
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
            runs -= gone - retention.released_runs(collection, gone, now)
    return runs


def maker(collection):
    """The per-run product making the forecast ``collection``, or ``None`` for one ingested or harvested."""
    found = reading.producer_of(collection)
    return found if found is not None and run_modes.run_mode(found).makes_forecasts else None


def whole_runs(collection, runs, *, now, once=False, _seen=()) -> set[datetime]:
    """Those of ``runs`` that ``collection``, which a per-run product makes, holds whole: closed, and with every
    output the run was to give. A unit that failed lacks its output. A parked one does only if the forecast
    was to give its day (:func:`_never_to_come`): a product may ask for more days than its forecast has.
    Once the forecast has dropped the run nothing says so any more, and the run is not whole.
    One whose output retention deletes for its age by ``now`` is not asked about.

    ``once`` asks instead which were whole at some time, though open again or being made anew now: an output
    that stands says so. It never says so of a run whose first units are still to end.
    """
    runs = set(runs)
    if not runs or collection.pk in _seen:
        return set()
    key = ("whole_runs", collection.pk, frozenset(runs), once)
    return load.answered_once(key, lambda: _whole(collection, runs, now, once, (*_seen, collection.pk)))


def _whole(collection, runs, now, once, seen) -> set[datetime]:
    from ..models import DerivationRun

    product = maker(collection)
    if not once:
        runs = runs & _closed(collection, runs)
    units = _units_writing(product, collection, runs)
    rows = DerivationRun.objects.filter(engine_type=product.engine_type, unit_hash__in=list(units))
    rows = {row.unit_hash: row for row in rows.defer("unit_key", "error")}
    ages = retention.prunes_past(collection)
    lacking, unmade, parked = set(), set(), {}
    for uhash, unit in units.items():
        run, row = load._instant(unit[RUN]), rows.get(uhash)
        if ages and unit_list.output_key(product, unit)[0] < now:
            continue
        if row is None:
            unmade.add(run)
        elif row.status in DerivationRun.ENDED_WITH_OUTPUT or (once and row.produced_item_id is not None):
            continue
        elif row.status == DerivationRun.Status.NOT_READY or (once and _was_parked(row)):
            parked.setdefault(run, []).append([load._instant(end) for end in unit[WINDOW]])
        else:
            lacking.add(run)
    # A run its forecast has forgotten may have been whole before it was asked for more.
    lacking.update(known_runs(product, among=unmade) if once and unmade else unmade)
    parked = {run: windows for run, windows in parked.items() if run not in lacking}
    return runs - lacking - (set(parked) - _never_to_come(product, parked, now, once, seen))


def _was_parked(row) -> bool:
    """Whether the unit of ``row``, being run again, was parked before: it has no output, and had not failed."""
    return row.status == row.Status.RUNNING and row.attempts > 1 and not row.failures


def _never_to_come(product, parked: dict, now, once, seen) -> set[datetime]:
    """Those of the runs ``parked`` — ``{run: [[begins, ends], …]}``, the windows ``product`` parked — whose
    windows no run it reads was to give. Each forecast holds the run whole, and what ``product`` reads of one of
    them ends before the window does, or has let go of its first steps for their age. A forecast that holds
    nothing of the run any more cannot say so; it could when the run was made, for all ``once`` can tell."""
    found = set(parked)
    left = {run: list(windows) for run, windows in parked.items()}
    for collection, variables in _variables_read(product).items() if parked else ():
        ends = _last_steps(collection, variables, parked)
        whole = _whole_in(collection, variables, set(ends), now, once, seen)
        ages = retention.prunes_past(collection)
        for run in left:
            if run not in ends:
                left[run] = []
                if not once:
                    found.discard(run)
                continue
            if run not in whole:
                found.discard(run)
            left[run] = [[begins, end] for begins, end in left[run] if end <= ends[run] and not (ages and begins < now)]
    return {run for run in found if not left[run]}


def _whole_in(collection, variables, runs, now, once, seen) -> set[datetime]:
    """:func:`whole_runs` of any forecast. One ingested or harvested is held whole when its run closed with every
    file its fetches declared and no Shortfall of the ``variables`` read (ADR 0062): a store harvest records one,
    and a run closed by hand may still have it. One it has no record of is not known to be, though it may have
    been ``once``."""
    from georiva.ingestion import run_closers
    from georiva.ingestion.models import RunIngestion

    if maker(collection) is not None:
        return whole_runs(collection, runs, now=now, once=once, _seen=seen)
    read = {variable.pk for variable in variables if variable is not None}

    def is_short(record) -> bool:
        return not read.isdisjoint(record.shortfall_by_variable())

    records = RunIngestion.objects.filter(collection=collection, reference_time__in=list(runs))
    if once:
        records = records.select_related("collection__catalog__organisation")
        return runs - {
            record.reference_time
            for record in records
            if not run_closers.was_whole_at_a_close(record) or (is_short(record) and not _was_held_whole(record))
        }
    closings = {
        record.reference_time: record.closed_at for record in records if not record.is_open and not is_short(record)
    }
    return set(closings) - run_closers.runs_closed_without_declared_files(collection, closings)


def _was_held_whole(record) -> bool:
    """Whether a harvest closed the run, short now, because its store held every step of it."""
    from georiva.ingestion.models import RunIngestion, RunIngestionClosed

    return RunIngestionClosed.objects.filter(run=record, closer=RunIngestion.Closer.STORE_HELD).exists()


def _variables_read(product) -> dict:
    """``{collection: variables}``: what the steps of ``product`` reading its run load of each forecast that is
    there. ``None`` among the variables is one that is not."""
    loads = workflow.load_nodes(product.graph, create._parameters_known(product.graph, product.arguments))
    found = {}
    for node_id in checks.run_loads(product.graph):
        try:
            collection = load.find_collection(product.organisation, loads[node_id].get("id"))
        except load.CollectionNotFound:
            continue
        try:
            variable = load.find_variable(collection, loads[node_id].get("bands"))
        except (load.CollectionNotFound, ValueError):
            variable = None
        found.setdefault(collection, set()).add(variable)
    return found


def _last_steps(collection, variables, runs) -> dict[datetime, datetime]:
    """The valid time of the last step of each of ``runs`` that ``collection`` holds every one of ``variables``
    by; none for a run it holds nothing of one of them."""
    from georiva.core import values
    from georiva.core.models import Asset

    if None in variables:
        return {}
    assets = Asset.objects.filter(
        item__collection=collection, item__reference_time__in=list(runs), variable__in=variables
    )
    held = values.readable(assets).order_by().values("item__reference_time", "variable")
    by_run = {}
    for row in held.annotate(last=Max("item__time")):
        by_run.setdefault(row["item__reference_time"], []).append(row["last"])
    return {run: min(found) for run, found in by_run.items() if len(found) == len(variables)}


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
    units = _units_writing(product, collection, runs)
    units = {uhash: load._instant(unit[RUN]) for uhash, unit in units.items()}
    found = DerivationRun.objects.filter(engine_type=product.engine_type, unit_hash__in=list(units))
    ended = found.filter(status__in=DerivationRun.ENDED).exclude(DerivationRun.waiting_q())
    under_way = {units[uhash] for uhash in units.keys() - set(ended.values_list("unit_hash", flat=True))}
    return set(units.values()) - under_way


def _units_writing(product, collection, runs) -> dict[str, dict]:
    """The units of ``runs`` that ``product`` writes to ``collection``, by their hash."""
    return {
        unit_list.unit_hash(unit): unit
        for unit in unit_list.units(product, runs=runs)
        if unit_list.variant_collection(product, unit)[0] == collection.slug
    }
