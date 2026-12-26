"""
Invocation surface for the derivation engine: the sweeps and the redispatch of known units.

Every path re-runs a unit through the one per-unit primitive (``run_unit_task``),
finding the live product that owns it by its engine type (``products.product_units``):

- ``sweep_stale_units`` — recompute units whose inputs changed since they ran;
- ``reclaim_stale_running`` — re-dispatch units a dead worker left RUNNING;
- ``resurrect_not_ready_units`` — revive parked units whose inputs now resolve (ADR 0020);
- ``retry_failed_units`` — run failed units again: when their inputs change, and a few times besides;
- ``invalidate_downstream`` — walk ``DerivationLink`` forward from a changed input
  through its derived items (transitively) and re-dispatch each one.

None of them queues a unit whose message still waits on the queue: it will be run on its inputs as they
are then. Nor one of a forecast run that is open again: what was made of it stands until the run closes, which
runs every unit of it (ADR 0066 §12). Units with no run yet are found from their products
(``products.queue_every_missed``).

See docs/adr/0005-generic-derivation-engine.md.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager, nullcontext
from itertools import batched, groupby

from django.utils import timezone

from .units import compute_input_hash, unit_hash

logger = logging.getLogger(__name__)

#: How many units of a product a sweep reads the inputs of at once.
LOOKED_OVER_TOGETHER = 500


def _organisation_for_origin(origin):
    from .products import organisation_for_origin

    return organisation_for_origin(origin or "")


def _revival_context(run_rec, sweep: str):
    """A sweep reviving a run speaks in that run's own story (ADR 0030).

    It reuses the Correlation and organisation of the run's most recent event, as
    the sweep, with that event as the cause. Only a run with no prior event starts
    a fresh chain — and the engine, which never resolves tenancy, leaves it unowned.
    """
    from georiva.events.context import context_after, new_context

    from .models import DerivationAttemptFinished

    last = DerivationAttemptFinished.objects.filter(derivation_run=run_rec).order_by("-occurred_at").first()
    actor = f"sweep:{sweep}"
    if last is None:
        return new_context(actor=actor, organisation_id=_organisation_for_origin(run_rec.origin))
    return context_after(last, actor=actor)


@contextmanager
def _intervening(run_rec, sweep: str, why: str):
    """Record ``SweepIntervened`` for ``run_rec``, and run the block in its chain, caused by the intervention."""
    from georiva.events.context import caused_by, use_context
    from georiva.events.models import SweepIntervened
    from georiva.events.recording import record

    with use_context(_revival_context(run_rec, sweep)):
        intervention = record(
            SweepIntervened,
            sweep_name=sweep,
            reason=why,
            target_kind="derivation_run",
            target_id=run_rec.pk,
            target_label=str(run_rec),
        )
        with caused_by(intervention):
            yield


def _dispatch_unit(
    engine_type: str, unit: dict, *, dispatch: bool = True, reason="initial", run_rec=None, sweep=None, why=""
) -> None:
    """Re-run one known ProductionUnit via the same per-unit primitive ``run``
    fans out to — no enumeration/orchestration is duplicated. ``reason`` records
    why this re-dispatch fired (recorded on the DerivationRun by ``acquire``).

    Called by a sweep (``sweep`` names it, ``run_rec`` is the run it is reviving),
    it also records ``SweepIntervened`` and dispatches inside the revived chain, so
    the unit's next attempt carries the sweep's Actor and the run's Correlation, and
    is caused by the intervention."""
    if sweep and run_rec is not None:
        with _intervening(run_rec, sweep, why):
            _dispatch_unit(engine_type, unit, dispatch=dispatch, reason=reason)
        return
    if dispatch:
        from .models import DerivationRun
        from .tasks import run_unit_task

        # Said first, or a worker could take it up before it is.
        known = DerivationRun.objects.filter(engine_type=engine_type, unit_hash=unit_hash(unit))
        known.update(queued_at=timezone.now())
        try:
            run_unit_task.delay(engine_type=engine_type, unit=unit, reason=reason)
        except BaseException:
            known.update(queued_at=None)
            raise
    else:
        from .engine import run_unit

        product = _product_for(engine_type)
        if product is not None:
            run_unit(product, unit, reason=reason)


def _run_again(run_rec, reason, why, *, dispatch, sweep) -> None:
    """Re-dispatch the unit of ``run_rec``, as ``sweep`` found it due."""
    _dispatch_unit(
        run_rec.engine_type,
        run_rec.unit_key,
        dispatch=dispatch,
        reason=reason,
        run_rec=run_rec,
        sweep=sweep,
        why=why,
    )


def current_input_hash(product, unit: dict) -> str:
    """The input_hash a unit would have *now*, from its inputs as last written."""
    return compute_input_hash(product.resolve_inputs(unit), product.version)


def _runs(status, engine_type=None):
    """The runs of ``status`` (one, or several) a sweep looks at — of one product, or of all — but those of
    units waiting on the queue already."""
    from .models import DerivationRun

    statuses = [status] if isinstance(status, str) else list(status)
    found = DerivationRun.objects.filter(status__in=statuses).exclude(DerivationRun.waiting_q())
    return found if engine_type is None else found.filter(engine_type=engine_type)


def _due(runs, judge) -> list[tuple]:
    """``[(run, reason, why)]`` of each of ``runs`` that ``judge(product, run)`` gives a ``(reason, why)`` to
    run again for; it gives ``None`` for one left as it is.

    What is a product's own — whether it runs, what it reads — is asked once for all its units, and their inputs
    are read many units at a time: the sweep looks at every unit there is. So nothing is run in here. A
    product, or a unit, that cannot be looked at is skipped, not fatal.
    """
    from .workflows import load

    due = []
    for engine_type, found in groupby(runs.order_by("engine_type", "pk"), key=lambda run: run.engine_type):
        with load.asking_once():
            try:
                product = _product_for(engine_type)
                found = _not_of_an_open_run(product, found) if product is not None else []
            except Exception as e:
                logger.warning("Sweep: cannot tell whether %s runs: %s", engine_type, e)
                continue
            for together in batched(sorted(found, key=_when), LOOKED_OVER_TOGETHER):
                try:
                    product.look_ahead([run.unit_key for run in together])
                except Exception as e:  # each unit's own look says which it is
                    logger.debug("Sweep: cannot look ahead for %s: %s", engine_type, e)
                for run in together:
                    try:
                        verdict = judge(product, run)
                    except Exception as e:
                        logger.warning("Sweep: cannot resolve %s: %s", run, e)
                        continue
                    if verdict is not None:
                        due.append((run, *verdict))
    return due


def _not_of_an_open_run(product, runs) -> list:
    """Those of ``runs``, of one product, that are not of a forecast run open again."""
    from .products import forecast_runs
    from .products.constants import RUN
    from .workflows import load

    runs = list(runs)
    among = {load._instant(run.unit_key[RUN]) for run in runs if RUN in (run.unit_key or {})}
    still_open = forecast_runs.open_runs(product.product, among=among) if among else set()
    return [run for run in runs if not forecast_runs.is_of_run(run.unit_key or {}, still_open)]


def _when(run_rec) -> str:
    """What puts the units whose inputs are read together near one another in time."""
    from .products.constants import PERIOD, RUN

    unit = run_rec.unit_key or {}
    return str(unit.get(PERIOD) or unit.get(RUN) or "")


def sweep_stale_units(*, dispatch: bool = True, sweep=None, engine_type=None) -> int:
    """
    The write-side mirror of ``sweep_unprocessed``: find already-computed units
    whose inputs have since changed (``staleness.input_state``) and
    recompute them — without any event. Returns the number re-dispatched.

    Only a unit whose output is there: one deleted since went by retention, or by an admin,
    whose delete re-ran its unit (``input_deletion.recompute_deleted``). One made before #1078
    is first told from its lineage to be current (``staleness.carry_over``). ``engine_type`` narrows it
    to one product.
    """
    from .models import DerivationRun
    from .staleness import InputState, carry_over, input_state

    def judge(product, run_rec):
        resolved = product.resolve_inputs(run_rec.unit_key)
        if input_state(product, run_rec, resolved) is not InputState.CHANGED or carry_over(product, run_rec, resolved):
            return None
        return DerivationRun.RetryReason.INPUT_STALE, "inputs_changed"

    ended = _runs(DerivationRun.ENDED_WITH_OUTPUT, engine_type).filter(produced_item__isnull=False)
    due = _due(ended.select_related("produced_item__collection"), judge)
    for run_rec, reason, why in due:
        _run_again(run_rec, reason, why, dispatch=dispatch, sweep=sweep)
        # Recomputing this unit will change its output, so anything derived
        # from it is stale too — propagate forward in this same pass (the
        # intermediate hasn't recomputed yet, so a hash check wouldn't catch
        # it). Walks transitively through internal intermediates.
        if run_rec.produced_item_id:
            invalidate_downstream(run_rec.produced_item, dispatch=dispatch, sweep=sweep)
    if due:
        logger.info("Sweep: re-dispatched %d stale unit(s)", len(due))
    return len(due)


def retry_failed_units(*, dispatch: bool = True, sweep=None, engine_type=None) -> int:
    """Run failed units again: at once when their inputs, or their product's digest, are no longer those they
    failed on, and otherwise while ``DerivationRun.retry_due`` says so — a fault of storage, the database or
    the time limit passes; one of the workflow or the data does not, and stays failed. Returns the number
    re-dispatched.

    One whose inputs no longer resolve is run only if it still has an output, which the engine then retracts
    (ADR 0041): it was running when its input was deleted, so the delete's own re-dispatch was refused.
    """
    from .models import DerivationRun

    def judge(product, run_rec):
        resolved = product.resolve_inputs(run_rec.unit_key)
        same = run_rec.failed_inputs == compute_input_hash(resolved, product.version)
        if product.readiness(run_rec.unit_key, resolved):
            if run_rec.failed_inputs and not same:
                return DerivationRun.RetryReason.INPUT_STALE, "inputs_changed"
            return (DerivationRun.RetryReason.FAILED_RETRY, "failed_retried") if run_rec.retry_due else None
        if run_rec.produced_item_id is not None and (not same or run_rec.retry_due):
            return DerivationRun.RetryReason.INPUT_DELETED, "inputs_lost"
        return None

    due = _due(_runs(DerivationRun.Status.FAILED, engine_type), judge)
    for run_rec, reason, why in due:
        _run_again(run_rec, reason, why, dispatch=dispatch, sweep=sweep)
    if due:
        logger.info("Sweep: re-dispatched %d failed unit(s)", len(due))
    return len(due)


def resurrect_not_ready_units(*, dispatch: bool = True, origins=None, reason=None, sweep=None) -> int:
    """
    Re-dispatch parked ``NOT_READY`` runs whose required inputs now resolve
    (ADR-0020). A unit that went not-ready waits for an input that hadn't been
    derived yet (e.g. an anomaly waiting on its normal); an arrival into a
    collection a product reads wakes it (``products.on_published``), and the
    periodic sweep catches any other.

    Readiness-gated: each candidate's inputs are resolved first and only units
    whose ``product.readiness`` now passes are dispatched — a unit whose inputs
    will never materialise stays parked as an honest ``not_ready`` row instead
    of churning the queue every sweep.

    ``origins`` narrows the scan to runs stamped with those origin keys (the
    completion wake-up scopes to the dependent products); ``None`` scans all
    parked runs (the periodic sweep). ``reason`` is recorded on the revived
    run; defaults to ``NOT_READY_SWEEP``. Returns the number re-dispatched.
    """
    from .models import DerivationRun

    if reason is None:
        reason = DerivationRun.RetryReason.NOT_READY_SWEEP
    qs = _runs(DerivationRun.Status.NOT_READY)
    if origins is not None:
        origins = list(origins)
        if not origins:
            return 0
        qs = qs.filter(origin__in=origins)

    def judge(product, run_rec):
        resolved = product.resolve_inputs(run_rec.unit_key)
        return (reason, "not_ready_revived") if product.readiness(run_rec.unit_key, resolved) else None

    due = _due(qs, judge)
    for run_rec, reason, why in due:
        _run_again(run_rec, reason, why, dispatch=dispatch, sweep=sweep)
    if due:
        logger.info("Resurrect: re-dispatched %d now-ready unit(s)", len(due))
    return len(due)


def reclaim_stale_running(*, dispatch: bool = True, sweep=None) -> int:
    """
    Re-dispatch units stuck in RUNNING past the lock timeout.

    A worker that dies mid-unit (crash, OOM, hard time-limit kill, or a dev
    auto-reload) leaves its ``DerivationRun`` in RUNNING with no live task to
    finish it. ``sweep_stale_units`` only inspects *terminal*
    (completed/skipped) runs, so without this pass such a unit is reclaimed only
    when that exact unit happens to be re-triggered by hand or a new input — it
    otherwise sits stuck indefinitely.

    Reclaiming just re-dispatches through the same per-unit primitive: when the
    new task runs, ``run_unit`` → ``DerivationRun.acquire`` atomically steals the
    stale lock (its claim query re-checks the timeout, so a still-live lock is
    never stolen) and recomputes. No ``origin`` is passed, so ``acquire`` keeps
    the run's existing product-origin stamp.

    A unit lost with ``MAX_WORKERS_LOST`` workers in a row is failed instead: what
    kills its worker each time would go on doing so (ADR 0071). Returns the number
    re-dispatched.
    """
    from .models import DerivationRun

    cutoff = timezone.now() - DerivationRun.LOCK_TIMEOUT
    stale_runs = _runs(DerivationRun.Status.RUNNING).filter(locked_at__lt=cutoff)
    reclaimed = 0
    for run_rec in stale_runs:
        product = _product_for(run_rec.engine_type)
        if product is None:
            logger.warning(
                "Sweep: stale RUNNING unit %s names no live product '%s' — leaving as-is",
                run_rec,
                run_rec.engine_type,
            )
            continue
        if not _not_of_an_open_run(product, [run_rec]):
            continue
        if run_rec.lost_too_often:
            _fail_lost(run_rec, sweep)
            continue
        logger.warning(
            "Sweep: reclaiming stale RUNNING unit %s (locked_by=%s at %s, past %s) — re-dispatching",
            run_rec,
            run_rec.locked_by or "-",
            run_rec.locked_at,
            DerivationRun.LOCK_TIMEOUT,
        )
        _dispatch_unit(
            run_rec.engine_type,
            run_rec.unit_key,
            dispatch=dispatch,
            reason=DerivationRun.RetryReason.STALE_RUNNING_RECLAIM,
            run_rec=run_rec,
            sweep=sweep,
            why="stale_running_reclaimed",
        )
        reclaimed += 1
    if reclaimed:
        logger.info("Sweep: reclaimed %d stale RUNNING unit(s)", reclaimed)
    return reclaimed


def _fail_lost(run_rec, sweep) -> None:
    """End a unit that loses its worker every time as failed, so the Failures page names it. It is run
    again when its inputs change from what they are now."""
    from django.db import transaction

    from .constants import MAX_WORKERS_LOST
    from .models import DerivationRun

    try:
        input_hash = current_input_hash(_product_for(run_rec.engine_type), run_rec.unit_key)
    except Exception as e:  # nothing to compare later: it is run again by an arrival, or by hand
        logger.warning("Sweep: cannot resolve the inputs of %s: %s", run_rec, e)
        input_hash = ""
    with transaction.atomic(), _intervening(run_rec, sweep, "worker_lost_too_often") if sweep else nullcontext():
        failed = DerivationRun.fail_lost(run_rec.pk, input_hash=input_hash)
        if failed is None:  # taken up or ended since the sweep read it: nothing was done, so nothing is recorded
            transaction.set_rollback(True)
            return
    logger.error("Sweep: %s failed — its worker was lost %d times in a row", failed, MAX_WORKERS_LOST)


def _product_for(engine_type: str):
    """The live product a run's engine type names, as the engine runs it, or ``None``."""
    from .products import product_units

    return product_units(engine_type)


def invalidate_downstream(changed_item, *, dispatch: bool = True, sweep=None) -> int:
    """
    Walk ``DerivationLink`` forward from a changed input and recompute every
    item derived from it — transitively, through internal intermediates.

    ``changed_item`` is an Item. Each derived item is
    re-run via its recorded ``DerivationRun`` (engine_type + unit_key). Returns
    the number of downstream units re-dispatched: not one of a forecast run that is open again.
    """
    from .models import DerivationLink, DerivationRun

    count = 0
    seen: set[tuple[str, int]] = set()
    products = {}
    frontier = [changed_item]
    while frontier:
        node = frontier.pop()
        links = DerivationLink.objects.filter(source_item=node)

        for link in links.select_related("derived_item__collection"):
            derived = link.derived_item
            key = ("item", derived.pk)
            if key in seen:
                continue
            seen.add(key)
            for run_rec in DerivationRun.objects.filter(produced_item=derived).exclude(DerivationRun.waiting_q()):
                if run_rec.engine_type not in products:
                    products[run_rec.engine_type] = _product_for(run_rec.engine_type)
                product = products[run_rec.engine_type]
                if product is not None and not _not_of_an_open_run(product, [run_rec]):
                    continue
                _dispatch_unit(
                    run_rec.engine_type,
                    run_rec.unit_key,
                    dispatch=dispatch,
                    reason=DerivationRun.RetryReason.INPUT_STALE,
                    run_rec=run_rec,
                    sweep=sweep,
                    why="inputs_changed",
                )
                count += 1
            frontier.append(derived)  # continue forward through intermediates
    return count
