"""
Invocation surface for the derivation engine: the sweeps and the redispatch of known units.

Every path re-runs a unit through the one per-unit primitive (``run_unit_task``),
finding the live product that owns it by its engine type (``products.product_units``):

- ``sweep_stale_units`` — recompute units whose inputs changed since they ran;
- ``reclaim_stale_running`` — re-dispatch units a dead worker left RUNNING;
- ``resurrect_not_ready_units`` — revive parked units whose inputs now resolve (ADR 0020);
- ``invalidate_downstream`` — walk ``DerivationLink`` forward from a changed input
  through its derived items (transitively) and re-dispatch each one.

See docs/adr/0005-generic-derivation-engine.md.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager, nullcontext

logger = logging.getLogger(__name__)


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
        from .tasks import run_unit_task

        run_unit_task.delay(engine_type=engine_type, unit=unit, reason=reason)
    else:
        from .engine import run_unit

        product = _product_for(engine_type)
        if product is not None:
            run_unit(product, unit, reason=reason)


def current_input_hash(product, unit: dict) -> str:
    """The input_hash a unit would have *now*, from its inputs as last written."""
    from .units import compute_input_hash

    return compute_input_hash(product.resolve_inputs(unit), product.version)


def sweep_stale_units(*, dispatch: bool = True, sweep=None) -> int:
    """
    The write-side mirror of ``sweep_unprocessed``: find already-computed units
    whose inputs have since changed (``staleness.input_state``) and
    recompute them — without any event. Returns the number re-dispatched.

    Only a unit whose output is there: one deleted since went by retention, or by an admin,
    whose delete re-ran its unit (``input_deletion.recompute_deleted``). One made before #1078
    is first told from its lineage to be current (``staleness.carry_over``).
    """
    from .models import DerivationRun
    from .staleness import InputState, carry_over, input_state

    stale = 0
    ended = DerivationRun.objects.filter(status__in=DerivationRun.ENDED_WITH_OUTPUT, produced_item__isnull=False)
    for run_rec in ended.select_related("produced_item__collection"):
        product = _product_for(run_rec.engine_type)
        if product is None:
            continue
        try:
            resolved = product.resolve_inputs(run_rec.unit_key)
            changed = input_state(product, run_rec, resolved) is InputState.CHANGED
            changed = changed and not carry_over(product, run_rec, resolved)
        except Exception as e:  # a product that can't resolve is skipped, not fatal
            logger.warning("Sweep: cannot tell whether the inputs of %s changed: %s", run_rec, e)
            continue
        if changed:
            _dispatch_unit(
                run_rec.engine_type,
                run_rec.unit_key,
                dispatch=dispatch,
                reason=DerivationRun.RetryReason.INPUT_STALE,
                run_rec=run_rec,
                sweep=sweep,
                why="inputs_changed",
            )
            stale += 1
            # Recomputing this unit will change its output, so anything derived
            # from it is stale too — propagate forward in this same pass (the
            # intermediate hasn't recomputed yet, so a hash check wouldn't catch
            # it). Walks transitively through internal intermediates.
            if run_rec.produced_item_id:
                invalidate_downstream(run_rec.produced_item, dispatch=dispatch, sweep=sweep)
    stale += _redispatch_failed_orphans(dispatch=dispatch, sweep=sweep)
    if stale:
        logger.info("Sweep: re-dispatched %d stale unit(s)", stale)
    return stale


def _redispatch_failed_orphans(*, dispatch: bool, sweep) -> int:
    """Re-run failed units still serving an item whose inputs no longer resolve (ADR 0041).

    A unit RUNNING when its input was deleted refuses the delete's re-dispatch at
    the lock, and its own attempt then fails on the vanished input — leaving the
    item it produced earlier served, and a FAILED run the hash pass above never
    looks at. Re-running it lets the engine retract the item. A failed unit whose
    inputs still resolve is left to its own retries.
    """
    from .models import DerivationRun

    count = 0
    failed = DerivationRun.objects.filter(status=DerivationRun.Status.FAILED, produced_item__isnull=False)
    for run_rec in failed:
        product = _product_for(run_rec.engine_type)
        if product is None:
            continue
        try:
            if product.readiness(run_rec.unit_key, product.resolve_inputs(run_rec.unit_key)):
                continue
        except Exception as e:  # a product that can't resolve is skipped, not fatal
            logger.warning("Sweep: cannot resolve %s: %s", run_rec, e)
            continue
        _dispatch_unit(
            run_rec.engine_type,
            run_rec.unit_key,
            dispatch=dispatch,
            reason=DerivationRun.RetryReason.INPUT_DELETED,
            run_rec=run_rec,
            sweep=sweep,
            why="inputs_lost",
        )
        count += 1
    return count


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
    qs = DerivationRun.objects.filter(status=DerivationRun.Status.NOT_READY)
    if origins is not None:
        origins = list(origins)
        if not origins:
            return 0
        qs = qs.filter(origin__in=origins)

    revived = 0
    for run_rec in qs:
        product = _product_for(run_rec.engine_type)
        if product is None:
            continue
        try:
            resolved = product.resolve_inputs(run_rec.unit_key)
        except Exception as e:  # a unit that can't resolve is skipped, not fatal
            logger.warning("Resurrect: cannot resolve %s: %s", run_rec, e)
            continue
        if not product.readiness(run_rec.unit_key, resolved):
            continue
        _dispatch_unit(
            run_rec.engine_type,
            run_rec.unit_key,
            dispatch=dispatch,
            reason=reason,
            run_rec=run_rec,
            sweep=sweep,
            why="not_ready_revived",
        )
        revived += 1
    if revived:
        logger.info("Resurrect: re-dispatched %d now-ready unit(s)", revived)
    return revived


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
    from django.utils import timezone

    from .models import DerivationRun

    cutoff = timezone.now() - DerivationRun.LOCK_TIMEOUT
    stale_runs = DerivationRun.objects.filter(
        status=DerivationRun.Status.RUNNING,
        locked_at__lt=cutoff,
    )
    reclaimed = 0
    for run_rec in stale_runs:
        if _product_for(run_rec.engine_type) is None:
            logger.warning(
                "Sweep: stale RUNNING unit %s names no live product '%s' — leaving as-is",
                run_rec,
                run_rec.engine_type,
            )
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
    """End a unit that loses its worker every time as failed, so the Failures page names it."""
    from django.db import transaction

    from .constants import MAX_WORKERS_LOST
    from .models import DerivationRun

    with transaction.atomic(), _intervening(run_rec, sweep, "worker_lost_too_often") if sweep else nullcontext():
        failed = DerivationRun.fail_lost(run_rec.pk)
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
    the number of downstream units re-dispatched.
    """
    from .models import DerivationLink, DerivationRun

    count = 0
    seen: set[tuple[str, int]] = set()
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
            for run_rec in DerivationRun.objects.filter(produced_item=derived):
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
