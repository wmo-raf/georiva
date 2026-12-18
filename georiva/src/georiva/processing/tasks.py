"""
Celery tasks for the derivation engine.

Per-unit compute runs on the dedicated ``georiva-processing`` queue so a heavy
backfill cannot starve live ingestion. Recovery is via the backfill sweep
(a later slice), so retries are bounded.
"""

import logging
from contextlib import nullcontext
from functools import partial

from georiva.config.celery import app
from georiva.events.tasks import ChainedTask, ReadSideTask, SweepTask
from georiva.processing.constants import (
    RUN_UNIT_HARD_TIME_LIMIT_SECONDS,
    RUN_UNIT_SOFT_TIME_LIMIT_SECONDS,
)
from georiva.utils.periodic import PeriodicSpec, register_periodic_tasks

logger = logging.getLogger(__name__)


@app.on_after_finalize.connect
def setup_periodic_tasks(sender, **kwargs):
    """Register the periodic backfill sweep (mirror of sweep_unprocessed)."""
    from django_celery_beat.models import IntervalSchedule

    register_periodic_tasks(
        [
            PeriodicSpec(
                "georiva.processing.sweep_derivations",
                "georiva.processing.tasks.sweep_derivations",
                5,
                IntervalSchedule.MINUTES,
            )
        ],
        # DB may be unavailable at import/finalize time
        log=logger.debug,
    )


@app.task(
    name="georiva.processing.tasks.run_unit_task",
    base=ChainedTask,
    bind=True,
    max_retries=2,
    acks_late=True,
    queue="georiva-processing",
    # Bound a single unit so a hung/thrashing task can't run indefinitely: the
    # soft limit raises inside the task (run_unit catches it → mark_failed →
    # releases the lock immediately); the hard limit force-kills as a backstop.
    # DerivationRun.LOCK_TIMEOUT is aligned just above the hard limit.
    soft_time_limit=RUN_UNIT_SOFT_TIME_LIMIT_SECONDS,
    time_limit=RUN_UNIT_HARD_TIME_LIMIT_SECONDS,
)
def run_unit_task(
    self,
    recipe_type: str,
    unit: dict,
    origin: str = None,
    unit_index: int = None,
    unit_total: int = None,
    reason: str = "initial",
):
    """Run a single ProductionUnit for a recipe (one DerivationRun).

    ``unit_index``/``unit_total`` are the batch ordinal stamped at dispatch
    (``engine.run``) so each task's logs read ``[unit i/N]`` even though units
    run in independent worker processes.

    ``reason`` records why this run fired (recorded on the DerivationRun). A
    Celery auto-retry (``self.request.retries > 0``) overrides it — from the
    operator's view the most recent trigger is the retry itself, not whatever
    originally dispatched the unit.
    """
    from georiva.processing.engine import run_unit
    from georiva.processing.models import DerivationRun
    from georiva.processing.registry import recipe_registry

    recipe = recipe_registry.get(recipe_type)
    if recipe is None:
        logger.error("Unknown recipe '%s' — dropping unit", recipe_type)
        return

    if self.request.retries:
        reason = DerivationRun.RetryReason.CELERY_RETRY

    worker_id = self.request.id or ""
    pos = f"{unit_index}/{unit_total}" if unit_index and unit_total else "?"
    logger.info(
        "[task %s] run_unit_task received recipe=%s origin=%s reason=%s (celery_id=%s)",
        pos,
        recipe_type,
        origin,
        reason,
        worker_id or "-",
    )
    result = run_unit(
        recipe,
        unit,
        worker_id=worker_id,
        origin=origin,
        unit_index=unit_index,
        unit_total=unit_total,
        reason=reason,
    )
    logger.info("[task %s] run_unit_task finished recipe=%s → %s", pos, recipe_type, result.status)

    # Completion chaining: a produced Published item is itself a derivation
    # input, so stream a downstream trigger to its consumers (internal
    # intermediates → their dependent products).
    if result.status == "completed" and result.item_id:
        from django.db import transaction

        from georiva.core.models import Item
        from georiva.events.context import caused_by
        from georiva.processing.invocation import (
            dispatch_for_trigger,
            published_item_trigger,
        )
        from georiva.processing.models import DerivationAttemptFinished
        from georiva.processing.signals import unit_completed

        item = Item.objects.filter(pk=result.item_id).select_related("collection").first()
        event = DerivationAttemptFinished.objects.filter(pk=result.event_id).first()
        if item is not None:
            # Everything this completion sets in motion is caused by the attempt that
            # completed: downstream units, and the wake-up of parked dependents.
            with caused_by(event) if event is not None else nullcontext():
                dispatch_for_trigger(published_item_trigger(item))
                # Wake-up for parked dependents (ADR-0020): recipes ignore
                # published triggers by design (double-fire guard), so units that
                # went not_ready waiting for this item are revived through the
                # feed layer's signal receiver instead. After commit, and carrying
                # the event, so a consumer never reads state that is not yet visible.
                transaction.on_commit(
                    partial(unit_completed.send, sender=None, item=item, recipe_type=recipe_type, event=event)
                )


@app.task(
    name="georiva.processing.tasks.sweep_derivations",
    base=SweepTask,
    sweep_name="derivations",
    queue="georiva-default",
)
def sweep_derivations():
    """
    Periodic backfill sweep — the write-side mirror of ``sweep_unprocessed``.

    Three independent recovery passes, none depending on an event:
      1. ``sweep_stale_units`` — recomputes units whose inputs changed since they
         were last derived (recorded ``input_hash`` ≠ current).
      2. ``reclaim_stale_running`` — re-dispatches units stuck in RUNNING past the
         lock timeout (a worker died mid-unit), which pass 1 never inspects.
      3. ``resurrect_not_ready_units`` — re-dispatches parked NOT_READY units
         whose required inputs now resolve (ADR-0020), which passes 1–2 never
         inspect either.
    """
    from georiva.processing.invocation import (
        reclaim_stale_running,
        resurrect_not_ready_units,
        sweep_stale_units,
    )

    input_stale = sweep_stale_units(sweep="derivations")
    reclaimed = reclaim_stale_running(sweep="derivations")
    revived = resurrect_not_ready_units(sweep="derivations")
    logger.info(
        "sweep_derivations: %d input-stale re-dispatched, %d stale-RUNNING reclaimed, %d not-ready revived",
        input_stale,
        reclaimed,
        revived,
    )
    return {"input_stale": input_stale, "reclaimed": reclaimed, "revived": revived}


@app.task(
    name="georiva.processing.tasks.run_recipe_task",
    base=ChainedTask,
    queue="georiva-default",
)
def run_recipe_task(recipe_type: str, selector: dict = None):
    """Enumerate a recipe's units for a selector and fan out per-unit tasks."""
    from georiva.processing.engine import run
    from georiva.processing.registry import recipe_registry

    recipe = recipe_registry.get(recipe_type)
    if recipe is None:
        logger.error("Unknown recipe '%s'", recipe_type)
        return

    run(recipe, selector or {}, dispatch=True)


@app.task(
    name="georiva.processing.tasks.preview_task",
    # It records no event and changes nothing GeoRiva holds: a context is welcome, never needed.
    base=ReadSideTask,
    bind=True,
    max_retries=0,
    acks_late=True,
    queue="georiva-processing",
    soft_time_limit=RUN_UNIT_SOFT_TIME_LIMIT_SECONDS,
    time_limit=RUN_UNIT_HARD_TIME_LIMIT_SECONDS,
)
def preview_task(self, organisation_id: int, graph: dict, parameters: dict, key: str, width: int):
    """Compute one unit of a derived product, up to a step, as a preview (ADR 0066 §25).

    Given the graph and its parameters as they were when it was asked for, so a
    draft changed meanwhile does not change what is drawn under this key. Writes to
    the ``previews`` bucket only. A failure is written there too, and said on the page.
    """
    from georiva.organisations.models import Organisation
    from georiva.processing.previews import make

    organisation = Organisation.objects.filter(pk=organisation_id).first()
    if organisation is None:
        logger.info("preview_task: organisation %s is gone", organisation_id)
        return None
    return make(organisation=organisation, graph=graph, parameters=parameters, key=key, width=width)
