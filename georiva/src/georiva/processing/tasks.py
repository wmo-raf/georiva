"""
Celery tasks for the derivation engine.

Per-unit compute runs on the dedicated ``georiva-processing`` queue so a heavy
backfill cannot starve live ingestion. Recovery is by the derivations sweep, a
failed unit's retries included, so Celery retries nothing.
"""

import logging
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
    # Never retried by Celery: the sweep runs a failed unit again, a bounded number of times.
    max_retries=0,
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
    engine_type: str,
    unit: dict,
    origin: str = None,
    unit_index: int = None,
    unit_total: int = None,
    reason: str = "initial",
):
    """Run a single ProductionUnit of a live derived product (one DerivationRun).

    ``engine_type`` is the product's engine type (``product:<pk>``), the name the
    DerivationRun keeps it under.

    ``unit_index``/``unit_total`` are the batch ordinal stamped at dispatch
    (``engine.run``) so each task's logs read ``[unit i/N]`` even though units
    run in independent worker processes.

    ``reason`` records why this run fired (recorded on the DerivationRun).
    """
    from georiva.processing.engine import run_unit
    from georiva.processing.models import DerivationRun
    from georiva.processing.products import product_units

    product = product_units(engine_type)
    if product is None:
        # Paused or held back since it was queued, say: once it runs again, what it is missing is queued.
        logger.error("No live product '%s' that runs — dropping unit", engine_type)
        DerivationRun.note_not_queued(engine_type, [unit])
        return

    worker_id = self.request.id or ""
    pos = f"{unit_index}/{unit_total}" if unit_index and unit_total else "?"
    logger.info(
        "[task %s] run_unit_task received product=%s origin=%s reason=%s (celery_id=%s)",
        pos,
        engine_type,
        origin,
        reason,
        worker_id or "-",
    )
    result = run_unit(
        product,
        unit,
        worker_id=worker_id,
        origin=origin,
        unit_index=unit_index,
        unit_total=unit_total,
        reason=reason,
    )
    logger.info("[task %s] run_unit_task finished product=%s → %s", pos, engine_type, result.status)

    # What a unit made is an arrival too: the products reading it run, and its parked
    # dependents wake (``products.on_unit_completed``, ADR 0020). After commit, and
    # carrying the attempt, so a consumer never reads state that is not yet visible.
    if result.status == "completed" and result.item_id:
        from django.db import transaction

        from georiva.core.models import Item
        from georiva.processing.models import DerivationAttemptFinished
        from georiva.processing.signals import unit_completed

        item = Item.objects.filter(pk=result.item_id).select_related("collection").first()
        event = DerivationAttemptFinished.objects.filter(pk=result.event_id).first()
        if item is not None:
            transaction.on_commit(
                partial(unit_completed.send, sender=None, item=item, engine_type=engine_type, event=event)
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

    Independent recovery passes, none depending on an event:
      1. ``sweep_stale_units`` — recomputes units whose inputs changed since they
         were last derived (``staleness.input_state``).
      2. ``reclaim_stale_running`` — re-dispatches units stuck in RUNNING past the
         lock timeout (a worker died mid-unit), which pass 1 never inspects.
      3. ``resurrect_not_ready_units`` — re-dispatches parked NOT_READY units
         whose required inputs now resolve (ADR-0020), which passes 1–2 never
         inspect either.
      4. ``retry_failed_units`` — re-dispatches FAILED units: at once when their
         inputs changed, else a few times, ever further apart.
      5. ``queue_every_missed`` — queues the units of live products that were never
         queued: their arrival was lost, or the broker refused them (#1078).

    None queues a unit that is waiting in the queue already (``DerivationRun.queued_at``).
    Before them, every live product calling a process whose version changed since it
    was published, and nothing else, is rebuilt (``follow_every_process_version``).
    """
    from georiva.processing.invocation import (
        reclaim_stale_running,
        resurrect_not_ready_units,
        retry_failed_units,
        sweep_stale_units,
    )
    from georiva.processing.products import follow_every_process_version, queue_every_missed

    # First, so a product calling a changed process is rebuilt rather than found changed (ADR 0066 §11).
    rebuilt = follow_every_process_version()
    input_stale = sweep_stale_units(sweep="derivations")
    reclaimed = reclaim_stale_running(sweep="derivations")
    revived = resurrect_not_ready_units(sweep="derivations")
    retried = retry_failed_units(sweep="derivations")
    missed = queue_every_missed()
    logger.info(
        "sweep_derivations: %d products rebuilt for a changed process, %d input-stale re-dispatched, "
        "%d stale-RUNNING reclaimed, %d not-ready revived, %d failed retried, %d missed queued",
        rebuilt,
        input_stale,
        reclaimed,
        revived,
        retried,
        missed,
    )
    return {
        "rebuilt": rebuilt,
        "input_stale": input_stale,
        "reclaimed": reclaimed,
        "revived": revived,
        "retried": retried,
        "missed": missed,
    }


@app.task(
    name="georiva.processing.tasks.catch_up_product",
    base=ChainedTask,
    bind=True,
    # Its units wait on georiva-processing; finding them is a sweep's work, of one product.
    queue="georiva-default",
    acks_late=True,
    max_retries=0,
)
def catch_up_product(self, product_id: int):
    """Queue what a product missed while it was paused, or held back by one it reads (``products.catch_up``)."""
    from georiva.processing.models import DerivedProduct
    from georiva.processing.products import catch_up

    product = DerivedProduct.objects.filter(pk=product_id).select_related("organisation").first()
    return catch_up(product) if product is not None else 0


@app.task(
    name="georiva.processing.tasks.preview_task",
    # It records no event and changes nothing GeoRiva holds: a context is welcome, never needed.
    base=ReadSideTask,
    bind=True,
    max_retries=0,
    acks_late=True,
    # One that kills the worker would kill it again, in front of everyone else's; its page gives
    # up on it (ADR 0071).
    reject_on_worker_lost=False,
    # A person waits on it: never behind a product's backfill on georiva-processing (ADR 0066 §25).
    queue="georiva-previews",
    soft_time_limit=RUN_UNIT_SOFT_TIME_LIMIT_SECONDS,
    time_limit=RUN_UNIT_HARD_TIME_LIMIT_SECONDS,
)
def preview_task(
    self,
    organisation_id: int,
    graph: dict,
    parameters: dict,
    key: str,
    width: int,
    display: dict | None = None,
    catalog_id: int | None = None,
):
    """Compute one unit of a derived product, up to a step, as a preview (ADR 0066 §25).

    Given the graph and its parameters as they were when it was asked for, so a
    draft changed meanwhile does not change what is drawn under this key. Writes to
    the ``previews`` bucket only. A failure is written there too, and said on the page.
    ``catalog_id`` is the catalog the product writes to: its areas are clipped as it clips.
    """
    from georiva.core.models import Catalog
    from georiva.organisations.models import Organisation
    from georiva.processing.previews import make

    organisation = Organisation.objects.filter(pk=organisation_id).first()
    if organisation is None:
        logger.info("preview_task: organisation %s is gone", organisation_id)
        return None
    return make(
        organisation=organisation,
        graph=graph,
        parameters=parameters,
        key=key,
        width=width,
        display=display,
        catalog=Catalog.objects.filter(pk=catalog_id, organisation=organisation).first(),
    )
