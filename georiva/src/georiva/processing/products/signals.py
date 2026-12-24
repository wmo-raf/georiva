"""The receivers through which ingestion, the engine and forecast runs reach products."""

from __future__ import annotations

import logging

from . import arrivals, engine_adapter, forecast_runs, run_modes, unit_list

logger = logging.getLogger(__name__)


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
        arrivals.on_published(collection, items)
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
            arrivals.on_published(item.collection, [item])
    except Exception:
        logger.exception("Running products for item %s failed", item.pk)


def on_run_closed(sender, run, **kwargs) -> None:
    """A forecast run closed: run each live per-run product reading it for that run's windows (ADR 0066 §9).

    A run that reopens and closes again runs them again; unchanged outputs are skipped as current.
    """
    from georiva.events.context import ensure_context

    from ..engine import run as run_engine
    from ..models import DerivedProduct

    live = DerivedProduct.objects.filter(state=DerivedProduct.State.LIVE, run_mode__in=run_modes.making_forecasts())
    trigger = {"run_closed": {"collection": run.collection_id, "reference_time": unit_list._iso(run.reference_time)}}
    for product in live.select_related("organisation"):
        if run.collection_id not in {c.pk for c in forecast_runs.run_collections(product)}:
            continue
        if not arrivals._runnable(product):
            logger.warning("%s changed since it was published: its runs wait for it to be published", product)
            continue
        with ensure_context(actor="system:products", organisation_id=product.organisation_id):
            try:
                units = engine_adapter.ProductUnits(product)
                run_engine(units, trigger, origin=product.engine_type, reason="input_arrived")
            except Exception:
                # One product that cannot run costs only itself.
                logger.exception("Product %s could not run for the closed run %s", product.pk, run.pk)
