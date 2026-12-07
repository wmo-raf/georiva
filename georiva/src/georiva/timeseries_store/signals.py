"""A closing run updates its Collection's Timeseries store (ADR 0058, ADR 0026).

Only a Collection on the Full Zarr route keeps a store: one on Direct never
gets a record, so nothing is ever written for it. Connected in ``AppConfig.ready``.
"""

from georiva.core.build_discipline import hooks
from georiva.events.context import ensure_context
from georiva.ingestion.domain_signals import run_ingestion_closed

from .models import TimeseriesStore


def keeps_a_store(collection) -> bool:
    return collection.timeseries_route == collection.TimeseriesRoute.FULL_ZARR


@hooks.blocked_reason_for(TimeseriesStore)
def store_blocked_reason(store) -> str | None:
    from . import periods

    if not keeps_a_store(store.collection):
        return "This collection's timeseries route is Direct: it keeps no timeseries store."
    if periods.keeps_periods(store.collection):
        return periods.blocked_reason(store.collection)
    return None


def on_run_closed(sender, run, **kwargs) -> None:
    """Mark the store stale and dispatch its update, for a Collection on Full Zarr."""
    from .tasks import dispatch_update

    collection = run.collection
    if not keeps_a_store(collection):
        return
    store = TimeseriesStore.of(collection)
    store.mark_stale()
    with ensure_context(actor="system:timeseries_store", organisation_id=collection.catalog.organisation_id):
        dispatch_update(store, claimed_by="run-closed")


run_ingestion_closed.connect(on_run_closed, dispatch_uid="georiva.timeseries_store.on_run_closed")
