"""A closing run updates its Collection's Timeseries store (ADR 0058, ADR 0026),
and switching the Collection's Timeseries route backfills or retires it.

Only a Collection on the Full Zarr route keeps a store: one that was never on
it has no record, so nothing is ever written for it. Switching to Full Zarr
dispatches a backfill — the update writes one closed run per task and queues
the next, so a long backfill shares the bookkeeping queue and a failure costs
one run, retried by the sweep. Switching back to Direct blocks the store at
once: reads go Direct (the service asks the route), no update writes, and the
store is kept, unused, until an admin confirms deleting it
(:meth:`.models.TimeseriesStore.discard`). Connected in ``AppConfig.ready``.
"""

from django.db import transaction
from django.db.models.signals import post_save, pre_save

from georiva.core.build_discipline import hooks
from georiva.core.models import Collection
from georiva.events.context import ensure_context
from georiva.ingestion.domain_signals import run_ingestion_closed

from .models import TimeseriesStore


def keeps_a_store(collection) -> bool:
    return collection.timeseries_route == collection.TimeseriesRoute.FULL_ZARR


@hooks.blocked_reason_for(TimeseriesStore)
def store_blocked_reason(store) -> str | None:
    if not keeps_a_store(store.collection):
        return "This collection's timeseries route is Direct: it keeps no timeseries store."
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


def remember_route(sender, instance, **kwargs) -> None:
    """Note the route the Collection is saved from, for :func:`on_route_saved`."""
    instance._timeseries_route_before = (
        Collection.objects.filter(pk=instance.pk).values_list("timeseries_route", flat=True).first()
        if instance.pk
        else None
    )


def on_route_saved(sender, instance, created, **kwargs) -> None:
    """Backfill the store of a Collection switched to Full Zarr; block that of one switched to Direct."""
    before = getattr(instance, "_timeseries_route_before", None)
    if created or before == instance.timeseries_route:
        return
    if keeps_a_store(instance):
        transaction.on_commit(lambda: backfill(instance))
        return
    store = TimeseriesStore.objects.filter(collection=instance).first()
    if store is not None:
        # Forced, so a READY store is blocked too; one a worker holds blocks itself before it writes.
        TimeseriesStore.block_unless_buildable(store.pk, force=True)


def backfill(collection) -> None:
    """Dispatch the update that writes every closed run the store does not hold."""
    from .tasks import dispatch_update

    store = TimeseriesStore.of(collection)
    store.reset_backoff()  # unblocks one kept from an earlier time on Full Zarr
    store.mark_stale()  # runs may have closed while it was off
    with ensure_context(actor="system:timeseries_store", organisation_id=collection.catalog.organisation_id):
        dispatch_update(store, claimed_by="backfill")


pre_save.connect(remember_route, sender=Collection, dispatch_uid="georiva.timeseries_store.remember_route")
post_save.connect(on_route_saved, sender=Collection, dispatch_uid="georiva.timeseries_store.on_route_saved")
