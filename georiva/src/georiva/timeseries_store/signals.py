"""A closing run updates its Collection's Timeseries store (ADR 0058, ADR 0026),
and so does a Variable kept in it or left out of it (#911); switching the
Collection's Timeseries route backfills or retires it (#910).

Only a Collection on the Full Zarr route keeps a store: one that was never on
it has no record, so nothing is ever written for it. Switching to Full Zarr
dispatches a backfill — the update writes one closed run per task and queues
the next, so a long backfill shares the bookkeeping queue and a failure costs
one run, retried by the sweep. Switching back to Direct blocks the store at
once: reads go Direct (the service asks the route), no update writes, and the
store is kept, unused, until an admin confirms deleting it
(:meth:`.models.TimeseriesStore.discard`). A change of the Collection's chunk
override (#915) marks its store stale too: the updates that follow rewrite it in
the new chunk, one run or period per task (``writer.rewrite_step``).

Deleting local COG assets — retention, asset cleanup, an item deleted —
dispatches, once the delete commits, the update of every store on Full Zarr
that no longer holds its runs or periods as they now are (#912): it rewrites
each from the COGs left, or drops it. Deleting a store's record — with its
Collection, catalog or organisation — deletes its repository on the zarr
bucket, once the delete commits. Connected in ``AppConfig.ready``.
"""

from django.db import connections, transaction
from django.db.models.signals import post_delete, post_save, pre_save

from georiva.core.build_discipline import hooks
from georiva.core.models import Collection
from georiva.events.context import ensure_context
from georiva.ingestion.domain_signals import run_ingestion_closed

from .models import TimeseriesStore
from .override import OVERRIDE_FIELDS


@hooks.blocked_reason_for(TimeseriesStore)
def store_blocked_reason(store) -> str | None:
    from . import periods, writer

    if not store.collection.keeps_timeseries_store:
        return "This collection's timeseries route is Direct: it keeps no timeseries store."
    if periods.keeps_periods(store.collection):
        return periods.blocked_reason(store.collection)
    return writer.blocked_reason(store.collection)


def on_run_closed(sender, run, **kwargs) -> None:
    """Mark the store stale and dispatch its update, for a Collection on Full Zarr."""
    from .tasks import dispatch_update

    collection = run.collection
    if not collection.keeps_timeseries_store:
        return
    store = TimeseriesStore.of(collection)
    store.mark_stale()
    with ensure_context(actor="system:timeseries_store", organisation_id=collection.catalog.organisation_id):
        dispatch_update(store, claimed_by="run-closed")


def on_variable_saved(sender, instance, **kwargs) -> None:
    """Update the store, once the save commits, when a Variable is kept in it
    but not yet held (its array is backfilled) or left out but still held (its
    array is dropped). A Collection without a store has nothing to update: its
    first build writes only the Variables kept then."""
    collection = instance.collection
    if not collection.keeps_timeseries_store:
        return
    store = TimeseriesStore.objects.filter(collection=collection).first()
    if store is None:
        return
    if instance.in_timeseries_store == (instance.slug in store.held_variables) and not store.refused:
        return  # with something refused, which Variables are written decides whether it is tried again

    def update():
        from .tasks import dispatch_update

        store.mark_stale()
        with ensure_context(actor="system:timeseries_store", organisation_id=collection.catalog.organisation_id):
            dispatch_update(store, claimed_by="variable-kept" if instance.in_timeseries_store else "variable-left-out")

    transaction.on_commit(update)


run_ingestion_closed.connect(on_run_closed, dispatch_uid="georiva.timeseries_store.on_run_closed")
post_save.connect(on_variable_saved, sender="georivacore.Variable", dispatch_uid="georiva.timeseries_store.on_variable")


def remember_route(sender, instance, **kwargs) -> None:
    """Note the route and chunk override the Collection is saved from, for
    :func:`on_route_saved` and :func:`on_override_saved`."""
    before = (
        Collection.objects.filter(pk=instance.pk).values_list("timeseries_route", *OVERRIDE_FIELDS).first()
        if instance.pk
        else None
    )
    instance._timeseries_route_before = before[0] if before else None
    instance._chunk_override_before = tuple(before[1:]) if before else None


def on_route_saved(sender, instance, created, **kwargs) -> None:
    """Backfill the store of a Collection switched to Full Zarr; block that of one switched to Direct."""
    before = getattr(instance, "_timeseries_route_before", None)
    if created or before == instance.timeseries_route:
        return
    if instance.keeps_timeseries_store:
        transaction.on_commit(lambda: backfill(instance))
        return
    store = TimeseriesStore.objects.filter(collection=instance).first()
    if store is not None:
        # Forced, so a READY store is blocked too; one a worker holds blocks itself before it writes.
        TimeseriesStore.block_unless_buildable(store.pk, force=True)


def on_override_saved(sender, instance, created, **kwargs) -> None:
    """Rewrite the store of a Collection on Full Zarr whose chunk override changed (#915).
    A store not written yet takes the override as it stands at its first write."""
    before = getattr(instance, "_chunk_override_before", None)
    if created or before is None or before == tuple(getattr(instance, name) for name in OVERRIDE_FIELDS):
        return
    if not instance.keeps_timeseries_store:
        return
    store = TimeseriesStore.objects.filter(collection=instance).first()
    if store is None:
        return

    def rewrite():
        from .tasks import dispatch_update

        store.mark_stale()
        with ensure_context(actor="system:timeseries_store", organisation_id=instance.catalog.organisation_id):
            dispatch_update(store, claimed_by="chunk-override")

    transaction.on_commit(rewrite)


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
post_save.connect(on_override_saved, sender=Collection, dispatch_uid="georiva.timeseries_store.on_override_saved")


_PENDING_ATTR = "_georiva_timeseries_store_pending_removals"


class _PendingRemovals:
    """The Variables one transaction has deleted local COGs of, flushed on its commit."""

    def __init__(self, using: str):
        self.using = using
        self.variable_ids: set[int] = set()

    def flush(self) -> None:
        connection = connections[self.using]
        if getattr(connection, _PENDING_ATTR, None) is self:
            delattr(connection, _PENDING_ATTR)
        update_after_removal(self.variable_ids)


def _pending_for(using: str) -> _PendingRemovals:
    """This transaction's buffer; one whose flush is no longer pending (a rollback) is replaced."""
    connection = connections[using]
    pending = getattr(connection, _PENDING_ATTR, None)
    if pending is not None and any(func == pending.flush for _, func, _ in connection.run_on_commit):
        return pending
    pending = _PendingRemovals(using)
    setattr(connection, _PENDING_ATTR, pending)
    return pending


def on_asset_deleted(sender, instance, using, **kwargs) -> None:
    """Note the Variable of a local COG deleted, for :func:`update_after_removal` once the delete commits."""
    from georiva.core import values

    if not instance.variable_id or not values.is_local_cog(instance):
        return
    pending = _pending_for(using)
    first = not pending.variable_ids
    pending.variable_ids.add(instance.variable_id)
    # Registered after the add: outside a transaction on_commit runs at once.
    if first:
        transaction.on_commit(pending.flush, using=using)


def update_after_removal(variable_ids) -> None:
    """Dispatch the update of each store on Full Zarr, of these Variables'
    Collections, that no longer holds its runs or periods as they now are."""
    from . import writer
    from .tasks import dispatch_update

    stores = TimeseriesStore.objects.filter(
        collection__timeseries_route=Collection.TimeseriesRoute.FULL_ZARR,
        collection__variables__id__in=list(variable_ids),
    ).distinct()
    for store in stores.select_related("collection__catalog"):
        if store.blocked_reason() or not writer.needs_update(store):
            continue
        store.mark_stale()
        with ensure_context(actor="system:timeseries_store", organisation_id=store.collection.catalog.organisation_id):
            dispatch_update(store, claimed_by="assets-removed")


post_delete.connect(on_asset_deleted, sender="georivacore.Asset", dispatch_uid="georiva.timeseries_store.on_asset")


def on_store_deleted(sender, instance, using, **kwargs) -> None:
    """Delete the store's repository once the delete of its record commits —
    with its Collection, catalog or organisation, or discarded by an admin."""

    def delete_repository():
        from .tasks import delete_timeseries_store_repository

        delete_timeseries_store_repository.delay(instance.repo_path)

    transaction.on_commit(delete_repository, using=using)


post_delete.connect(on_store_deleted, sender=TimeseriesStore, dispatch_uid="georiva.timeseries_store.on_store_deleted")
