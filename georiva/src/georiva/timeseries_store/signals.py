"""A closing run updates its Collection's Timeseries store (ADR 0058, ADR 0026),
and so does a Variable kept in it or left out of it (#911).

Only a Collection on the Full Zarr route keeps a store: one on Direct never
gets a record, so nothing is ever written for it. A change of a Collection's
chunk override (#915) marks its store stale too: the build that follows
rewrites it in the new chunk. Connected in ``AppConfig.ready``.
"""

from django.db import transaction
from django.db.models.signals import post_save, pre_save

from georiva.core.build_discipline import hooks
from georiva.events.context import ensure_context
from georiva.ingestion.domain_signals import run_ingestion_closed

from .models import TimeseriesStore
from .override import OVERRIDE_FIELDS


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


def on_variable_saved(sender, instance, **kwargs) -> None:
    """Update the store, once the save commits, when a Variable is kept in it
    but not yet held (its array is backfilled) or left out but still held (its
    array is dropped). A Collection without a store has nothing to update: its
    first build writes only the Variables kept then."""
    collection = instance.collection
    if not keeps_a_store(collection):
        return
    store = TimeseriesStore.objects.filter(collection=collection).first()
    if store is None or instance.in_timeseries_store == (instance.slug in store.held_variables):
        return

    def update():
        from .tasks import dispatch_update

        store.mark_stale()
        with ensure_context(actor="system:timeseries_store", organisation_id=collection.catalog.organisation_id):
            dispatch_update(store, claimed_by="variable-kept" if instance.in_timeseries_store else "variable-left-out")

    transaction.on_commit(update)


run_ingestion_closed.connect(on_run_closed, dispatch_uid="georiva.timeseries_store.on_run_closed")


def remember_override(sender, instance, **kwargs) -> None:
    """Keep the chunk override the Collection had before this save."""
    instance._saved_chunk_override = (
        sender.objects.filter(pk=instance.pk).values_list(*OVERRIDE_FIELDS).first() if instance.pk else None
    )


def on_override_changed(sender, instance, created, **kwargs) -> None:
    """Mark the store stale and dispatch its rewrite, when the override changed."""
    from .tasks import dispatch_update

    before = getattr(instance, "_saved_chunk_override", None)
    if created or before is None or before == tuple(getattr(instance, name) for name in OVERRIDE_FIELDS):
        return
    if not keeps_a_store(instance):
        return
    store = TimeseriesStore.objects.filter(collection=instance).first()
    if store is None:
        return  # its first write takes the override as it stands
    store.mark_stale()
    with ensure_context(actor="system:timeseries_store", organisation_id=instance.catalog.organisation_id):
        dispatch_update(store, claimed_by="chunk-override")


pre_save.connect(
    remember_override, sender="georivacore.Collection", dispatch_uid="georiva.timeseries_store.remember_override"
)
post_save.connect(
    on_override_changed, sender="georivacore.Collection", dispatch_uid="georiva.timeseries_store.on_override_changed"
)
post_save.connect(on_variable_saved, sender="georivacore.Variable", dispatch_uid="georiva.timeseries_store.on_variable")
