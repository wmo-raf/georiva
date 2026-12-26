"""A change of Download access rewrites the assets bucket policy (ADR 0057 §6).

Any save of a catalog, collection or variable that moves a denied prefix (its
setting, a collection's visibility, whether it is active, its slug, or where it sits) is measured
first and refused when the policy would no longer fit, so neither the setting
nor the policy changes. A save that passes rewrites the policy once its
transaction commits, on ``georiva-default``. Several nodes saved as one change
are measured as one, and rewrite it once (:func:`saved_together`).

Deleting one rewrites it too, once the delete commits: a deleted node's prefix
would otherwise keep its place in the policy's budget, and deny the files of a
``public`` collection made later under the same slug. A delete only ever shrinks
the policy, so it is never refused. A catalog's delete cascades to every
collection and variable under it; the transaction rewrites the policy once.

A rewrite that cannot be queued is left to the periodic reconcile
(``tasks.reconcile_assets_bucket_policy``): the change is committed by then, so
failing the request would report a saved change as unsaved.

A queryset ``update()`` bypasses this, as it bypasses every signal: change
Download access through ``save()``.
"""

import logging
from contextlib import contextmanager
from contextvars import ContextVar

from django.conf import settings
from django.db import connections, transaction
from django.db.models.signals import post_delete, pre_save

from georiva.downloads.bucket_policy import PREFIX_FIELDS, measure_change, measure_together

logger = logging.getLogger(__name__)

#: The nodes being saved as one change, already measured, as ``(model, pk)``.
_measured: ContextVar[frozenset] = ContextVar("georiva_policy_measured_together", default=frozenset())


def _dispatch_rewrite():
    from georiva.downloads.tasks import rewrite_assets_bucket_policy

    try:
        rewrite_assets_bucket_policy.delay()
    except Exception:
        logger.exception("Assets bucket policy rewrite not queued; the periodic reconcile will apply it")


def measure_and_schedule_rewrite(sender, instance, raw=False, update_fields=None, **kwargs):
    if raw or (sender, instance.pk) in _measured.get():
        return
    if measure_change(instance, update_fields) and settings.GEORIVA_STORAGE_BACKEND == "s3":
        transaction.on_commit(_dispatch_rewrite)


@contextmanager
def saved_together(nodes):
    """Save ``nodes`` inside this and they are one change of the policy, not one each.

    One at a time, a node could be refused for a state the change only passes
    through: a collection opened before the Restricted variables in it. Raises
    ``ValidationError``, before anything is saved, when the whole does not fit.
    Use it in a transaction, so that no part of the change is seen alone.
    """
    if measure_together(nodes) and settings.GEORIVA_STORAGE_BACKEND == "s3":
        transaction.on_commit(_dispatch_rewrite)
    token = _measured.set(_measured.get() | {(type(node), node.pk) for node in nodes})
    try:
        yield
    finally:
        _measured.reset(token)


_PENDING_ATTR = "_georiva_pending_policy_rewrite"


class _PendingRewrite:
    """One transaction's rewrite after its deletes, dispatched on its commit."""

    def __init__(self, using: str):
        self.using = using

    def flush(self):
        connection = connections[self.using]
        if getattr(connection, _PENDING_ATTR, None) is self:
            delattr(connection, _PENDING_ATTR)
        _dispatch_rewrite()


def schedule_rewrite_after_delete(sender, instance, using, **kwargs):
    """Rewrite the policy once this delete's transaction commits, once for all its deletes.

    A pending rewrite outlives its transaction on the connection when the
    transaction rolls back (Django drops the flush but knows nothing of it), so
    one whose flush is no longer registered is stale and replaced, not reused.
    """
    if settings.GEORIVA_STORAGE_BACKEND != "s3":
        return
    connection = connections[using]
    pending = getattr(connection, _PENDING_ATTR, None)
    if pending is not None and any(func == pending.flush for _, func, _ in connection.run_on_commit):
        return
    pending = _PendingRewrite(using)
    setattr(connection, _PENDING_ATTR, pending)
    transaction.on_commit(pending.flush, using=using)


def connect():
    for model in PREFIX_FIELDS:
        pre_save.connect(measure_and_schedule_rewrite, sender=model, dispatch_uid=f"download-policy-{model.__name__}")
        post_delete.connect(
            schedule_rewrite_after_delete, sender=model, dispatch_uid=f"download-policy-delete-{model.__name__}"
        )
