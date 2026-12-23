"""A collection's extent shrinks when its Items go (#1074).

Writers widen the recorded extent as they add Items (``Collection.widen_extent``); nothing they do can
narrow it. Whatever deletes Items (retention, an admin, ingestion dropping an orphan, a product's
retraction, a harvest's Mirror, a cascade) sends ``post_delete`` for each. The receiver here notes the
collection, and the commit asks for one recalculation of every collection noted, on ``georiva-default``:
one per transaction, not one per Item, and never inside the transaction that deleted them.

A recalculation that is lost leaves the extent too wide, as it was, never too narrow. The next delete asks
again, and ``recalculate_extents`` repairs it by hand.
"""

from __future__ import annotations

from django.db import connections, transaction

_BUFFER_ATTR = "_georiva_extents_to_recalculate"


class _Pending:
    """The collections one transaction has deleted Items of, sent on its commit."""

    def __init__(self, using: str):
        self.using = using
        self.collection_ids: set[int] = set()

    def flush(self):
        from georiva.core.tasks import recalculate_extents

        connection = connections[self.using]
        if getattr(connection, _BUFFER_ATTR, None) is self:
            delattr(connection, _BUFFER_ATTR)
        recalculate_extents.delay(sorted(self.collection_ids))


def request_recalculation(sender, instance, using, **kwargs):
    connection = connections[using]
    pending = getattr(connection, _BUFFER_ATTR, None)
    # A rollback drops the flush and leaves the buffer: one whose flush is no longer pending is stale.
    if pending is None or not any(func == pending.flush for _, func, _ in connection.run_on_commit):
        pending = _Pending(using)
        setattr(connection, _BUFFER_ATTR, pending)
        pending.collection_ids.add(instance.collection_id)
        # Robust: the Items are gone whether or not the broker answers.
        transaction.on_commit(pending.flush, using=using, robust=True)
    pending.collection_ids.add(instance.collection_id)
