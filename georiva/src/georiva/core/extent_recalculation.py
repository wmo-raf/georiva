"""A collection's extent shrinks when its Items go, or move to a smaller area (#1074).

Writers widen the recorded extent as they add Items (``Collection.widen_extent``); nothing they do can
narrow it. Whatever deletes Items (retention, an admin, ingestion dropping an orphan, a product's
retraction, a harvest's Mirror, a cascade) sends ``post_delete`` for each. The receiver here notes the
collection, and the commit asks for one recalculation of every collection noted, on ``georiva-default``:
one per transaction, not one per Item, and never inside the transaction that deleted them.

An Item that stays and is given another area sends nothing that says so, and a queryset's ``update()`` no
signal at all: whatever replaces an existing Item's ``bounds`` calls :func:`item_moved` after it, in the same
transaction. It asks only where the Item reached an edge of the recorded extent and no longer does, so an
ordinary write asks for nothing. An Item's time is never replaced: it is part of what the Item is.

A recalculation that is lost leaves the extent too wide, as it was, never too narrow. The next one asked
for repairs it, and ``recalculate_extents`` does by hand.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar

from django.db import connections, router, transaction

_BUFFER_ATTR = "_georiva_extents_to_recalculate"

#: The collections whose Items moved inside :func:`moves_asked_once`, or ``None`` outside one.
_moved: ContextVar[set[int] | None] = ContextVar("georiva_extents_moved", default=None)


class _Pending:
    """The collections one transaction has deleted or moved Items of, sent on its commit."""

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
    """The ``post_delete`` receiver of Item."""
    _ask(instance.collection_id, using)


def item_moved(item, was: list | None) -> None:
    """Ask for ``item``'s collection to be recalculated if it narrowed: ``item.bounds`` has replaced ``was``.

    Called after the write, in its transaction, which must be open: the answer holds to its commit
    (``Collection.reached_only_by``)."""
    if not was or list(was) == list(item.bounds or []):
        return
    gathered = _moved.get()
    if gathered is not None and item.collection_id in gathered:
        return
    if not item.collection.reached_only_by(was, item.bounds):
        return
    if gathered is not None:
        gathered.add(item.collection_id)
    else:
        _ask(item.collection_id, router.db_for_write(type(item), instance=item))


@contextmanager
def moves_asked_once():
    """What moves inside is asked for once, at the end, however it ends: for work that moves many Items, each
    in a transaction of its own. Inside another, it is the outer one's end. A process killed inside asks nothing."""
    if _moved.get() is not None:
        yield
        return
    gathered: set[int] = set()
    token = _moved.set(gathered)
    try:
        yield
    finally:
        _moved.reset(token)
        if gathered:
            from georiva.core.models import Item

            for collection_id in sorted(gathered):
                _ask(collection_id, router.db_for_write(Item))


def _ask(collection_id: int, using: str) -> None:
    connection = connections[using]
    pending = getattr(connection, _BUFFER_ATTR, None)
    # A rollback drops the flush and leaves the buffer: one whose flush is no longer pending is stale.
    if pending is None or not any(func == pending.flush for _, func, _ in connection.run_on_commit):
        pending = _Pending(using)
        setattr(connection, _BUFFER_ATTR, pending)
        pending.collection_ids.add(collection_id)
        # Robust: the Items are gone, or moved, whether or not the broker answers.
        transaction.on_commit(pending.flush, using=using, robust=True)
    pending.collection_ids.add(collection_id)
