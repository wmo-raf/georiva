"""Forecast retention: which of a forecast collection's Items are kept (#499).

Two settings, independent of each other. A forecast collection that does not retain past
forecasts loses every Item whose valid time has passed. With ``retain_latest_run_only`` it
loses every Item of a run older than its latest, which is its newest *complete* run: a run
still arriving, or closed without a file its fetches declared, is kept, and so is the one
before it until the new one is complete (ADR 0026). A forecast a per-run product makes has
no run records: its product's units say which of its runs are whole.

``prune`` deletes those Items; ``retained_items_q`` says which are kept, for whoever holds
rows that follow them (area statistics); ``retires`` tells whether a file's Items fall
under the same rule, so the Sweep does not take a pruned file for data lost and ingest it
again, for the next prune to delete. One module holds the rule so they cannot drift.
"""

from __future__ import annotations

from datetime import datetime

from django.db.models import Exists, OuterRef, Q

from georiva.core.models import Collection, Item

# The rule, in two halves: what a collection says of itself, and whether a Harvest feed owns
# it. A harvested collection is pruned only by its harvest — its Rolling window and Mirror
# are its retention, one owner per collection's rows (ADR 0042 §14).
_ACTIVE_FORECAST = {"is_forecast": True, "is_active": True}
_HARVESTED = {"feed_links__data_feed__harvestfeed__isnull": False}


def prunable_collections():
    """The collections retention prunes: active forecasts that do not keep their past
    forecasts, or keep their latest run only, and that no Harvest feed owns."""
    prunes = Q(retain_past_forecasts=False) | Q(retain_latest_run_only=True)
    return Collection.objects.filter(prunes, **_ACTIVE_FORECAST).exclude(**_HARVESTED)


def is_pruned(collection) -> bool:
    """Whether retention prunes ``collection``: the rule of ``prunable_collections``,
    on one collection in hand.
    The collection's own attributes are read first, so most collections cost no query."""
    if collection.retain_past_forecasts and not collection.retain_latest_run_only:
        return False
    return _is_retentions(collection)


def prunes_past(collection) -> bool:
    """Whether retention deletes the Items of ``collection`` whose valid time has passed. A
    reader that hides what retention will remove for its age asks this, not ``is_pruned``: a
    collection may keep its latest run only, and that run's past steps with it."""
    return not collection.retain_past_forecasts and _is_retentions(collection)


def _is_retentions(collection) -> bool:
    """Whether ``collection`` is one retention may prune at all."""
    if any(getattr(collection, name) != value for name, value in _ACTIVE_FORECAST.items()):
        return False
    return not Collection.objects.filter(pk=collection.pk, **_HARVESTED).exists()


def _latest_run(collection, now: datetime) -> datetime | None:
    """The reference time of the run *Keep the latest run only* holds: older ones are not kept.

    The newest complete run with an Item retention does not delete for its age; ``None``, so
    that nothing is dropped, while there is none. Complete is closed (ADR 0026), and here also
    with every file its fetches declared, come before the close: a pull feed's run closes
    without the files that failed, and one step of a new run must not replace the whole of the one before.
    Of a forecast a per-run product makes, it is the newest run whose units have ended with every
    output it was to give. In a collection with neither run records nor such a product (the outputs
    kept of a deleted one, files from before runs were recorded) no run is known to be complete.
    None is arriving there either: every file a run brings records it.
    """
    from georiva.ingestion.models import RunIngestion
    from georiva.ingestion.run_closers import runs_closed_without_declared_files

    held = _held(collection, now)
    if _is_made_per_run(collection):
        return max(_whole_runs(collection, held, now), default=None)
    runs = RunIngestion.objects.filter(collection=collection)
    closings = dict(
        runs.filter(Exists(held.filter(reference_time=OuterRef("reference_time"))), status=RunIngestion.COMPLETE_STATUS)
        .order_by()
        .values_list("reference_time", "closed_at")
    )
    if not closings:
        return None
    return max(set(closings) - runs_closed_without_declared_files(collection, closings), default=None)


def _is_made_per_run(collection) -> bool:
    if not collection.derived_by:
        return False
    from georiva.processing.products import forecast_runs

    return forecast_runs.maker(collection) is not None


def _whole_runs(collection, held, now: datetime, *, once=False) -> set[datetime]:
    """Those of the runs of the Items ``held`` that the product making ``collection`` has made whole,
    or had ``once``."""
    from georiva.processing.products import forecast_runs

    runs = held.order_by().values_list("reference_time", flat=True).distinct()
    return forecast_runs.whole_runs(collection, runs, now=now, once=once)


def _held(collection, now: datetime):
    """The Items of a run that retention does not delete for their age."""
    held = Item.objects.filter(collection=collection, reference_time__isnull=False)
    return held if collection.retain_past_forecasts else held.filter(time__gte=now)


def _was_replaced(collection, reference_time: datetime, now: datetime) -> bool:
    """Whether a newer run retired the one at ``reference_time`` though it is not the latest
    complete one now: it was complete once, and is open again or its plan has grown since.
    Nothing is deleted on that, but what was deleted when it was complete stays retired."""
    from georiva.ingestion.models import RunIngestion
    from georiva.ingestion.run_closers import was_whole_at_a_close

    if _is_made_per_run(collection):
        once = _whole_runs(collection, _held(collection, now), now, once=True)
        return any(run > reference_time for run in once)
    newer = RunIngestion.objects.filter(
        Exists(_held(collection, now).filter(reference_time=OuterRef("reference_time"))),
        Q(status=RunIngestion.COMPLETE_STATUS) | Q(revision__gt=0),
        collection=collection,
        reference_time__gt=reference_time,
    ).select_related("collection__catalog__organisation")
    return any(was_whole_at_a_close(run) for run in newer.order_by("-reference_time"))


def retained_items_q(collection, now: datetime, prefix: str = "") -> Q | None:
    """The ``Q`` over an Item's time fields matching what the settings of ``collection`` keep;
    ``None`` when they keep everything. ``prefix`` is the path to the Item (``"item__"``).

    It reads the settings only: whether retention, rather than a harvest, is to carry them
    out is ``is_pruned``'s to say.
    """
    if not collection.is_forecast:
        return None
    kept = Q()
    if not collection.retain_past_forecasts:
        kept &= Q(**{f"{prefix}time__gte": now})
    if collection.retain_latest_run_only:
        latest = _latest_run(collection, now)
        if latest is not None:
            kept &= Q(**{f"{prefix}reference_time__gte": latest}) | Q(**{f"{prefix}reference_time__isnull": True})
    return kept or None


def prune(collection, now: datetime) -> int:
    """Delete the Items of ``collection`` that retention does not keep; return how many."""
    kept = retained_items_q(collection, now)
    if kept is None:
        return 0
    _, deleted = Item.objects.filter(collection=collection).exclude(kept).delete_locked()
    return deleted.get(Item._meta.label, 0)


def releases(
    collection, *, time: datetime, reference_time: datetime | None, now: datetime, is_held: bool = False
) -> bool:
    """Whether an Item of ``collection`` at ``time``, of the run at ``reference_time``, is one retention deletes
    by ``now``: ``prune``'s rule or, for a harvested forecast, its feed's Rolling window (ADR 0044 §7). One that
    is missing was then deleted for its age, not because it was wrong.

    ``is_held`` says the Item is still there. A newer run that was complete once and is not now deleted
    the missing ones of an older run, and deletes none that is left."""
    if _retires(collection, time, reference_time, now, or_did=not is_held):
        return True
    if reference_time is None:
        return False
    from georiva.harvest.models import HarvestFeed

    feeds = HarvestFeed.objects.filter(collection_links__collection=collection, rolling_window_days__isnull=False)
    return any(reference_time < feed.window[0] for feed in feeds)


def retires(collection, *, valid_time_end: datetime | None, reference_time: datetime | None, now: datetime) -> bool:
    """Whether retention removes every Item a file produced in ``collection``.

    ``valid_time_end`` is the file's last valid time. Without it nothing can be said of its
    age. Where nothing can be said the answer is no — the Sweep then re-ingests as it would
    for data lost.
    """
    return _retires(collection, valid_time_end, reference_time, now, or_did=True)


def _retires(collection, valid_time_end, reference_time, now, *, or_did: bool) -> bool:
    """:func:`retires`; ``or_did`` counts a run a newer one replaced before it was opened again."""
    if not is_pruned(collection):
        return False
    if not collection.retain_past_forecasts and valid_time_end is not None and valid_time_end < now:
        return True
    if collection.retain_latest_run_only and reference_time is not None:
        latest = _latest_run(collection, now)
        if latest is not None and reference_time < latest:
            return True
        return or_did and _was_replaced(collection, reference_time, now)
    return False
