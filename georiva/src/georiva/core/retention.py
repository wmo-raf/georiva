"""Forecast retention: which of a forecast collection's Items are kept (#499).

Two settings, independent of each other. A forecast collection that does not retain past
forecasts loses every Item whose valid time has passed. With ``retain_latest_run_only`` it
loses every Item of a run older than its latest, which is its newest *complete* run: a run
still arriving is kept, and so is the one before it until the new one is complete (ADR 0026).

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


def _latest_run(collection, now: datetime, *, reopened: bool = False) -> datetime | None:
    """The reference time of the run *Keep the latest run only* holds: older ones are not kept.

    The newest complete run (closed, ADR 0026) with an Item retention does not delete for its
    age; ``None``, so that nothing is dropped, while there is none. A collection with no run
    records at all (what a per-run product makes) can only say which run it holds is newest.

    ``reopened`` counts a run that was complete once and is open again. Nothing is deleted on
    that, but what was deleted when it was complete stays retired.
    """
    from georiva.ingestion.models import RunIngestion

    held = Item.objects.filter(collection=collection, reference_time__isnull=False)
    if not collection.retain_past_forecasts:
        held = held.filter(time__gte=now)

    runs = RunIngestion.objects.filter(collection=collection)
    if not runs.exists():
        found = held
    else:
        complete = Q(status=RunIngestion.COMPLETE_STATUS)
        if reopened:
            complete |= Q(revision__gt=0)
        found = runs.filter(complete, Exists(held.filter(reference_time=OuterRef("reference_time"))))
    return found.order_by("-reference_time").values_list("reference_time", flat=True).first()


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


def releases(collection, *, time: datetime, reference_time: datetime | None, now: datetime) -> bool:
    """Whether an Item of ``collection`` at ``time``, of the run at ``reference_time``, is one retention deletes
    by ``now``: ``prune``'s rule or, for a harvested forecast, its feed's Rolling window (ADR 0044 §7). One that
    is missing was then deleted for its age, not because it was wrong."""
    if retires(collection, valid_time_end=time, reference_time=reference_time, now=now):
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
    if not is_pruned(collection):
        return False
    if not collection.retain_past_forecasts and valid_time_end is not None and valid_time_end < now:
        return True
    if collection.retain_latest_run_only and reference_time is not None:
        latest = _latest_run(collection, now, reopened=True)
        return latest is not None and reference_time < latest
    return False
