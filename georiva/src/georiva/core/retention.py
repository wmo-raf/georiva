"""Forecast retention: which of a forecast collection's Items are kept (#499).

Two settings, independent of each other. A forecast collection that does not retain past
forecasts loses every Item whose valid time has passed. With ``retain_latest_run_only`` it
loses every Item of a run older than its latest, which is its newest *complete* run: a run
still arriving, or closed without a file its fetches declared, is kept, and so is the one
before it until the new one is complete (ADR 0026). A forecast a per-run product makes has
no run records: its product's units say which of its runs are whole.

Two questions, kept apart. **What do the settings keep?** ``Kept`` answers, and through it
``is_pruned``, ``prunes_past``, ``retained_items_q`` and ``releases``: of any forecast,
harvested ones included. **Does core delete the rest?** ``prunable_collections``,
``is_prunable``, ``prune`` and ``retires``: of every forecast but a harvested one, whose
harvest carries the settings out itself, on its own rows (ADR 0042 §14, #817).

``prune`` deletes what is not kept; ``retained_items_q`` says which Items are, for whoever
holds rows that follow them (area statistics); ``retires`` tells whether a file's Items fall
under the same rule, so the Sweep does not take a pruned file for data lost and ingest it
again, for the next prune to delete. One module holds the rule so they cannot drift.
"""

from __future__ import annotations

from datetime import datetime
from functools import cached_property

from django.db.models import Exists, OuterRef, Q

from georiva.core.models import Collection, Item

_ACTIVE_FORECAST = {"is_forecast": True, "is_active": True}
_HARVESTED = {"feed_links__data_feed__harvestfeed__isnull": False}


def prunable_collections():
    """The collections core prunes: active forecasts that do not keep their past
    forecasts, or keep their latest run only, and that no Harvest feed owns."""
    prunes = Q(retain_past_forecasts=False) | Q(retain_latest_run_only=True)
    return Collection.objects.filter(prunes, **_ACTIVE_FORECAST).exclude(**_HARVESTED)


def is_prunable(collection) -> bool:
    """Whether core prunes ``collection``: the rule of ``prunable_collections``, on one in hand.
    The collection's own attributes are read first, so most collections cost no query."""
    return is_pruned(collection) and not is_harvested(collection)


def is_harvested(collection) -> bool:
    """Whether a Harvest feed fills ``collection``, and so carries its settings out."""
    return Collection.objects.filter(pk=collection.pk, **_HARVESTED).exists()


def is_pruned(collection) -> bool:
    """Whether the settings of ``collection`` drop anything, whoever is to delete it."""
    if collection.retain_past_forecasts and not collection.retain_latest_run_only:
        return False
    return all(getattr(collection, name) == value for name, value in _ACTIVE_FORECAST.items())


def prunes_past(collection) -> bool:
    """Whether the Items of ``collection`` whose valid time has passed are deleted. A
    reader that hides what is to be removed for its age asks this, not ``is_pruned``: a
    collection may keep its latest run only, and that run's past steps with it."""
    return not collection.retain_past_forecasts and is_pruned(collection)


class Kept:
    """What the settings of ``collection`` keep at ``now``. Each answer is read once, when first
    asked for, so one that has to hold as rows change is asked of another ``Kept``.

    A harvest says which runs count. ``among``, reference times, are the only ones that may be the
    latest: those it holds whole itself, since a person or another feed may have closed one it does
    not. ``replaced`` is the newest run that has made it drop an older one.
    """

    def __init__(self, collection, now: datetime, *, among=None, replaced: datetime | None = None):
        self.collection = collection
        self.now = now
        self._among = among
        self._replaced = replaced

    @property
    def since(self) -> datetime | None:
        """The valid time before which nothing is kept; ``None`` where age drops nothing."""
        return self.now if prunes_past(self.collection) else None

    @cached_property
    def latest_run(self) -> datetime | None:
        """The run whose older ones are not kept; ``None`` where no run is dropped for another."""
        if not is_pruned(self.collection) or not self.collection.retain_latest_run_only:
            return None
        return _latest_run(self.collection, self.now, among=self._among)

    @cached_property
    def replaced_before(self) -> datetime | None:
        """The newest run that is the latest, or was complete once and is open again or has a
        longer plan since. Nothing is deleted on that, but what older runs lost stays lost."""
        if not is_pruned(self.collection) or not self.collection.retain_latest_run_only:
            return None
        once = _latest_run_once(self.collection, self.now) if self._among is None else self._replaced
        found = [self.latest_run, once]
        return max((run for run in found if run is not None), default=None)

    def is_past(self, time: datetime | None) -> bool:
        return self.since is not None and time is not None and time < self.since

    def drops(self, reference_time: datetime | None, time: datetime | None) -> bool:
        """Whether an Item at ``time``, of the run at ``reference_time``, is to be deleted."""
        return self.is_past(time) or _is_older(reference_time, self.latest_run)

    def dropped(self, reference_time: datetime | None, time: datetime | None) -> bool:
        """Whether one that is not there was dropped, and is not to be brought back."""
        return self.drops(reference_time, time) or _is_older(reference_time, self.replaced_before)

    def q(self, prefix: str = "") -> Q | None:
        """The ``Q`` over an Item's time fields matching what is kept; ``None`` when all is."""
        kept = Q()
        if self.since is not None:
            kept &= Q(**{f"{prefix}time__gte": self.since})
        if self.latest_run is not None:
            kept &= Q(**{f"{prefix}reference_time__gte": self.latest_run}) | Q(
                **{f"{prefix}reference_time__isnull": True}
            )
        return kept or None


def _is_older(reference_time: datetime | None, run: datetime | None) -> bool:
    return reference_time is not None and run is not None and reference_time < run


def _latest_run(collection, now: datetime, *, among=None) -> datetime | None:
    """The reference time of the run *Keep the latest run only* holds: older ones are not kept.

    The newest complete run with an Item retention does not delete for its age; ``None``, so
    that nothing is dropped, while there is none. Complete is closed (ADR 0026), and here also
    with every file its fetches declared, come before the close: a pull feed's run closes
    without the files that failed, and one step of a new run must not replace the whole of the one before.
    Of a forecast a per-run product makes, it is the newest run whose units have ended with every
    output it was to give. In a collection with neither run records nor such a product (the outputs
    kept of a deleted one, files from before runs were recorded) no run is known to be complete.
    None is arriving there either: every file a run brings records it. ``among`` narrows which count.
    """
    from georiva.ingestion.models import RunIngestion
    from georiva.ingestion.run_closers import runs_closed_without_declared_files

    held = _held(collection, now)
    if among is not None:
        held = held.filter(reference_time__in=list(among))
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


def _latest_run_once(collection, now: datetime) -> datetime | None:
    """The newest run that was complete at some time, though it may be open again or its plan have grown since."""
    from georiva.ingestion.models import RunIngestion
    from georiva.ingestion.run_closers import was_whole_at_a_close

    if _is_made_per_run(collection):
        return max(_whole_runs(collection, _held(collection, now), now, once=True), default=None)
    closed_once = RunIngestion.objects.filter(
        Exists(_held(collection, now).filter(reference_time=OuterRef("reference_time"))),
        Q(status=RunIngestion.COMPLETE_STATUS) | Q(revision__gt=0),
        collection=collection,
    ).select_related("collection__catalog__organisation")
    return next(
        (run.reference_time for run in closed_once.order_by("-reference_time") if was_whole_at_a_close(run)), None
    )


def retained_items_q(collection, now: datetime, prefix: str = "") -> Q | None:
    """The ``Q`` over an Item's time fields matching what the settings of ``collection`` keep;
    ``None`` when they keep everything. ``prefix`` is the path to the Item (``"item__"``).

    Whether core, rather than a harvest, is to carry them out is ``is_prunable``'s to say.
    """
    return Kept(collection, now).q(prefix)


def prune(collection, now: datetime) -> int:
    """Delete the Items of ``collection`` that retention does not keep; return how many."""
    kept = retained_items_q(collection, now)
    if kept is None:
        return 0
    _, deleted = Item.objects.filter(collection=collection).exclude(kept).delete_locked()
    return deleted.get(Item._meta.label, 0)


def releases(
    collection,
    *,
    time: datetime,
    reference_time: datetime | None,
    now: datetime,
    is_held: bool = False,
    variable=None,
    until: datetime | None = None,
) -> bool:
    """Whether an Item of ``collection`` at ``time``, of the run at ``reference_time``, is one deleted by ``now``
    because of its settings, by core or by its harvest, or, for a harvested forecast, by its feed's Rolling window
    (ADR 0044 §7). One that is missing was then deleted for its age, not because it was wrong.

    What a harvest dropped it noted, and that stands whatever the settings say now and whether or not a feed
    still fills the collection: of ``variable``, where given, and of any step from ``time`` up to ``until``.

    ``is_held`` says the Item is still there. A newer run that was complete once and is not now deleted
    the missing ones of an older run, and deletes none that is left."""
    from georiva.harvest.drops import was_dropped

    may_be_noted = reference_time is not None and not is_held
    if may_be_noted and was_dropped(collection, reference_time, time, variable=variable, until=until):
        return True
    if is_harvested(collection):
        return may_be_noted and _has_aged_out(reference_time, _window_starts(collection))
    kept = Kept(collection, now)
    return kept.drops(reference_time, time) or (not is_held and kept.dropped(reference_time, time))


def released_runs(collection, runs, now: datetime) -> set[datetime]:
    """Those of ``runs`` (reference times), none of which ``collection`` has any more, that :func:`releases`
    says were deleted. In a fixed number of queries, however many they are."""
    from georiva.harvest.drops import dropped_runs

    noted = dropped_runs(collection, runs)
    if is_harvested(collection):
        starts = _window_starts(collection)
        return noted | {run for run in runs if _has_aged_out(run, starts)}
    kept = Kept(collection, now)
    return noted | {run for run in runs if kept.dropped(run, run)}


def _window_starts(collection) -> list[datetime]:
    """Where the Rolling window of each feed harvesting ``collection`` starts now."""
    from georiva.harvest.models import HarvestFeed

    feeds = HarvestFeed.objects.filter(collection_links__collection=collection, rolling_window_days__isnull=False)
    return [feed.window[0] for feed in feeds]


def _has_aged_out(run: datetime, starts: list[datetime]) -> bool:
    return any(run < start for start in starts)


def retires(collection, *, valid_time_end: datetime | None, reference_time: datetime | None, now: datetime) -> bool:
    """Whether core removes every Item a file produced in ``collection``.

    ``valid_time_end`` is the file's last valid time. Without it nothing can be said of its
    age. Where nothing can be said the answer is no — the Sweep then re-ingests as it would
    for data lost. So it is of a harvested collection: its harvest removes its own rows, and
    those a file wrote there are not.
    """
    return is_prunable(collection) and Kept(collection, now).dropped(reference_time, valid_time_end)
