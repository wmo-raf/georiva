"""
What a feed's harvest dropped by a rule, and not because it was wrong (#817, ADR 0042 §14).

A step or a run that is gone does not say why it went. Neither do the settings as they stand:
one may have been changed since, the Rolling window widened, the feed deleted. So the harvest
writes down what its collection's forecast settings and its Rolling window drop, step by step,
as it deletes the rows, and whoever holds a step again has it struck out. From that:

- whoever made something of a dropped step knows it was not lost (`retention.releases`);
- a run a newer one replaced is not indexed again while that newer one is open again;
- a run whose every step is past, of which nothing would be indexed, is not asked about again,
  and is not said to be awaited (`over_runs`).

The first is asked of a collection, whichever feed made the note and whether or not it is still
there. The others are a feed's own. `tidy` removes the notes nothing rests on any more.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from django.db import transaction
from django.db.models import Exists, OuterRef, Q
from django.utils import timezone


def _of(feed, collection):
    from .models import HarvestDrop

    return HarvestDrop.objects.filter(feed_id=feed.pk, collection=collection)


def note_steps(feed, collection, rows, *, replaced_by: datetime | None = None) -> None:
    """Note `rows`, `(run, time, variable pk)` of assets being deleted: those of a run older than
    `replaced_by` for it, the others for their age. Call it in the deleting transaction."""
    by_run: dict[datetime, dict[str, set[int]]] = {}
    for run, when, variable_pk in rows:
        if run is not None:
            leads = by_run.setdefault(run, {}).setdefault(str(variable_pk), set())
            leads.add(int((when - run).total_seconds()))
    for run, steps in by_run.items():
        note, _created = (
            _of(feed, collection)
            .select_for_update()
            .get_or_create(reference_time=run, defaults={"feed_id": feed.pk, "collection": collection})
        )
        note.steps = {pk: sorted({*note.steps.get(pk, []), *steps.get(pk, [])}) for pk in {*note.steps, *steps}}
        if replaced_by is not None and run < replaced_by:
            note.replaced_by = replaced_by
        note.save(update_fields=["steps", "replaced_by"])


def strike_held(collection, runs=None) -> None:
    """Take from every note on `collection` (on `runs` of it, where given) the steps whose Variable has a row
    again, whoever noted them: gone after this, one was not dropped. A run with a row back is not replaced."""
    from georiva.core.models import Asset

    from .models import HarvestDrop

    noted = HarvestDrop.objects.filter(collection=collection).exclude(steps={})
    if runs is not None:
        noted = noted.filter(reference_time__in=list(runs))
    # In order, as every writer takes them one by one, and before the rows are read: a step
    # being dropped meanwhile is noted, and gone, or neither.
    with transaction.atomic():
        notes = list(noted.select_for_update().order_by("reference_time", "pk"))
        if not notes:
            return
        held: dict[tuple, set[int]] = {}
        rows = Asset.objects.filter(
            item__collection=collection, item__reference_time__in={note.reference_time for note in notes}
        )
        for run, when, pk in rows.values_list("item__reference_time", "item__time", "variable_id").distinct():
            held.setdefault((run, str(pk)), set()).add(int((when - run).total_seconds()))
        for note in notes:
            left = {
                pk: sorted(set(leads) - held.get((note.reference_time, pk), set())) for pk, leads in note.steps.items()
            }
            steps = {pk: leads for pk, leads in left.items() if leads}
            if steps != note.steps:
                note.steps, note.replaced_by = steps, None
                note.save(update_fields=["steps", "replaced_by"])


def replaced_before(feed, collection, now: datetime | None) -> datetime | None:
    """The newest run that has replaced an older one's rows of `feed` and still has an Item, of `now` or later
    where given."""
    from georiva.core.models import Item

    held = Item.objects.filter(collection=collection, reference_time=OuterRef("replaced_by"))
    if now is not None:
        held = held.filter(time__gte=now)
    newest = _of(feed, collection).filter(Exists(held)).order_by("-replaced_by")
    return newest.values_list("replaced_by", flat=True).first()


def note_ends(feed, collection, ends: dict[datetime, datetime]) -> None:
    """Note the last valid time of each run in `ends`, all of whose steps are past."""
    from .models import HarvestDrop

    HarvestDrop.objects.bulk_create(
        [
            HarvestDrop(feed_id=feed.pk, collection=collection, reference_time=run, ends=end)
            for run, end in ends.items()
        ],
        update_conflicts=True,
        unique_fields=["feed", "collection", "reference_time"],
        update_fields=["ends"],
    )


def clear_ends(feed, collection, runs) -> None:
    """Take back what `note_ends` noted of `runs`: something of each is to come, or wanted, again."""
    if runs:
        _of(feed, collection).filter(reference_time__in=list(runs)).update(ends=None)


def ended_runs(feed, collection, now: datetime) -> set[datetime]:
    """The runs whose last step is known to be before `now`."""
    return set(_of(feed, collection).filter(ends__lt=now).values_list("reference_time", flat=True))


def over_runs(collection, runs) -> set[datetime]:
    """Those of `runs` nothing more is awaited of: every feed harvesting `collection` has found each of
    their steps past, and none was to be kept. One that is open so stays: it is not complete either.
    None where no feed harvests it any more: no harvest is left to settle one."""
    from .models import HarvestDrop, HarvestFeed

    ended: dict[datetime, set] = {}
    notes = HarvestDrop.objects.filter(
        collection=collection, reference_time__in=list(runs), ends__lt=timezone.now()
    ).values_list("reference_time", "feed_id")
    for run, feed_id in notes:
        ended.setdefault(run, set()).add(feed_id)
    if not ended:
        return set()
    feeds = set(HarvestFeed.objects.filter(collection_links__collection=collection).values_list("pk", flat=True))
    return {run for run, found in ended.items() if feeds and feeds <= found}


def items_deleted(collection, runs) -> None:
    """Remove the notes on those of `runs`, Items of which an admin deleted, that have none left: what is made
    of one goes, though some of its steps had been dropped for their age before. A run a newer one replaced
    was dropped whole. Call `strike_held` on them before the Items go."""
    from georiva.core.models import Item

    from .models import HarvestDrop

    left = Item.objects.filter(collection=collection, reference_time=OuterRef("reference_time"))
    notes = HarvestDrop.objects.filter(collection=collection, reference_time__in=list(runs), replaced_by=None)
    notes.exclude(Exists(left)).delete()


def tidy(now: datetime) -> int:
    """Remove the notes nothing rests on any more; return how many.

    A note is kept while a derived product holds an output of its run, whatever became of the feed: an
    output is what a note protects, and ages out of its own collection. One with none is kept only where a
    harvest may still ask: while the run is in its feed's window, or, of a window with no start of its own,
    for as long as the longest a feed may have. That a run is over is kept while its record is open and
    its feed is there."""
    from georiva.core.models import Collection

    from .models import MAX_ROLLING_WINDOW_DAYS, HarvestDrop, HarvestFeed

    removed = 0
    # Outputs are looked up by their collection, which the indexes on Item begin with.
    made = list(Collection.objects.exclude(derived_by="").values_list("pk", flat=True))
    longest = now - timedelta(days=MAX_ROLLING_WINDOW_DAYS)
    noted_by = HarvestDrop.objects.order_by().values_list("collection_id", "feed_id").distinct()
    for collection_id, feed_id in list(noted_by):
        notes = HarvestDrop.objects.filter(collection_id=collection_id, feed_id=feed_id)
        still_open = set()
        feed = HarvestFeed.objects.filter(pk=feed_id, collection_links__collection=collection_id).first()
        if feed is None:
            strike_held(collection_id)
        elif feed.rolling_window_days:
            notes = notes.filter(reference_time__lt=feed.window[0])
            still_open = set(_open_runs_noted_over(collection_id, notes))
        else:
            notes = notes.filter(reference_time__lt=longest, ends=None)
        needed = still_open | _runs_with_an_output(made, notes)
        removed += notes.exclude(reference_time__in=needed).delete()[0]
    return removed


def _runs_with_an_output(made, notes) -> set[datetime]:
    """The runs of `notes` that a collection of `made` holds an Item of."""
    from georiva.core.models import Item

    runs = list(notes.values_list("reference_time", flat=True))
    held = Item.objects.filter(collection_id__in=made, reference_time__in=runs)
    return set(held.order_by().values_list("reference_time", flat=True).distinct())


def _open_runs_noted_over(collection_id, notes):
    from georiva.ingestion.models import RunIngestion

    return RunIngestion.objects.filter(
        collection_id=collection_id,
        reference_time__in=notes.filter(ends__isnull=False).values("reference_time"),
        status=RunIngestion.Status.OPEN,
    ).values_list("reference_time", flat=True)


def was_dropped(collection, run: datetime, time: datetime, *, variable=None, until: datetime | None = None) -> bool:
    """Whether a step of `run` from `time` on, up to `until` where given, was dropped: of `variable`, or of any."""
    from .models import HarvestDrop

    first = time - run
    last = None if until is None else until - run
    for steps in HarvestDrop.objects.filter(collection=collection, reference_time=run).values_list("steps", flat=True):
        for pk, leads in steps.items():
            if variable is not None and pk != str(variable.pk):
                continue
            found = (timedelta(seconds=lead) for lead in leads)
            if any(lead >= first and (last is None or lead <= last) for lead in found):
                return True
    return False


def dropped_runs(collection, runs) -> set[datetime]:
    """Those of `runs` of which steps were dropped, and are not back."""
    from .models import HarvestDrop

    notes = HarvestDrop.objects.filter(~Q(steps={}), collection=collection, reference_time__in=list(runs))
    return set(notes.values_list("reference_time", flat=True))
