"""
What a feed's harvest dropped because of its collection's forecast settings (#817, ADR 0042 §14).

A step or a run that is gone does not say why it went. The settings as they stand now do not
either: one may have been changed since. So the harvest writes down what it drops, step by
step, as it deletes the rows, and strikes out what it holds again. From that:

- whoever made something of a dropped step knows it was not lost (`retention.releases`);
- a run a newer one replaced is not indexed again while that newer one is open again;
- a run whose every step is past, of which nothing would be indexed, is not asked about again.

A run that aged out of a Rolling window needs no note: the window says so.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from django.db.models import Exists, OuterRef, Q


def _of(feed, collection):
    from .models import HarvestDrop

    return HarvestDrop.objects.filter(feed_id=feed.pk, collection=collection)


def note_steps(feed, collection, rows, kept) -> None:
    """Note `rows`, `(run, time, variable pk)` of assets being deleted because `kept` (`retention.Kept`)
    does not keep them. Call it in the deleting transaction."""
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
        if kept.latest_run is not None and run < kept.latest_run:
            note.replaced_by = kept.latest_run
        note.save(update_fields=["steps", "replaced_by"])


def strike_held(feed, collection) -> None:
    """Take from the notes every step whose Variable has a row again: gone after this, it was not dropped."""
    from georiva.core.models import Asset

    notes = {note.reference_time: note for note in _of(feed, collection).exclude(steps={})}
    if not notes:
        return
    held: dict[tuple, set[int]] = {}
    rows = Asset.objects.filter(item__collection=collection, item__reference_time__in=list(notes))
    for run, when, pk in rows.values_list("item__reference_time", "item__time", "variable_id").distinct():
        held.setdefault((run, str(pk)), set()).add(int((when - run).total_seconds()))
    for run, note in notes.items():
        left = {pk: sorted(set(leads) - held.get((run, pk), set())) for pk, leads in note.steps.items()}
        steps = {pk: leads for pk, leads in left.items() if leads}
        if steps == note.steps:
            continue
        note.steps = steps
        if not steps:
            note.replaced_by = None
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


def ended_runs(feed, collection, since: datetime | None) -> set[datetime]:
    """The runs whose last step is known to be before `since`: nothing of one would be indexed."""
    if since is None:
        return set()
    return set(_of(feed, collection).filter(ends__lt=since).values_list("reference_time", flat=True))


def forget_aged_out(feed, collection, start: datetime) -> None:
    """Remove the notes on runs older than a Rolling window's `start`."""
    _of(feed, collection).filter(reference_time__lt=start).delete()


def items_deleted(collection, runs) -> None:
    """Remove the notes on `runs`, whose last Items an admin deleted: what is made of them goes, though some
    of their steps had been dropped for their age before. A run a newer one replaced was dropped whole."""
    from .models import HarvestDrop

    if runs:
        HarvestDrop.objects.filter(collection=collection, reference_time__in=list(runs), replaced_by=None).delete()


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
