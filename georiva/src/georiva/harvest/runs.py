"""
A store harvest's model runs (ADR 0026, ADR 0044 §6).

A harvest writes no `FileIngestion`, so nothing else opens or closes the run
record of a collection harvested from a forecast store. The harvest keeps it
itself, from the rows it holds:

- a run opens on its first Held step;
- it closes, as `store_held`, once every mapped Variable has a row for every
  step of the run's expected steps it has: all of them for an `instant`
  Variable, all but the first for a statistic, which has no lead-0 step
  (`Variable.expected_leads`, ADR 0051); a vector, those both its parts are
  expected at (ADR 0048 §6). Which steps, not how many: a step
  held past the run's expected length gets a row, and cannot stand in for a
  missing one (#672);
- a closed run that is complete for every Variable mapped now is *settled*:
  the next harvest does not ask the store about it, and its rows stand;
- a run found no longer complete — a step gone upstream, found by a full
  re-check, or a Variable mapped since it closed — reopens at the next revision;
- a run that has aged out of a Rolling window loses its record with its rows, and
  so does one dropped for a newer run (*Keep the latest run only*, #817);
- a step its collection drops for its age (*Keep past forecasts* off) is not missing:
  no run is held open, reopened, asked about again or given a Shortfall for it;
- a run judged not whole records its Shortfall: which Variables are short, and
  of which steps (ADR 0062).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta

from django.db.models import Count, Exists, OuterRef


@dataclass(frozen=True)
class Expected:
    """What the store expects of one run: how many steps of the run, and the
    lead times each mapped Variable whose array it holds a step of is expected
    at, by Variable pk. A Variable not in `by_variable` is not held whole: the
    store holds no step of its array, or did not say which it expects."""

    steps: int
    by_variable: dict[int, frozenset[timedelta]] = field(default_factory=dict)


@dataclass(frozen=True)
class Judged:
    """What `keep_runs` found: the runs that are whole for the harvest's own
    Variables, whoever closed them, and those of which nothing is left to hold."""

    whole: set[datetime]
    over: set[datetime]


def settled_runs(collection, variable_pks: set[int], window_q, kept) -> set[datetime]:
    """The closed runs in the window that every mapped Variable holds whole:
    the ones a harvest need not ask about. `window_q` picks the runs in the
    window, by `reference_time`; `kept` is the collection's `retention.Kept`."""
    from georiva.ingestion.models import RunIngestion

    if not variable_pks:
        return set()
    closed = _recorded(
        RunIngestion.objects.filter(
            window_q,
            collection=collection,
            status=RunIngestion.Status.CLOSED,
            expected_file_count__gt=0,
        )
    )
    held = _held_by_variable(collection, closed, variable_pks)
    return {run for run, expected in closed.items() if _whole(held, run, variable_pks, expected, kept)}


def keep_runs(
    collection,
    variable_pks: set[int],
    window_q,
    *,
    expected: dict[datetime, Expected],
    settled: set[datetime],
    ended: set[datetime],
    kept,
) -> Judged:
    """Bring the run records of the window up to the rows a harvest left.

    `expected` is what the store expects of each run it was asked about and
    holds a step of; `settled` the whole runs it was not asked about, and `ended`
    those whose every step is past in a collection that keeps none. A
    run in neither — one with a record whose every step is gone upstream — is
    judged as holding nothing. A run closed on other evidence — by an
    operator — is theirs, and is left as it is. So is one the collection's
    settings drop for a newer run (`kept`, as the harvest began): it was not
    asked about, and one with no row left has nothing to be judged by. Nor has
    one with no step to come and no row that is kept: it is not closed for
    having nothing left to miss, nor reopened. Call it
    only once the window was listed whole and its rows written and removed.
    """
    from georiva.core.models import Item
    from georiva.ingestion.models import RunIngestion

    records = RunIngestion.objects.filter(window_q, collection=collection)
    recorded = _recorded(records)
    closed_elsewhere = set(
        records.filter(status=RunIngestion.Status.CLOSED)
        .exclude(closed_by=RunIngestion.Closer.STORE_HELD)
        .values_list("reference_time", flat=True)
    )
    whole, over = set(settled), set()
    judged = {run for run in set(expected) | set(recorded) if not kept.drops(run, None)} - settled
    if not judged:
        return Judged(whole, over)
    held = _held_by_variable(collection, judged, variable_pks)
    steps = dict(
        Item.objects.filter(collection=collection, reference_time__in=list(judged))
        .values("reference_time")
        .annotate(n=Count("pk"))
        .values_list("reference_time", "n")
    )
    with_a_row_kept = {run for (run, _pk), leads in held.items() if _wanted(run, leads, kept)}
    for run in sorted(judged):
        if not steps.get(run) and kept.dropped(run, None):
            continue
        asked = expected.get(run)
        judged_on = asked or recorded.get(run)
        if run not in with_a_row_kept and (run in ended or (not asked and _is_past(run, judged_on, kept))):
            over.add(run)
            continue
        is_whole = run in with_a_row_kept and _whole(held, run, variable_pks, judged_on, kept)
        if is_whole:
            whole.add(run)
        if run in closed_elsewhere:
            continue
        RunIngestion.record_held_steps(
            collection,
            run,
            held=steps.get(run, 0),
            expected=asked.steps if asked else None,
            expected_by_variable=asked.by_variable if asked else None,
            complete=is_whole,
            shortfall=_shortfall(held, run, variable_pks, judged_on, kept),
        )
    return Judged(whole, over)


def forget_aged_out(collection, start: datetime) -> None:
    """Remove the record of every run older than `start` — a Rolling window's, or
    the run that replaced it — that has no row left. A run whose rows were not
    the Mirror's to remove keeps its record while they last."""
    from georiva.core.models import Item
    from georiva.ingestion.models import RunIngestion

    RunIngestion.objects.filter(collection=collection, reference_time__lt=start).exclude(
        Exists(Item.objects.filter(collection=collection, reference_time=OuterRef("reference_time")))
    ).delete()


def forget_over(collection, over: set[datetime]) -> None:
    """Remove the record of every run in `over` that never closed and has no row left: it will hold nothing,
    so it is neither arriving nor stuck. One that did close keeps its record, as one core prunes does."""
    from georiva.core.models import Item
    from georiva.ingestion.models import RunIngestion

    never_closed = RunIngestion.objects.filter(
        collection=collection, reference_time__in=list(over), status=RunIngestion.Status.OPEN
    )
    never_closed.exclude(
        Exists(Item.objects.filter(collection=collection, reference_time=OuterRef("reference_time")))
    ).delete()


def _is_past(run, expected: Expected | None, kept) -> bool:
    """Whether every step `run` is known to be expected at is one its collection drops for its age."""
    leads = frozenset().union(*expected.by_variable.values()) if expected else frozenset()
    return bool(leads) and not _wanted(run, leads, kept)


def _wanted(run, leads: frozenset[timedelta], kept) -> frozenset[timedelta]:
    """Those of the `leads` of `run` that its collection does not drop for their age."""
    return frozenset(lead for lead in leads if not kept.is_past(run + lead))


def _whole(held, run, variable_pks, expected: Expected | None, kept) -> bool:
    """Whether every one of `variable_pks` holds every step of `run` it is
    expected at and that is kept. A Variable expected at none — its array held
    only past the run's expected length — holds none of the run, and is not whole."""
    if not expected or not expected.steps or not variable_pks:
        return False
    return all(
        expected.by_variable.get(pk)
        and _wanted(run, expected.by_variable[pk], kept) <= held.get((run, pk), frozenset())
        for pk in variable_pks
    )


def _shortfall(held, run, variable_pks, expected: Expected | None, kept) -> dict[int, frozenset[timedelta]]:
    """Why `run` is not whole (ADR 0062): each of `variable_pks` that is short,
    with the lead times it is expected at and holds no row for. A Variable
    expected at none — the store holds none of its array whole — is short of
    them all, which the store did not name: an empty set. Nothing when the store
    said nothing of the run, so there is nothing to judge it against."""
    if not expected or not expected.steps:
        return {}
    short = {}
    for pk in variable_pks:
        wanted = expected.by_variable.get(pk)
        missing = _wanted(run, wanted, kept) - held.get((run, pk), frozenset()) if wanted else frozenset()
        if not wanted or missing:
            short[pk] = missing
    return short


def _recorded(records) -> dict[datetime, Expected | None]:
    """What the run records in `records` say the store expected of each run
    when last asked; `None` for a run it said nothing of."""
    from georiva.ingestion.models import RunIngestion

    return {
        run: Expected(steps, RunIngestion.decode_expected_by_variable(by_variable)) if steps else None
        for run, steps, by_variable in records.values_list(
            "reference_time", "expected_file_count", "expected_steps_by_variable"
        )
    }


def _held_by_variable(collection, runs, variable_pks) -> dict[tuple[datetime, int], frozenset[timedelta]]:
    """The lead times of each run that hold a row for each Variable: `(run, pk) → leads`."""
    from georiva.core.models import Asset

    if not runs or not variable_pks:
        return {}
    held: dict[tuple[datetime, int], set[timedelta]] = {}
    rows = (
        Asset.objects.filter(
            item__collection=collection, item__reference_time__in=list(runs), variable_id__in=variable_pks
        )
        .values_list("item__reference_time", "variable_id", "item__time")
        .distinct()
    )
    for run, pk, when in rows:
        held.setdefault((run, pk), set()).add(when - run)
    return {at: frozenset(leads) for at, leads in held.items()}
