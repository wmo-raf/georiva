"""What a Timeseries store leaves out: what is on another grid than its own, and what could not be written.

Of another grid (#1074, ADR 0058):

A store holds one grid: that of the newest run (or period) when it was first written. A run or period with a field
elsewhere is refused by :func:`.shared.require_grid`, nothing of it is written, and it is answered from its COGs. The
refusal is kept on the store's record (:attr:`.models.TimeseriesStore.refused`) with what it was judged over: its
assets and the Variables written then. It stands while those are the same, and it is not tried again until one
changes. The others go on being written. A kept Variable that cannot be backfilled for that reason is refused by
itself, and treated as left out of the store.

A store whose own grid is the wrong one refuses everything, and is not to read a whole archive to find that out.
:func:`next_to_write` tries the untried from both ends and goes no further from an end once the
:data:`ENOUGH` nearest to it were all refused, so a stretch of any length on another grid costs a few reads at each end.
A run that arrives later is newer than them all, with nothing tried after it, so it is tried: a store whose data comes
back to its grid goes on by itself.

What could not be written (:class:`Unwritable`, #1081) — a file missing or corrupt, more steps than its period has
slots — is another matter: it says nothing of the runs or periods beside it, and may be put right without a trace in
the database. It is kept on the record too (:data:`FAILING`) and tried again, after those not tried yet, once a wait
that grows as a failed build's does has passed; at once when its assets change.
"""

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass, field
from datetime import datetime

from django.utils import timezone
from django.utils.dateparse import parse_datetime

#: How many refused in a row are taken to say that what lies beyond them is refused too.
ENOUGH = 3

#: Of a longer row of refused ones, how many are remembered at each end: those within are not tried anyway.
KEPT_AT_AN_END = ENOUGH


#: What :attr:`.models.TimeseriesStore.refused` keeps: the runs or periods refused for their grid, and the Variables;
#: and the runs or periods that could not be written.
AT, VARIABLES, FAILING = "at", "variables", "failing"


class OffGrid(ValueError):
    """A field is on other cells than the store's."""


class Unwritable(ValueError):
    """A run or period cannot be written, for a reason of its own: the others can be."""


class TooManySteps(Unwritable):
    """A period holds more steps than the store has slots for."""


@dataclass
class Failure:
    """A run or period that could not be written, over what it still is."""

    why: str
    attempts: int
    retry_after: datetime


def next_to_write(pending, refused, held) -> datetime | None:
    """Which of ``pending`` to write next, given what was ``refused`` and what is ``held``; None when none is to be.

    A store holding nothing takes its grid from what is written first, so then the newest goes first. Otherwise the
    oldest does, as long as those before it are not all refused, then the newest."""
    refused = set(refused)
    left = sorted(set(pending) - refused)
    tried = sorted(refused | set(held))

    def shut(neighbours) -> bool:
        return len(neighbours) == ENOUGH and refused.issuperset(neighbours)

    def after(at):
        index = bisect_left(tried, at)
        return tried[index : index + ENOUGH]

    def before(at):
        index = bisect_left(tried, at)
        return tried[max(index - ENOUGH, 0) : index]

    oldest = (at for at in left if not shut(before(at)))
    newest = (at for at in reversed(left) if not shut(after(at)))
    ends = (oldest, newest) if held else (newest, oldest)
    return next((at for end in ends for at in end), None)


def next_in_turn(pending, refused, held, failing: dict[datetime, Failure]) -> datetime | None:
    """:func:`next_to_write` of those not ``failing``; then the failing one whose wait was over first."""
    at = next_to_write(set(pending) - set(failing), refused, held)
    if at is not None:
        return at
    now = timezone.now()
    due = [at for at in pending if at in failing and at not in refused and failing[at].retry_after <= now]
    return min(due, key=lambda at: failing[at].retry_after, default=None)


def _still(entries: dict, states: dict) -> dict[datetime, dict]:
    found = {parse_datetime(stamp): entry for stamp, entry in entries.items()}
    return {at: entry for at, entry in found.items() if entry["over"] == states.get(at)}


def standing(entries: dict, states: dict) -> dict[datetime, str]:
    """Of the refused ``entries``, those judged over what is there now (``states``, by start): why, by start."""
    return {at: entry["why"] for at, entry in _still(entries, states).items()}


def still_failing(entries: dict, states: dict) -> dict[datetime, Failure]:
    """Of the failing ``entries``, those that failed over what is there now (``states``, by start)."""
    return {
        at: Failure(entry["why"], entry["attempts"], parse_datetime(entry["retry_after"]))
        for at, entry in _still(entries, states).items()
    }


def with_failure(entries: dict, at: datetime, states: dict, why: str, *, waits) -> dict:
    """``entries`` with another failure of ``at``, less those whose assets changed since (``states``). It waits
    the next of ``waits``; the last repeats."""
    still = _still(entries, states)
    attempts = still.get(at, {"attempts": 0})["attempts"] + 1
    wait = waits[min(attempts, len(waits)) - 1]
    entry = {"over": states.get(at, ""), "why": why, "attempts": attempts}
    entry["retry_after"] = (timezone.now() + wait).isoformat()
    return {**{start.isoformat(): kept for start, kept in still.items()}, at.isoformat(): entry}


def with_refusal(entries: dict, at: datetime, over: str, why: str, *, stands, held) -> dict:
    """``entries`` with the refusal of ``at`` added, less those that no longer stand and the inside of a long row."""
    stands = {*stands, at}
    kept, row = set(), []
    for start in [*sorted(stands | set(held)), None]:
        if start in stands:
            row.append(start)
            continue
        kept.update(row[:KEPT_AT_AN_END] + row[-KEPT_AT_AN_END:])
        row = []
    entries = {**entries, at.isoformat(): {"over": over, "why": why}}
    return {stamp: entry for stamp, entry in entries.items() if parse_datetime(stamp) in kept}


@dataclass
class LeftOut:
    """What a store on Full Zarr does not hold, as its panel tells it: for its grid, or because it could not be
    written."""

    #: How many for their grid: runs or periods, tried or not.
    count: int = 0
    #: ``(start, why)`` of the latest refused.
    refused: list[tuple[datetime, str]] = field(default_factory=list)
    #: How many were not tried, those beside them having been refused.
    untried: int = 0
    #: ``(Variable name, why)``.
    variables: list[tuple[str, str]] = field(default_factory=list)
    #: Whether the newest are all refused: the store's own grid is the wrong one, not one run's.
    stale: bool = False
    #: How many could not be written.
    failing_count: int = 0
    #: ``(start, Failure)`` of the latest that could not be.
    failing: list[tuple[datetime, Failure]] = field(default_factory=list)

    def __bool__(self) -> bool:
        return bool(self.count or self.variables or self.failing_count)


#: How many refused runs or periods the panel names.
NAMED = 5


def left_out(store) -> LeftOut:
    """What ``store`` leaves out now."""
    from . import periods, writer
    from .shared import refused_variables

    if periods.keeps_periods(store.collection):
        pending, refused, held = periods.standings(store)
        failing = periods.failing_periods(store, store.period)
    else:
        pending, refused, held = writer.standings(store)
        failing = writer.failing_runs(store)
    failing = {at: failure for at, failure in failing.items() if at in set(pending) - set(refused)}
    waiting = set(pending) - set(refused) - set(failing)
    untried = len(waiting) if waiting and next_to_write(waiting, refused, held) is None else 0
    newest = sorted({*refused, *held})[-ENOUGH:]
    slugs = refused_variables(store)
    names = dict(store.collection.variables.filter(slug__in=slugs).values_list("slug", "name")) if slugs else {}
    return LeftOut(
        count=len(refused) + untried,
        refused=sorted(refused.items(), reverse=True)[:NAMED],
        untried=untried,
        variables=[(names[slug], why) for slug, why in sorted(slugs.items())],
        stale=len(newest) == ENOUGH and set(newest) <= set(refused),
        failing_count=len(failing),
        failing=sorted(failing.items(), reverse=True)[:NAMED],
    )
