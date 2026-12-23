"""What a Timeseries store leaves out because it is on another grid than the store's (#1074, ADR 0058).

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
"""

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass, field
from datetime import datetime

from django.utils.dateparse import parse_datetime

#: How many refused in a row are taken to say that what lies beyond them is refused too.
ENOUGH = 3

#: Of a longer row of refused ones, how many are remembered at each end: those within are not tried anyway.
KEPT_AT_AN_END = ENOUGH


class OffGrid(ValueError):
    """A field is on other cells than the store's."""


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


def standing(entries: dict, states: dict) -> dict[datetime, str]:
    """Of the refused ``entries``, those judged over what is there now (``states``, by start): why, by start."""
    found = {parse_datetime(stamp): entry for stamp, entry in entries.items()}
    return {at: entry["why"] for at, entry in found.items() if entry["over"] == states.get(at)}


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
    """What a store on Full Zarr does not hold for its grid, as its panel tells it."""

    #: How many runs or periods, tried or not.
    count: int = 0
    #: ``(start, why)`` of the latest refused.
    refused: list[tuple[datetime, str]] = field(default_factory=list)
    #: How many were not tried, those beside them having been refused.
    untried: int = 0
    #: ``(Variable name, why)``.
    variables: list[tuple[str, str]] = field(default_factory=list)
    #: Whether the newest are all refused: the store's own grid is the wrong one, not one run's.
    stale: bool = False

    def __bool__(self) -> bool:
        return bool(self.count or self.variables)


#: How many refused runs or periods the panel names.
NAMED = 5


def left_out(store) -> LeftOut:
    """What ``store`` leaves out for its grid now."""
    from . import periods, writer
    from .shared import refused_variables

    if periods.keeps_periods(store.collection):
        pending, refused, held = periods.standings(store)
    else:
        pending, refused, held = writer.standings(store)
    waiting = set(pending) - set(refused)
    untried = len(waiting) if waiting and next_to_write(pending, refused, held) is None else 0
    newest = sorted({*refused, *held})[-ENOUGH:]
    slugs = refused_variables(store)
    names = dict(store.collection.variables.filter(slug__in=slugs).values_list("slug", "name")) if slugs else {}
    return LeftOut(
        count=len(refused) + untried,
        refused=sorted(refused.items(), reverse=True)[:NAMED],
        untried=untried,
        variables=[(names[slug], why) for slug, why in sorted(slugs.items())],
        stale=len(newest) == ENOUGH and set(newest) <= set(refused),
    )
