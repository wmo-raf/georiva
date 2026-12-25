"""Whether a forecast run still holds the whole of a window, and what became of the steps it lacks.

A window of a run is made from every step in it, or not at all (#1078): the steps after its start, up to and
including its end. Its end is a step it must hold. Its first step is told from how far apart steps are, and
from other runs (:func:`first_step_by`, :func:`_first_step_after`). The step at its start is the window
before's: a day missing there holds up its own day only. A running total alone needs it, to be undone from.
Retention deletes a run's steps from its start on, so a window it has begun to delete never looks whole.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from django.db.models import ExpressionWrapper, F, Min, fields

from georiva.core import retention

from . import forecast_runs


def is_whole(read, begins: datetime, ends: datetime, run_start: datetime) -> bool:
    """Whether ``read``, a unit's :class:`~..units.ResolvedInput` of the run from ``run_start``, holds the
    window ``[begins, ends]``."""
    times = {item.time for item in read.items}
    return ends in times and _holds_start(read, times, begins, ends, run_start)


def lost_to_retention(read, begins: datetime, ends: datetime, run_start: datetime, now: datetime) -> bool:
    """Whether the first steps of the window ``[begins, ends]``, which ``read`` does not hold, are ones
    retention deletes by ``now``."""
    if read.collection is None:
        return False
    if _holds_start(read, {item.time for item in read.items}, begins, ends, run_start):
        return False
    starts = begins if begins != run_start else first_step_by(read, run_start)
    if starts is None:  # Nothing of the run is left to say: as its window does, then.
        starts = run_start
    return retention.releases(
        read.collection, time=starts, reference_time=run_start, now=now, variable=read.variable, until=ends
    )


def _holds_start(read, times: set[datetime], begins: datetime, ends: datetime, run_start: datetime) -> bool:
    if begins in times:
        return True
    if not times:
        return False
    if begins == run_start:
        latest = first_step_by(read, run_start)
    elif read.variable is None or read.variable.declared.is_running_total:
        return False
    else:
        latest = _first_step_after(read, times, begins, ends, run_start)
    return latest is not None and min(times) <= latest


def _first_step_after(read, times, begins: datetime, ends: datetime, run_start: datetime) -> datetime | None:
    """The latest the first step of a window after the run's first can be, of which the run holds ``times`` and
    not the step at its start; ``None`` where nothing says.

    A forecast another product makes has one step a window, its end. Else it is the first the run is expected
    to hold there, where it says them; else no further from the window's start than its first two steps are
    apart, nor than the first step any other run holds there.
    """
    if forecast_runs.maker(read.collection) is not None:
        return ends
    expected = [run_start + lead for lead in _expected_leads(read, run_start)]
    if expected:
        return min((step for step in expected if begins < step <= ends), default=None)
    found = []
    if len(times) > 1:
        first, second = sorted(times)[:2]
        found.append(begins + (second - first))
    others = _steps(read).exclude(item__reference_time=run_start).exclude(item__reference_time=None)
    usual = _least_lead(others, after=begins - run_start, until=ends - run_start)
    if usual is not None:
        found.append(run_start + usual)
    return min(found, default=None)


def _expected_leads(read, run_start: datetime) -> list[timedelta]:
    """How far from its start each step of ``read``'s Variable is that the run is expected to hold, where it says."""
    from georiva.ingestion.models import RunIngestion

    run = RunIngestion.objects.filter(collection=read.collection, reference_time=run_start).first()
    expected = RunIngestion.decode_expected_by_variable(run.expected_steps_by_variable) if run else {}
    return list(expected.get(read.variable.pk) or [])


def _steps(read):
    """The Assets of ``read``'s Variable that can be read, of every run."""
    from georiva.core import values
    from georiva.core.models import Asset

    return values.readable(Asset.objects.filter(item__collection=read.collection, variable=read.variable))


def first_step_by(read, run_start: datetime) -> datetime | None:
    """The latest the first step of the run from ``run_start`` can be, for ``read``'s Variable; ``None``
    where the run holds none.

    The first of the steps the run is expected to hold, where it says them. Else a run's first step is as
    far from its start as its steps are apart. A forecast that begins later than that says so by its other
    runs, asked only where retention cannot have shortened them.
    """
    expected = _expected_leads(read, run_start)
    if expected:
        return run_start + min(expected)

    steps = _steps(read)
    held = list(
        steps.filter(item__reference_time=run_start)
        .order_by("item__time")
        .values_list("item__time", flat=True)
        .distinct()[:2]
    )
    if not held:
        return None
    others = steps.exclude(item__reference_time=run_start).exclude(item__reference_time=None)
    if len(held) == 1:
        # One step says no spacing: it is the first unless another run has an earlier one.
        usual = _least_lead(others)
        return held[0] if usual is None else min(held[0], run_start + usual)
    latest = run_start + (held[1] - held[0])
    if held[0] > latest and not retention.prunes_past(read.collection):
        usual = _least_lead(others)
        if usual is not None:
            latest = max(latest, run_start + usual)
    return latest


def _least_lead(steps, *, after: timedelta | None = None, until: timedelta | None = None) -> timedelta | None:
    """The least any of ``steps`` is from its run's start — of those more than ``after`` from it, up to ``until``."""
    lead = ExpressionWrapper(F("item__time") - F("item__reference_time"), output_field=fields.DurationField())
    steps = steps.order_by().annotate(lead=lead)
    if after is not None:
        steps = steps.filter(lead__gt=after, lead__lte=until)
    return steps.aggregate(least=Min("lead"))["least"]
