"""Whether a forecast run still holds the whole of a window, and what became of the steps it lacks.

A window of a run is made from every step in it, or not at all (#1078). Its end, and its start where
that is not the run's own, are steps it must hold. The run's own start is a step few Variables have (an
accumulation has none at +0 h), so the first window must instead begin with the run's first step:
:func:`first_step_by` says how late that can be. Retention deletes a run's steps from its start on,
so a window it has begun to delete never looks whole.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from django.db.models import ExpressionWrapper, F, Min, fields

from georiva.core import retention


def is_whole(read, begins: datetime, ends: datetime, run_start: datetime) -> bool:
    """Whether ``read``, a unit's :class:`~..units.ResolvedInput` of the run from ``run_start``, holds the
    window ``[begins, ends]``."""
    times = {item.time for item in read.items}
    return ends in times and _holds_start(read, times, begins, run_start)


def lost_to_retention(read, begins: datetime, run_start: datetime, now: datetime) -> bool:
    """Whether the start of a window that ``read`` does not hold is a step retention deletes by ``now``."""
    if read.collection is None:
        return False
    if _holds_start(read, {item.time for item in read.items}, begins, run_start):
        return False
    starts = begins if begins != run_start else first_step_by(read, run_start)
    if starts is None:  # Nothing of the run is left to say: as its window does, then.
        starts = run_start
    return retention.releases(read.collection, time=starts, reference_time=run_start, now=now)


def _holds_start(read, times: set[datetime], begins: datetime, run_start: datetime) -> bool:
    if begins in times:
        return True
    if begins != run_start or not times:
        return False
    latest = first_step_by(read, run_start)
    return latest is not None and min(times) <= latest


def first_step_by(read, run_start: datetime) -> datetime | None:
    """The latest the first step of the run from ``run_start`` can be, for ``read``'s Variable; ``None``
    where the run holds none.

    The first of the steps the run is expected to hold, where it says them. Else a run's first step is as
    far from its start as its steps are apart. A forecast that begins later than that says so by its other
    runs, asked only where retention cannot have shortened them.
    """
    from georiva.core import values
    from georiva.core.models import Asset
    from georiva.ingestion.models import RunIngestion

    run = RunIngestion.objects.filter(collection=read.collection, reference_time=run_start).first()
    expected = RunIngestion.decode_expected_by_variable(run.expected_steps_by_variable) if run else {}
    if expected.get(read.variable.pk):
        return run_start + min(expected[read.variable.pk])

    steps = values.readable(Asset.objects.filter(item__collection=read.collection, variable=read.variable))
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
    if held[0] > latest and not retention.is_pruned(read.collection):
        usual = _least_lead(others)
        if usual is not None:
            latest = max(latest, run_start + usual)
    return latest


def _least_lead(steps) -> timedelta | None:
    lead = ExpressionWrapper(F("item__time") - F("item__reference_time"), output_field=fields.DurationField())
    return steps.order_by().aggregate(least=Min(lead))["least"]
