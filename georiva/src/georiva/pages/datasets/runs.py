"""Which run a forecast collection's page lists.

A forecast page shows one run at a time. Listing every run together repeats each
valid time once per run, interleaved, which reads as nothing. With no run asked
for, the page opens the latest complete run, the same one ``/api/runs/`` calls
``latest_complete``. That is a closed ``RunIngestion``. When nothing has closed
yet, it is the newest run that has items. A Variable named in the address picks
the newest run that holds it, so a Variable produced only by some runs still
opens on data. A date filter does the same: the page opens the newest run that
holds the Variable at that date, when the default does not (#1084).

The default is asked for by an empty ``run``, not by its reference time. The
run select's default option submits nothing, so changing the Variable re-opens
the default for that Variable instead of pinning the run it was on.
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime

from django.db.models import Exists, OuterRef
from django.utils import timezone

from georiva.core.models import Asset, Item
from georiva.core.storage.asset_location import showable_q
from georiva.core.utils import parse_time

#: How many runs the run select offers, newest first.
RUN_CHOICES = 50


@dataclass(frozen=True)
class RunChoice:
    """One option of the run select."""

    reference_time: datetime
    is_default: bool
    #: Open, and more of it may come.
    in_progress: bool
    selected: bool
    #: Open, and nothing more of it is awaited: every step it was to hold is past.
    incomplete: bool = False
    #: Opened in the default's place, because it holds the date filtered by. Nobody chose it, so it is submitted
    #: as the default is: another Variable opens its own run.
    for_date: bool = False

    @property
    def value(self) -> str:
        return "" if self.is_default or self.for_date else self.reference_time.isoformat()


@dataclass(frozen=True)
class ListedRun:
    """The run a forecast page lists, and the runs it offers instead.

    ``reference_time`` is None when the collection has no runs, and the page
    then lists every item. ``unavailable`` is set when the run asked for is not
    there, so the page lists the default and says so.
    """

    reference_time: datetime | None
    unavailable: bool = False
    choices: list[RunChoice] = field(default_factory=list)

    @property
    def selected(self) -> RunChoice | None:
        return next((choice for choice in self.choices if choice.selected), None)


def listed_run(collection, asked: str, variable_slug: str = "", dated=None) -> ListedRun:
    """The run to list for ``asked`` (the ``run`` parameter) on a forecast collection.

    ``variable_slug`` is the Variable named in the address, already checked to
    belong to the collection, or empty when none was named. ``dated`` is the
    collection's Items at the date filtered by, or None without one.
    """
    from georiva.harvest.drops import over_runs
    from georiva.ingestion.models import RunIngestion

    runs = Item.objects.filter(collection=collection, reference_time__isnull=False)
    default = _default_run(collection, runs, variable_slug)

    opened = default
    if default is not None and dated is not None:
        opened = _run_for_date(collection, dated, default, variable_slug)

    chosen, unavailable = opened, False
    if asked:
        wanted = parse_run(asked)
        if wanted is not None and runs.filter(reference_time=wanted).exists():
            chosen = wanted
        else:
            unavailable = default is not None

    if default is None:
        return ListedRun(reference_time=None)
    opened_for_date = chosen != default and (unavailable or not asked)

    offered = list(runs.values_list("reference_time", flat=True).distinct().order_by("-reference_time")[:RUN_CHOICES])
    for kept in (default, chosen):
        if kept not in offered:
            offered.append(kept)
    offered.sort(reverse=True)

    arriving = set(
        RunIngestion.objects.filter(collection=collection, reference_time__in=offered)
        .exclude(status=RunIngestion.COMPLETE_STATUS)
        .values_list("reference_time", flat=True)
    )
    over = over_runs(collection, arriving) if arriving else set()
    choices = [
        RunChoice(
            reference_time=run,
            is_default=run == default,
            in_progress=run in arriving and run not in over,
            incomplete=run in over,
            selected=run == chosen,
            for_date=opened_for_date and run == chosen,
        )
        for run in offered
    ]
    return ListedRun(reference_time=chosen, unavailable=unavailable, choices=choices)


def _default_run(collection, runs, variable_slug):
    if variable_slug:
        found = _newest(collection, _holding(runs, variable_slug))
        if found is not None:
            return found
    return _newest(collection, runs)


def _run_for_date(collection, dated, default, variable_slug):
    """``default`` if it holds the date, else the newest run that does, else ``default`` all the same."""
    holding = dated.filter(reference_time__isnull=False)
    if variable_slug:
        holding = _holding(holding, variable_slug)
    if holding.filter(reference_time=default).exists():
        return default
    return _newest(collection, holding) or default


def _holding(items, variable_slug):
    """``items`` with something the page can show for the Variable."""
    return items.filter(
        Exists(
            Asset.objects.filter(
                showable_q(),
                item=OuterRef("pk"),
                variable__slug=variable_slug,
                variable__is_active=True,
            )
        )
    )


def latest_run(collection) -> datetime | None:
    """``collection``'s latest run: its newest complete one, else its newest at all."""
    return _newest(collection, Item.objects.filter(collection=collection, reference_time__isnull=False))


def _newest(collection, runs):
    """The newest complete run among ``runs``, else the newest of them at all."""
    from georiva.ingestion.models import RunIngestion

    complete = (
        RunIngestion.closed(collection)
        .filter(Exists(runs.filter(reference_time=OuterRef("reference_time"))))
        .order_by("-reference_time")
        .values_list("reference_time", flat=True)
        .first()
    )
    if complete is not None:
        return complete
    return runs.order_by("-reference_time").values_list("reference_time", flat=True).first()


def parse_run(value: str) -> datetime | None:
    """The reference time a ``run`` parameter names, UTC unless it says otherwise,
    or None when it names none: not a time, or one no date has (2026-13-45)."""
    parsed = parse_time(value)
    if parsed is not None and timezone.is_naive(parsed):
        parsed = parsed.replace(tzinfo=UTC)
    return parsed
