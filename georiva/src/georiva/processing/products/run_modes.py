"""What each run mode decides, in one place (ADR 0066 §9)."""

from __future__ import annotations

from datetime import date, datetime

from django.core.exceptions import ValidationError
from django.utils import timezone
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy, ngettext

from georiva.core import retention
from georiva.geoprocessing import periods as calendar_periods

from ..workflows import load
from . import arrivals, checks, create, forecast_runs, forecast_windows, reading, unit_list
from .constants import DAYS, DEFAULT_DAYS, PERIOD, RANGE, RUN, WINDOW


def range_dates(arguments: dict) -> tuple[date, date] | None:
    """The first and last-excluded days of a fixed product's range in ``arguments``; ``None`` without one."""
    value = (arguments or {}).get(RANGE) or []
    if len(value) != 2:
        return None
    try:
        start, end = (datetime.fromisoformat(str(v).replace("Z", "+00:00")).date() for v in value)
    except ValueError:
        return None
    return start, end


class RunModeRules:
    """What a run mode decides, in one place (ADR 0066 §9): what else it checks, which units it has and
    what it waits for, which loads its units read by run or period, which units an arrival or a closing
    run starts, when a unit is ready, its output's cadence, the lookback it reads, and how it is said in
    words. :func:`run_mode` gives a product's, :func:`rules` a mode's by name; ``fixed`` is this class.

    A new run mode is a subclass here, in :data:`_RUN_MODES`, and its schedule form
    (``views.forms.SCHEDULE_FORMS``)."""

    #: The ``DerivedProduct.run_mode`` value.
    name = "fixed"
    #: How it is offered to a product started from an empty list.
    label = gettext_lazy("Once, over a range of time")
    #: Whether its outputs are forecasts, pruned with their runs: it reads a forecast, and runs as one closes.
    makes_forecasts = False
    #: Whether its units are periods of a dataset arriving (it has an arriving collection).
    reads_arrivals = False
    #: Whether a variant may become Items in its one output collection.
    variant_items = True
    #: The periods each output reads when the product names no lookback; ``None``: it has none to match.
    default_lookback: int | None = None
    #: What it gives the graph as it runs, and a load step made in it is bound to: the parameter a load's
    #: time span is read by (and that in words), and the one its forecast run is read by.
    span_parameter: str | None = RANGE
    span_words = gettext_lazy("The product's range")
    run_parameter: str | None = None

    def problems(self, product) -> list[str]:
        try:
            create._range(product)
        except ValidationError as e:
            return list(e.messages)
        return []

    def units(self, product, combinations: list[dict], *, runs=None) -> list[dict]:
        return combinations

    def waiting_for(self, product) -> str:
        """What it waits for before it has a unit, in words; empty when it waits for nothing."""
        return ""

    def run_loads(self, product) -> set[str]:
        return set()

    def period_loads(self, product) -> set[str]:
        return set()

    def closed_run_units(self, product, closed: dict) -> list[dict] | None:
        """The units a forecast run closing starts (``closed`` as the trigger says it); ``None``: none."""
        return None

    def arrival_units(self, product, collection, items) -> list[dict]:
        """The units ``items`` arriving in ``collection`` start."""
        return []

    def wakes_parked_units(self, product, readings) -> bool:
        """Whether an arrival in a dataset ``product`` reads with the steps ``readings`` (its
        :class:`~.reading.ProductInput` entries on that dataset) wakes every parked unit of ``product``."""
        return True

    def ready(self, product, unit: dict, resolved: dict, *, run_loads, period_loads) -> bool:
        """Whether ``unit`` may run, every required input present."""
        return True

    def outlives_inputs(self, product, unit: dict, resolved: dict, item, *, run_loads) -> bool:
        """Whether ``item``, which ``unit`` made, stays as it is because retention deleted some of its inputs."""
        return False

    def cadence(self, product, _seen=()) -> str:
        """How often its output has a period (a ``Collection.time_resolution``); empty: none said."""
        return ""

    # -- in words

    def when(self, product) -> str:
        """When ``product`` runs, as its page says it: "Once over 2026-01-01 → 2026-02-01"."""
        span = range_dates(product.arguments)
        if span:
            return _("Once over %(start)s → %(end)s") % {"start": span[0], "end": span[1]}
        return str(product.get_run_mode_display())

    def when_planned(self, arguments: dict) -> str:
        """When a product about to be published runs, given its schedule's ``arguments``."""
        span = range_dates(arguments)
        start, end = (span[0].isoformat(), span[1].isoformat()) if span else ("", "")
        return _("Once over %(start)s → %(end)s") % {"start": start, "end": end}

    def schedule_intro(self, arriving_name: str | None) -> str:
        """What the wizard's When it runs step says first."""
        return _(
            "It runs once, over this range, when it is published, and again whenever its data or its steps change."
        )

    def settings_note(self, arriving_name: str | None) -> str:
        """What its settings' When it runs step says of what is fixed; empty: nothing."""
        return ""


class PerRun(RunModeRules):
    name = "per_run"
    label = gettext_lazy("For each forecast run, as it closes")
    makes_forecasts = True
    span_parameter = None
    span_words = ""
    run_parameter = RUN

    def problems(self, product) -> list[str]:
        return checks._per_run_problems(product)

    def units(self, product, combinations, *, runs=None):
        if runs is None:
            runs = forecast_runs.closed_runs(product)
        windows = [window for run in sorted(runs) for window in unit_list.run_windows(product, run)]
        return [{**unit, **window} for unit in combinations for window in windows]

    def waiting_for(self, product) -> str:
        if forecast_runs.closed_runs(product):
            return ""
        makers = [entry.maker for entry in reading.inputs(product) if entry.node_id in self.run_loads(product)]
        names = list(dict.fromkeys(found.name for found in makers if found is not None and found != product))
        if names:
            return f"It has nothing to make until {' and '.join(names)} has made a run of its forecast."
        return "No run of its forecast has closed yet: it has nothing to make until one does."

    def run_loads(self, product):
        return set(checks.run_loads(product.graph))

    def closed_run_units(self, product, closed):
        if closed.get("collection") not in {c.pk for c in forecast_runs.run_collections(product)}:
            return []
        reference_time = load._instant(closed["reference_time"])
        return unit_list.units(product, runs=forecast_runs.closed_runs(product, among=[reference_time]))

    def arrival_units(self, product, collection, items):
        """Of a forecast another product makes, the units never queued of each run it has now ended: its last
        output of a run stands for the run closing. What was made from an output made again is found by its
        lineage. A file ingested starts nothing before its run closes."""
        if forecast_runs.maker(collection) is None or collection not in forecast_runs.run_collections(product):
            return []
        reached = {item.reference_time for item in items if item.reference_time is not None}
        return arrivals.never_queued(product, runs=forecast_runs.closed_runs(product, among=reached))

    def ready(self, product, unit, resolved, *, run_loads, period_loads):
        """The run holds the whole window, from its first step to its end (:mod:`.forecast_windows`)."""
        if WINDOW not in unit:
            return True
        begins, ends = (load._instant(end) for end in unit[WINDOW])
        run_start = load._instant(unit[RUN])
        return all(forecast_windows.is_whole(resolved[node_id], begins, ends, run_start) for node_id in run_loads)

    def outlives_inputs(self, product, unit, resolved, item, *, run_loads):
        """While its window's first steps age out of its input, until it ages out of its own collection: then
        it is withdrawn as any output whose inputs are gone (ADR 0041). An input lost any other way
        withdraws it too."""
        if WINDOW not in unit or any(
            ri.required and not ri.present for node_id, ri in resolved.items() if node_id not in run_loads
        ):
            return False
        now = timezone.now()
        begins, ends = (load._instant(end) for end in unit[WINDOW])
        run_start = load._instant(unit[RUN])
        if not any(
            forecast_windows.lost_to_retention(resolved[node_id], begins, ends, run_start, now) for node_id in run_loads
        ):
            return False
        return not retention.releases(
            item.collection, time=item.time, reference_time=item.reference_time, now=now, is_held=True
        )

    def when(self, product) -> str:
        days = (product.arguments or {}).get(DAYS) or DEFAULT_DAYS
        return _("As each forecast run closes, for %(days)s days of it") % {"days": days}

    def when_planned(self, arguments):
        days = (arguments or {}).get(DAYS) or DEFAULT_DAYS
        return ngettext(
            "As each forecast run closes, for its first day",
            "As each forecast run closes, for each of its first %(days)s days",
            days,
        ) % {"days": days}

    def schedule_intro(self, arriving_name):
        return _(
            "It runs as each run of its forecast closes, once for each day of the run, and again whenever its "
            "data or its steps change."
        )


class PerArrival(RunModeRules):
    name = "per_arrival"
    label = gettext_lazy("For each period of a dataset, as it arrives")
    reads_arrivals = True
    variant_items = False
    default_lookback = 1
    span_parameter = PERIOD
    span_words = gettext_lazy("Each period, as it arrives")

    def problems(self, product) -> list[str]:
        found = checks.period_loads(product.graph)
        if len(found) != 1:
            return [
                f"A product run for each arriving period loads one dataset by the parameter '{PERIOD}' "
                f"(temporal_extent), not {len(found)}"
            ]
        return checks._lookback_problems(product)

    def units(self, product, combinations, *, runs=None):
        return arrivals.units_for_periods(product, unit_list.arrived(product))

    def waiting_for(self, product) -> str:
        collection, _variable = unit_list.arrival_collection(product)
        if collection is not None and collection.has_runs():
            return checks._run_not_named(checks.period_loads(product.graph)[0], collection, product.graph)
        if not unit_list.arrived(product):
            return "No period of its data has arrived yet: it has nothing to make until one does."
        return ""

    def period_loads(self, product):
        return set(checks.period_loads(product.graph))

    def arrival_units(self, product, collection, items):
        if unit_list.arrival_collection(product)[0] != collection:
            return []
        return arrivals.arrival_units(product, items)

    def wakes_parked_units(self, product, readings):
        """Not when it reads the dataset by its period only: a period arriving runs the units whose window
        holds it (:meth:`arrival_units`), and a unit whose window reaches into a gap waits for no other
        period (#1035). Read any other way besides (a baseline over a range), a parked unit may wait for it."""
        by_period = set(checks.period_loads(product.graph))
        return any(entry.node_id not in by_period for entry in readings)

    def ready(self, product, unit, resolved, *, run_loads, period_loads):
        """Every period of its lookback window there."""
        if not unit.get(PERIOD) or checks.lookback(product) == 1:
            return True
        held = checks.window(product, unit[PERIOD])
        for node_id in period_loads:
            times = [item.time for item in resolved[node_id].items]
            if not all(any(calendar_periods.holds(period, time) for time in times) for period in held):
                return False
        return True

    def cadence(self, product, _seen=()):
        """Its arriving input's."""
        return unit_list.cadence(unit_list.arrival_collection(product)[0], _seen)

    def when(self, product):
        arriving = unit_list.arrival_collection(product)[0]
        count = checks.lookback(product)
        if arriving is None:
            return str(product.get_run_mode_display())
        if count == 1:
            return _("For each period of %(name)s, as it arrives") % {"name": arriving.name}
        return _("For each period of %(name)s, as it arrives, over %(count)s periods up to it") % {
            "name": arriving.name,
            "count": count,
        }

    def when_planned(self, arguments):
        return _("For each period of its data, as it arrives")

    def schedule_intro(self, arriving_name):
        if arriving_name:
            return _(
                "It runs for each period of %(name)s as it arrives, and once published, for every period already there."
            ) % {"name": arriving_name}
        return _(
            "It runs for each period of its data as it arrives, and once published, for every period already there."
        )

    def settings_note(self, arriving_name):
        if arriving_name:
            return _("It runs for each period of %(name)s as it arrives.") % {"name": arriving_name}
        return _("It runs for each period of its data as it arrives.")


#: Every run mode, in the order they are offered.
_RUN_MODES = {rules.name: rules for rules in (RunModeRules(), PerArrival(), PerRun())}


def rules(name: str | None) -> RunModeRules:
    """The rules of the run mode ``name``; ``fixed``'s for none."""
    return _RUN_MODES[name or RunModeRules.name]


def run_mode(product) -> RunModeRules:
    """The rules of ``product``'s run mode."""
    return rules(product.run_mode)


def every() -> list[RunModeRules]:
    """Every run mode's rules, in the order they are offered."""
    return list(_RUN_MODES.values())


def making_forecasts() -> list[str]:
    """The run modes whose products run as a forecast run closes."""
    return [name for name, found in _RUN_MODES.items() if found.makes_forecasts]
