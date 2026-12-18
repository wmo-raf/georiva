"""What each run mode decides, in one place (ADR 0066 §9)."""

from __future__ import annotations

from django.core.exceptions import ValidationError

from georiva.geoprocessing import periods as calendar_periods

from ..workflows import load
from . import arrivals, checks, create, unit_list
from .constants import PERIOD, RUN, WINDOW


class RunModeRules:
    """What a run mode decides, in one place (ADR 0066 §9): what else it checks, which units it has and
    what it waits for, which loads its units read by run or period, which units an arrival or a closing
    run starts, and when a unit is ready. :func:`run_mode` gives a product's; ``fixed`` is this class."""

    #: Whether its outputs are forecasts, pruned with their runs.
    makes_forecasts = False
    #: Whether a variant may become Items in its one output collection.
    variant_items = True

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

    def ready(self, product, unit: dict, resolved: dict, *, run_loads, period_loads) -> bool:
        """Whether ``unit`` may run, every required input present."""
        return True


class PerRun(RunModeRules):
    makes_forecasts = True

    def problems(self, product) -> list[str]:
        return checks._per_run_problems(product)

    def units(self, product, combinations, *, runs=None):
        if runs is None:
            runs = unit_list.closed_runs(product)
        windows = [window for run in sorted(runs) for window in unit_list.run_windows(product, run)]
        return [{**unit, **window} for unit in combinations for window in windows]

    def waiting_for(self, product) -> str:
        if not unit_list.closed_runs(product):
            return "No run of its forecast has closed yet: it has nothing to make until one does."
        return ""

    def run_loads(self, product):
        return set(checks._run_loads(product.graph))

    def closed_run_units(self, product, closed):
        if closed.get("collection") not in {c.pk for c in unit_list.run_collections(product)}:
            return []
        reference_time = load._instant(closed["reference_time"])
        if reference_time not in unit_list.closed_runs(product):
            return []
        return unit_list.units(product, runs=[reference_time])

    def ready(self, product, unit, resolved, *, run_loads, period_loads):
        """A window of a run is covered: the run holds its end, and its start (unless the start is the
        run's own, when nothing has fallen yet)."""
        if WINDOW not in unit:
            return True
        begins, ends = (load._instant(end) for end in unit[WINDOW])
        run_start = load._instant(unit[RUN])
        for node_id in run_loads:
            times = {item.time for item in resolved[node_id].items}
            if ends not in times or (begins != run_start and begins not in times):
                return False
        return True


class PerArrival(RunModeRules):
    variant_items = False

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
        if not unit_list.arrived(product):
            return "No period of its data has arrived yet: it has nothing to make until one does."
        return ""

    def period_loads(self, product):
        return set(checks.period_loads(product.graph))

    def arrival_units(self, product, collection, items):
        if unit_list.arrival_collection(product)[0] != collection:
            return []
        return arrivals.arrival_units(product, items)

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


_RUN_MODES = {"fixed": RunModeRules(), "per_run": PerRun(), "per_arrival": PerArrival()}


def run_mode(product) -> RunModeRules:
    """The rules of ``product``'s run mode."""
    return _RUN_MODES[product.run_mode]
