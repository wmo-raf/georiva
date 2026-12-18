"""A graph run as one unit of the Derivation Engine (spike, #1018).

The engine keeps what it owns — the ``DerivationRun`` lock, readiness, idempotency,
the COG written through the shared materializer, the registered Item, the
``DerivationLink`` rows and the events — and the graph takes the place of a
recipe's compute. This adapter is the bridge for the spike only: the product
models that replace recipes (ADR 0066 §1) give the engine its graph directly.

A unit is JSON: the graph, the organisation, the output collection and Variable,
and the output Item's time.
"""

from __future__ import annotations

from datetime import datetime

import numpy as np

from georiva.processing.recipe import BaseRecipe, OutputAsset, OutputItem, ResolvedInput

from . import load, run


def make_unit(*, graph: dict, organisation_id: int, output_collection_id: int, output_variable: str, time: datetime):
    return {
        "graph": graph,
        "organisation_id": organisation_id,
        "output_collection_id": output_collection_id,
        "output_variable": output_variable,
        "time": time.isoformat(),
    }


class GraphUnitRecipe(BaseRecipe):
    """The engine's view of a graph run. Not registered: nothing dispatches it by type."""

    type = "workflow-graph"
    version = "1"

    def __init__(self, unit: dict):
        from georiva.core.models import Collection
        from georiva.organisations.models import Organisation

        self.organisation = Organisation.objects.get(pk=unit["organisation_id"])
        self.output_collection = Collection.objects.select_related("catalog").get(
            pk=unit["output_collection_id"], catalog__organisation=self.organisation
        )
        self._loads = []
        for i, arguments in enumerate(run.load_nodes(unit["graph"])):
            collection = load.find_collection(self.organisation, arguments["id"])
            variable = load.find_variable(collection, arguments.get("bands"))
            self._loads.append((f"load_{i}", collection, variable, arguments.get("temporal_extent")))
        # Each input is read in the unit load_collection reads it in: its served unit (ADR 0066 §16).
        self.input_units = {role: variable.unit.symbol for role, _, variable, _ in self._loads}

    def enumerate_units(self, selector):
        return [selector]

    def resolve_inputs(self, unit) -> dict[str, ResolvedInput]:
        resolved = {}
        for role, collection, variable, temporal_extent in self._loads:
            pairs = load.load_inputs(collection, variable, temporal_extent)
            resolved[role] = ResolvedInput(
                role, required=True, items=[item for item, _ in pairs], assets=[asset for _, asset in pairs]
            )
        return resolved

    def outputs(self, unit) -> OutputItem:
        return OutputItem(collection=self.output_collection, time=datetime.fromisoformat(unit["time"]))

    def transform(self, unit, resolved) -> list[OutputAsset]:
        session = next(iter(resolved.values())).session
        result = run.run_graph(unit["graph"], organisation=self.organisation, session=session)
        if set(result.dims) != {"y", "x"}:
            raise ValueError(f"A graph's result is one field (y, x), not {result.dims}")
        units = result.attrs.get("units")
        if not units:
            raise ValueError("The graph's result says no unit")
        result = result.transpose("y", "x")
        array = np.asarray(result.values, dtype="float32")
        return [
            OutputAsset(
                variable=self._output_variable(unit, units),
                array=array,
                bounds=_bounds(result),
                crs=result.attrs.get("crs", "EPSG:4326"),
                width=array.shape[1],
                height=array.shape[0],
            )
        ]

    def output_unit(self, unit, resolved) -> str:
        return self.input_units[next(iter(self.input_units))]

    def _output_variable(self, unit, units: str):
        from georiva.core.models import Unit, Variable

        found, _ = Unit.objects.get_or_create(symbol=units, defaults={"name": units})
        variable, _ = Variable.objects.get_or_create(
            collection=self.output_collection,
            slug=unit["output_variable"],
            defaults={"name": unit["output_variable"], "source_unit": found, "unit": found},
        )
        if variable.source_unit_id != found.pk:
            raise ValueError(
                f"Output Variable {variable.slug!r} holds {variable.source_unit.symbol}, the graph gives {units}"
            )
        return variable


def _bounds(result) -> list[float]:
    """``[west, south, east, north]`` of a regular grid from its cell-centre coordinates."""
    x, y = result["x"].values, result["y"].values
    dx = abs(x[1] - x[0]) if len(x) > 1 else 0.0
    dy = abs(y[0] - y[1]) if len(y) > 1 else 0.0
    return [float(x.min() - dx / 2), float(y.min() - dy / 2), float(x.max() + dx / 2), float(y.max() + dy / 2)]


def run_graph_unit(unit: dict, **kwargs):
    """Run one graph unit through the engine."""
    from georiva.processing.engine import run_unit

    return run_unit(GraphUnitRecipe(unit), unit, **kwargs)
