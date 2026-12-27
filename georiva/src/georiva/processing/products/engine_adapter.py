"""A live product as the Derivation Engine runs it (:class:`ProductUnits`)."""

from __future__ import annotations

import logging
from datetime import UTC

import numpy as np
from django.db import transaction

from georiva.geoprocessing import slots

from ..units import OutputAsset, OutputItem, ResolvedInput
from ..workflows import load, refs
from ..workflows import run as workflow
from ..workflows.standard import once_labelled
from . import create, events, run_modes, unit_list
from .constants import BANDS, GEOJSON, PERIOD, RUN, SLOT_MATCHING, SLOT_PROCESSES, WINDOW

logger = logging.getLogger(__name__)


class ProductUnits:
    """A live product as the engine runs it: its units, their inputs, their output Item and the graph
    that computes it."""

    def __init__(self, product):
        self.product = product
        self.type = product.engine_type
        # The idempotency key of a unit is its inputs, as last written, and this (ADR 0066 §11).
        self.version = product.published_digest
        self.parameters = dict(product.arguments or {})
        self.slot_loads = _slot_loads(product.graph)
        self.slot_matched = _slot_matched_loads(product.graph)
        self.mode = run_modes.run_mode(product)
        self.run_loads = self.mode.run_loads(product)
        self.period_loads = self.mode.period_loads(product)

    def readiness(self, unit, resolved) -> bool:
        """Every input present, and what its run mode asks besides (:meth:`RunModeRules.ready`)."""
        if not all(ri.present for ri in resolved.values() if ri.required):
            return False
        return self.mode.ready(
            self.product, unit or {}, resolved, run_loads=self.run_loads, period_loads=self.period_loads
        )

    def outlives_inputs(self, unit, resolved, item) -> bool:
        """Whether ``item``, the output ``unit`` made, is kept as it is though its inputs changed: retention
        has deleted some of them, and it would be made again from what is left
        (:meth:`RunModeRules.outlives_inputs`)."""
        return self.mode.outlives_inputs(self.product, unit or {}, resolved, item, run_loads=self.run_loads)

    def parameters_of(self, unit) -> dict:
        """The graph's parameters for ``unit``: the fixed arguments, and its one value of each variant."""
        return unit_list.unit_parameters(self.product, unit or {})

    # -- units

    def makes(self, unit) -> bool:
        """Whether ``unit`` is one the product makes, as it is published now (:func:`.unit_list.makes`).

        Asked under the product's row lock, once the unit's run is taken: a publish under way is waited
        for, and one that begins later finds the run and forgets it.
        """
        with transaction.atomic():
            rows = type(self.product).objects.select_for_update(no_key=True)
            published = rows.filter(pk=self.product.pk).first()
            return published is not None and unit_list.makes(published, unit or {})

    def candidate_units(self, trigger):
        # A fixed product runs when it is published or run by hand, never for an arrival;
        # a per-run product, besides, for a run that closed in a forecast it reads.
        trigger = trigger or {}
        closed = trigger.get("run_closed")
        found = self.mode.closed_run_units(self.product, closed) if closed else None
        if found is not None:
            return found
        return list(trigger.get("units") or [])

    # -- inputs

    def look_ahead(self, units) -> None:
        """Read at once what :meth:`resolve_inputs` is about to be asked for each of ``units``, inside
        ``load.asking_once``: the steps of their periods, or of their runs."""
        if not units:
            return
        parameters = create._parameters_known(self.product.graph, self.parameters_of(units[0]))
        loads = workflow.load_nodes(self.product.graph, parameters)
        spans = [self.parameters_of(unit)[PERIOD] for unit in units if unit.get(PERIOD)] if self.period_loads else []
        spans = [[load._instant(end) for end in span] for span in spans]
        runs = {unit[RUN] for unit in units if RUN in unit}
        for node_id in self.period_loads | self.run_loads:
            arguments = loads[node_id]
            try:
                collection = load.find_collection(self.product.organisation, arguments["id"])
                variable = load.find_variable(collection, arguments.get("bands"))
            except load.CollectionNotFound:
                continue
            if node_id in self.run_loads:
                load.look_ahead(collection, variable, runs=runs)
            elif spans:
                span = [min(start for start, _ in spans), max(end for _, end in spans)]
                load.look_ahead(collection, variable, span=span)

    def resolve_inputs(self, unit) -> dict[str, ResolvedInput]:
        resolved = {}
        unit = unit or {}
        parameters = create._parameters_known(self.product.graph, self.parameters_of(unit))
        for node_id, arguments in workflow.load_nodes(self.product.graph, parameters).items():
            collection = variable = None
            try:
                collection = load.find_collection(self.product.organisation, arguments["id"])
                variable = load.find_variable(collection, arguments.get("bands"))
                pairs = load.load_inputs(
                    collection, variable, arguments.get("temporal_extent"), arguments.get("reference_time")
                )
            except load.CollectionNotFound:
                # A collection gone, or no longer visible to the organisation: the input is absent.
                pairs = []
            slot = parameters.get(self.slot_loads.get(node_id, ""))
            if slots.is_slot(slot):
                # What the slot's process reads of it: lineage and readiness are of the slot's steps only.
                pairs = [(item, asset) for item, asset in pairs if _in_slot(item.time, slot)]
            if node_id in self.slot_matched and unit.get(PERIOD):
                # A normal matched to the period's calendar slot: only that slot's normal is read.
                moment = load._instant(unit[PERIOD])
                pairs = [(item, asset) for item, asset in pairs if _holds(item, moment)]
            if node_id in self.run_loads and WINDOW in (unit or {}):
                # What the window holds: its steps, and the step its start is (what a running total is undone from).
                begins, ends = (load._instant(end) for end in unit[WINDOW])
                pairs = [(item, asset) for item, asset in pairs if begins <= item.time <= ends]
            resolved[node_id] = ResolvedInput(
                node_id,
                required=True,
                items=[item for item, _ in pairs],
                assets=[asset for _, asset in pairs],
                collection=collection,
                variable=variable,
            )
        return resolved

    # -- output

    def outputs(self, unit) -> OutputItem:
        properties = {"georiva:product": self.product.slug}
        if unit.get(PERIOD):
            properties["georiva:period"] = unit[PERIOD]
        elif WINDOW in (unit or {}):
            properties["georiva:window"] = list(unit[WINDOW])
        else:
            start, end = create._range(self.product)
            properties["georiva:range"] = [start.isoformat(), end.isoformat()]
        slot = unit_list.unit_slot(self.product, unit)
        if slot is not None:
            properties.update({"georiva:slot": slot, "georiva:baseline": unit_list.baseline(self.product)})
        time, reference_time = unit_list.output_key(self.product, unit)
        return OutputItem(
            collection=self.provision_collection(unit),
            time=time,
            reference_time=reference_time,
            properties=properties,
        )

    def provision_collection(self, unit=None):
        """The collection ``unit``'s output is in, created ``private`` the first time it is written
        (ADR 0066 §14). A product without a variant making collections has one, its ``output_collection``."""
        from georiva.core.models import Collection

        product = self.product
        slug, name = unit_list.variant_collection(product, unit or {})
        one = slug == product.slug
        if one and product.output_collection_id is not None:
            return product.output_collection
        catalog = create.output_catalog(product)
        if catalog is None or catalog.organisation_id != product.organisation_id:
            raise ValueError(f"{product.name} has no catalog of its organisation to write its output in")
        with transaction.atomic():
            collection, _ = Collection.objects.get_or_create(
                catalog=catalog,
                slug=slug,
                defaults={
                    "name": name,
                    "description": product.description,
                    "visibility": Collection.Visibility.PRIVATE,
                    "derived_by": product.engine_type,
                    # A run's windows are forecasts: retention prunes them as it does the run.
                    "is_forecast": run_modes.run_mode(product).makes_forecasts,
                    # A product run per arrival has a period for each of its input's: its cadence.
                    "time_resolution": run_modes.run_mode(product).cadence(product),
                },
            )
            if collection.derived_by != product.engine_type:
                raise ValueError(f"Collection {catalog.slug}/{collection.slug} is written by another product")
            if one:
                type(product).objects.filter(pk=product.pk).update(output_collection=collection)
                product.output_collection = collection
        return collection

    def output_variable(self, units: str, unit=None, band: str | None = None, array=None):
        """The output Variable — or that of ``band``, for a result of several fields — created in the
        result's unit the first time it is written, named and with the time statistic its template or
        workflow gives (``create.output_name``, ``create.output_statistic``), drawn as its template or
        process says over ``array``, the first field written (``display``)."""
        from georiva.core.models import Unit, Variable

        found, _ = Unit.objects.get_or_create(symbol=units, defaults={"name": units})
        collection = self.provision_collection(unit)
        named = create.output_name(self.product) or collection.name
        name = f"{named}: {create.band_label(self.product, band)}" if band else named
        variable, created = Variable.objects.get_or_create(
            collection=collection,
            slug=band or self.product.output_variable,
            # What one of its values is over time, as its workflow or template says (ADR 0051).
            defaults={
                "name": name,
                "source_unit": found,
                "unit": found,
                **create.output_statistic(self.product, units).fields(),
            },
        )
        if variable.source_unit_id != found.pk:
            held = variable.source_unit.symbol
            if not once_labelled(units, held):
                raise ValueError(f"Output Variable {variable.slug!r} holds {held}; the workflow gives {units}")
            # The values are the same and only their label was written wrongly, before: refusing them would stop a
            # product nobody can correct in the admin, and relabelling them would break what reads them in it.
            logger.warning(
                "Output Variable %r of %s is labelled %s, which reads as another unit than its values are in, %s. "
                "It keeps that label; a product made anew gets the right one.",
                variable.slug,
                self.product.name,
                held,
                units,
            )
        if created:
            from . import display

            display.seed(variable, display.hint(self.product, band), array)
        return variable

    def transform(self, unit, resolved) -> list[OutputAsset]:
        from ..workflows.areas import Areas

        session = next(iter(resolved.values())).session
        catalog = self.provision_collection(unit).catalog
        result = workflow.run_graph(
            self.product.graph,
            organisation=self.product.organisation,
            session=session,
            parameters=self.parameters_of(unit),
            boundary=boundary_shape(catalog),
        )
        if isinstance(result, Areas):
            return [self._areas_asset(result, unit)]
        if "t" in result.dims and unit.get(PERIOD):
            # The period a unit run per arrival is for: the last of a lookback window.
            result = _at(result, unit[PERIOD])
        elif "t" in result.dims and result.sizes["t"] == 1:
            result = result.isel(t=0, drop=True)
        if BANDS in result.dims:
            # Several fields (a fitted distribution's parameters): a Variable each, in its own unit.
            band_units = result.attrs.get("band_units") or {}
            return [
                self._field_asset(result.sel({BANDS: band}, drop=True), band_units.get(str(band)), unit, str(band))
                for band in result[BANDS].values
            ]
        return [self._field_asset(result, result.attrs.get("units"), unit)]

    def _field_asset(self, result, units, unit=None, band=None) -> OutputAsset:
        if set(result.dims) != {"y", "x"}:
            dims = tuple(result.dims)
            raise ValueError(f"A product's result is one field (y, x), or several along bands, not {dims}")
        if not units:
            raise ValueError(f"The workflow's result says no unit{f' for {band}' if band else ''}")
        result = result.transpose("y", "x")
        array = np.asarray(result.values, dtype="float32")
        return OutputAsset(
            variable=self.output_variable(units, unit, band, array),
            array=array,
            bounds=_bounds(result),
            crs=result.attrs.get("crs", "EPSG:4326"),
            width=array.shape[1],
            height=array.shape[0],
        )

    def _areas_asset(self, result, unit=None) -> OutputAsset:
        """Areas as one GeoJSON asset, clipped as vectors as the catalog clips its rasters (ADR 0066 §18)."""
        result = clipped_as(self.provision_collection(unit).catalog, result)
        units = result.units
        if not units:
            raise ValueError("The workflow's result says no unit")
        return OutputAsset(
            variable=self.output_variable(units, unit),
            format=GEOJSON,
            document=result.feature_collection(),
            summary=result.summary(),
            bounds=result.bounds(),
            crs=result.attrs.get("crs", "EPSG:4326"),
        )

    # -- what the engine tells a product it did

    def published(self, unit, item, assets) -> None:
        events.record_published(self.product, unit, item, assets)

    def retracted(self, unit, item) -> None:
        events.record_retracted(self.product, unit, item)

    def withdraw(self, unit, item) -> None:
        events.withdraw(self.product, unit, item)


def _at(result, period):
    """The step of ``result`` at ``period``'s time."""
    moment = np.datetime64(load._instant(period).astimezone(UTC).replace(tzinfo=None), "ns")
    found = np.flatnonzero(result["t"].values == moment)
    if not len(found):
        raise ValueError(f"The workflow's result holds no time step at the period {period}")
    return result.isel(t=int(found[0]), drop=True)


#: How far, in degrees, the border areas are cut along may be from the boundary's own: about 110 m, finer than any
#: grid read. A boundary's file follows a coast in tens of thousands of points, and every level cut along it would
#: carry them.
BORDER_TOLERANCE = 0.001


def _catalog_boundary(catalog):
    """The catalog's boundary (an ``AdminBoundary``), or ``None``. Raises ``BoundaryLost`` where
    the catalog clips to one that was deleted, a preview included."""
    from georiva.core.boundaries import boundary_to_clip_to

    # Read past ``boundary_to_clip_to`` on purpose: it answers None where nothing is clipped, and a
    # catalog that is not clipped may still have a boundary, which is the area a product is computed over.
    return catalog.boundary if catalog.clip_mode == "none" else boundary_to_clip_to(catalog)


def boundary_shape(catalog):
    """The shape of the boundary of ``catalog``, which a product writes to, as shapely: what its run's areas
    are clipped to (``workflow.RunContext.boundary``). ``None`` where it has none."""
    boundary = _catalog_boundary(catalog)
    return _shape(boundary) if boundary is not None else None


def clip_box(catalog) -> tuple | None:
    """``(west, south, east, north)`` of the boundary ``catalog`` cuts what is written to it to; ``None`` where it
    cuts nothing."""
    from georiva.core.boundaries import boundary_to_clip_to

    boundary = boundary_to_clip_to(catalog)
    return tuple(boundary.bbox) if boundary is not None else None


def clipped_as(catalog, areas):
    """``areas`` cut as vectors as ``catalog``, which they are written to, cuts its rasters: to its boundary,
    to that boundary's bounding box, or not at all. Published areas and previewed ones alike."""
    boundary = _catalog_boundary(catalog)
    if boundary is None or catalog.clip_mode == "none":
        return areas
    from shapely.geometry import box

    return areas.clipped(_shape(boundary) if catalog.clip_mode == "mask" else box(*boundary.bbox))


def _shape(boundary):
    """A boundary's shape, as shapely, its border simplified within :data:`BORDER_TOLERANCE`."""
    from shapely import wkt

    return wkt.loads(boundary.geom.wkt).simplify(BORDER_TOLERANCE, preserve_topology=True)


def _slot_loads(graph: dict) -> dict[str, str]:
    """``{load node: parameter}`` of each load a slot process reads directly, its slot named by that parameter."""
    nodes = workflow.nodes(graph)
    found = {}
    for node in nodes.values():
        if node.get("process_id") not in SLOT_PROCESSES:
            continue
        arguments = node.get("arguments", {})
        data, slot = arguments.get("data"), arguments.get("slot")
        if not (refs.is_node_ref(data) and refs.is_parameter_ref(slot)):
            continue
        source = nodes.get(data["from_node"], {})
        if source.get("process_id") == "load_collection":
            found[data["from_node"]] = slot["from_parameter"]
    return found


def _slot_matched_loads(graph: dict) -> set[str]:
    """The loads a slot-matching process reads directly as an input it matches by slot (a ``normal``)."""
    nodes = workflow.nodes(graph)
    found = set()
    for node in nodes.values():
        for name in SLOT_MATCHING.get(node.get("process_id"), ()):
            read = node.get("arguments", {}).get(name)
            source = nodes.get(read["from_node"], {}) if refs.is_node_ref(read) else {}
            if source.get("process_id") == "load_collection":
                found.add(read["from_node"])
    return found


def _holds(item, moment) -> bool:
    """Whether ``item`` is the normal of the calendar slot ``moment`` is in, whatever its year."""
    slot = (item.properties or {}).get("georiva:slot")
    return slots.is_slot(slot) and slots.index(moment, slot["resolution"]) == slot["index"]


def _in_slot(moment, slot) -> bool:
    return slots.index(moment, slot["resolution"]) == slot["index"]


def _bounds(result) -> list[float]:
    """``[west, south, east, north]`` of a regular grid from its cell-centre coordinates."""
    x, y = result["x"].values, result["y"].values
    dx = abs(x[1] - x[0]) if len(x) > 1 else 0.0
    dy = abs(y[0] - y[1]) if len(y) > 1 else 0.0
    return [float(x.min() - dx / 2), float(y.min() - dy / 2), float(x.max() + dx / 2), float(y.max() + dy / 2)]
