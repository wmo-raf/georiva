"""Derived products: created, published and run through the Derivation Engine (ADR 0066).

A product is data (``models.DerivedProduct``): its own openEO graph, its fixed
arguments and a run mode. This module is everything done to one:

- :func:`new_product` makes a draft, giving each ``load_collection`` the unit it
  reads in — the Variable's served unit at that moment, kept in the graph and so in
  the digest; a later served-unit change does not change what the product makes.
- :func:`edit` changes it: a product never published as it stands, a published
  one in its **draft**, the live version running as it was until the draft is
  published (:func:`publish`) or discarded (:func:`discard_draft`).
- :func:`plan` says what publishing would do, and :func:`publish` does it: a
  changed digest makes every output stale, so the next run rebuilds them; changed
  variant values only add the new units and retract the outputs of those removed.
- :func:`delete` removes it, keeping its outputs as plain data or retracting them.
- :func:`run_units` runs its units — all, or those chosen — through the engine, inline
  or one task each on ``georiva-processing``. ``rebuild`` takes the digest-change
  path for an unchanged product.

The engine runs products: :class:`ProductUnits` is a product as the engine sees
it, found by its engine type (``product:<pk>``) through :func:`product_units`, so
the sweeps, the input-deletion redispatch and the per-unit task reach a live
product's units. The engine owns the run lock, readiness, idempotency (input
checksums and the digest), the COG, the Item, lineage and retraction; the product
brings its units, their inputs and the graph that computes their output.
Publishing and retracting an output are recorded as ``ProductOutputPublished``
and ``ProductOutputRetracted``.

Run modes (ADR 0066 §9):

- ``fixed``: one unit, over its ``range`` argument (``[start, end)``, ISO 8601),
  whose Item's time is the range's start; the graph reads the range as the
  parameter ``range``. It runs when it is published, or by hand.
- ``per_run``: a unit per closed run of the forecast it reads and per 24-hour
  window of that run, consecutive from the run's start, for its ``days`` argument
  (5 when it names none); the graph reads the run as the parameter ``run`` (its
  reference time) and the window as ``window`` (``[start, end]``); its Item's time
  is the window's end and its reference time the run's. A run's closing runs its
  units (``on_run_closed``); a run of what another per-run product makes is closed once
  that product has ended every unit of it (``forecast_runs``).
- ``per_arrival``: one unit per period of one input, run as each period arrives.
  The input is the one ``load_collection`` whose temporal extent is the parameter
  ``period``; a unit gives it that period's instant, and its Item has that time.
  Ingestion publishing a period (``items_published``) and the engine making one
  (``unit_completed``) both reach :func:`on_published`, which queues the units of
  every live product the period arrives for, and wakes the parked units of every
  product reading what was published. Publishing such a product runs it for every
  period already there. Its ``lookback`` argument reads the arriving input over a
  **window** of that many periods, the unit's own the last (a 3-dekad total): the
  unit is ready once every period of its window is there, and a period arriving
  runs every unit whose window it is in (:func:`arrival_units`).

**Recompute follows lineage** (ADR 0066 §13). A published Item that outputs were
made from — a corrected period, a normal made again — makes those outputs stale,
found by their ``DerivationLink``, and they are made again as a changed digest makes
them (:func:`mark_linked_outputs_stale`). What is made again is published in turn,
so a correction runs down a chain of products.

A product's result is a field, written as a COG, or areas (``workflows.areas``),
written as one GeoJSON asset clipped as vectors to its catalog's boundary.

**Nothing depends on an arrival being heard** (#1078). A unit gets its ``DerivationRun`` as it is queued,
so the derivations sweep finds those never queued (:func:`queue_every_missed`), and a product resumed
queues all it missed while it was paused (:func:`catch_up`).

**Variants** (ADR 0066 §10) are list-valued arguments that multiply the units: one
unit per combination of their values, each run with one value of each. A variant is
recorded in ``DerivedProduct.variants`` as what it becomes. ``items`` in the one
output collection is for a value that says the output's time — a calendar slot
(``georiva.geoprocessing.slots``): its Item is timed at the slot's start in the
baseline's first year, a storage key only, and says its slot and baseline in
``georiva:slot`` and ``georiva:baseline`` (§17). Any other variant makes separate
``collections``, one per value (an absolute and a relative anomaly, whose units
differ): the collection's address name is the product's with the value added
(:func:`variant_collection`). A variant's values are not in the digest: changing
them adds the new units and retracts the removed, and rebuilds no other.
"""

from __future__ import annotations

from . import level_styles
from .arrivals import (
    arrival_units,
    catch_up,
    mark_linked_outputs_stale,
    on_published,
    queue_every_missed,
    units_for_periods,
)
from .checks import (
    held_back,
    lookback,
    period_loads,
    validate,
    window,
)
from .constants import (
    BANDS,
    DAYS,
    DEFAULT_DAYS,
    GEOJSON,
    LOOKBACK,
    MAX_LOOKBACK,
    PERIOD,
    PERIOD_INSTANT,
    RANGE,
    RUN,
    SLOT_MATCHING,
    SLOT_PROCESSES,
    UNDO_RUNNING_TOTAL,
    VARIANT_COLLECTIONS,
    VARIANT_ITEMS,
    WINDOW,
    WINDOW_HOURS,
    WINDOW_STATISTIC,
)
from .create import (
    band_label,
    cell_arguments,
    cell_km,
    collection_id,
    declared_otherwise,
    draws_areas,
    fill_load_units,
    from_template,
    input_arguments,
    new_product,
    output_bands,
    output_catalog,
    output_name,
    output_statistic,
    output_units,
    read_product,
    read_refusal,
    read_variable,
    running_totals,
    undo_running_total,
    undo_running_totals,
)
from .drafts import (
    changed_since_published,
    discard_draft,
    edit,
    edited,
    has_draft,
)
from .engine_adapter import (
    ProductUnits,
)
from .events import (
    areas_summary,
    raster_summary,
    record_published,
    record_retracted,
)
from .forecast_runs import (
    closed_runs,
    run_collections,
)
from .lifecycle import (
    PublishPlan,
    adopt_process_versions,
    delete,
    follow_every_process_version,
    follow_process_versions,
    mark_outputs_stale,
    pause,
    plan,
    publish,
    resume,
    start,
)
from .reading import (
    Losing,
    MadeShapes,
    ProductInput,
    distinct_inputs,
    inputs,
    losing_with,
    maker_of,
    output_collections,
    pausing_those_losing,
    producer_of,
    readers_of,
    shapes_made_from,
)
from .run_modes import (
    PerArrival,
    PerRun,
    RunModeRules,
    run_mode,
)
from .signals import (
    ensure_product_context,
    on_items_published,
    on_run_closed,
    on_unit_completed,
)
from .unit_list import (
    arrival_collection,
    arrived,
    baseline,
    engine_type,
    organisation_for_origin,
    product_units,
    run_units,
    run_windows,
    unit_label,
    unit_parameters,
    unit_slot,
    unit_title,
    unit_titler,
    units,
    variant_collection,
    why_no_units,
)

__all__ = [
    "MadeShapes",
    "shapes_made_from",
    "band_label",
    "distinct_inputs",
    "BANDS",
    "DAYS",
    "DEFAULT_DAYS",
    "GEOJSON",
    "LOOKBACK",
    "MAX_LOOKBACK",
    "PERIOD",
    "PERIOD_INSTANT",
    "PerArrival",
    "PerRun",
    "ProductInput",
    "ProductUnits",
    "PublishPlan",
    "RANGE",
    "RUN",
    "RunModeRules",
    "SLOT_MATCHING",
    "SLOT_PROCESSES",
    "UNDO_RUNNING_TOTAL",
    "VARIANT_COLLECTIONS",
    "VARIANT_ITEMS",
    "WINDOW",
    "WINDOW_HOURS",
    "WINDOW_STATISTIC",
    "adopt_process_versions",
    "areas_summary",
    "arrival_collection",
    "arrival_units",
    "arrived",
    "baseline",
    "changed_since_published",
    "closed_runs",
    "collection_id",
    "delete",
    "discard_draft",
    "edit",
    "edited",
    "engine_type",
    "ensure_product_context",
    "fill_load_units",
    "follow_every_process_version",
    "follow_process_versions",
    "from_template",
    "catch_up",
    "cell_arguments",
    "input_arguments",
    "declared_otherwise",
    "draws_areas",
    "cell_km",
    "has_draft",
    "held_back",
    "inputs",
    "level_styles",
    "lookback",
    "maker_of",
    "mark_linked_outputs_stale",
    "mark_outputs_stale",
    "new_product",
    "on_items_published",
    "on_published",
    "on_run_closed",
    "on_unit_completed",
    "organisation_for_origin",
    "output_bands",
    "output_catalog",
    "output_collections",
    "output_name",
    "output_statistic",
    "output_units",
    "period_loads",
    "pause",
    "queue_every_missed",
    "plan",
    "producer_of",
    "product_units",
    "publish",
    "raster_summary",
    "read_product",
    "read_refusal",
    "read_variable",
    "readers_of",
    "Losing",
    "losing_with",
    "pausing_those_losing",
    "record_published",
    "record_retracted",
    "resume",
    "run_collections",
    "run_mode",
    "run_units",
    "run_windows",
    "running_totals",
    "start",
    "undo_running_total",
    "undo_running_totals",
    "unit_label",
    "unit_title",
    "unit_titler",
    "unit_parameters",
    "unit_slot",
    "units",
    "units_for_periods",
    "validate",
    "variant_collection",
    "why_no_units",
    "window",
]
