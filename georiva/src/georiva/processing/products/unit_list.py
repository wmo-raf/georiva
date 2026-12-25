"""A product's units: which there are, their parameters and output Item, and running them."""

from __future__ import annotations

import itertools
from datetime import UTC, datetime, timedelta

from django.core.exceptions import ValidationError
from django.utils import timezone

from georiva.core import retention
from georiva.core.utils import utc_label
from georiva.geoprocessing import slots

from ..units import unit_hash
from ..workflows import load
from ..workflows import run as workflow
from . import checks, create, engine_adapter, forecast_runs, lifecycle, reading, run_modes
from .constants import PERIOD, PERIOD_INSTANT, RUN, VARIANT_COLLECTIONS, WINDOW, WINDOW_HOURS


def engine_type(product) -> str:
    return product.engine_type


def _variant_combinations(product) -> list[dict]:
    """``{"product": pk}`` with one value of each variant, for each combination of their values."""
    arguments = product.arguments or {}
    names = sorted(product.variants or {})
    combinations = itertools.product(*(arguments.get(name) or [] for name in names))
    return [{"product": product.pk, **dict(zip(names, values, strict=True))} for values in combinations]


def units(product, *, runs=None) -> list[dict]:
    """The product's units, each the identity of one output Item: one per combination of its variants' values;
    for a ``per_run`` product, per closed run (or each of ``runs``, reference times) and window of it; for a
    product run per arrival, per period already arrived."""
    return run_modes.run_mode(product).units(product, _variant_combinations(product), runs=runs)


def kept_units(product, *, read) -> list[dict]:
    """The units whose outputs publishing ``product`` keeps: its units, those of a run that is open again, and
    those with an output of a run that has aged out of its forecast. A reopened run's outputs stand until it
    closes and they are made anew (ADR 0066 §12); an aged-out run's until they age out of their own collection
    (ADR 0041).

    ``read`` are the forecasts ``product`` read as it was published until now (``forecast_runs.run_collections``).
    """
    kept = units(product, runs=forecast_runs.known_runs(product))
    known = {unit_hash(unit) for unit in kept}
    others = {}
    for unit in lifecycle.made_units(product):
        if RUN in unit and unit_hash(unit) not in known:
            others.setdefault(load._instant(unit[RUN]), []).append(unit)
    if not others or not run_modes.run_mode(product).makes_forecasts:
        return kept
    for run in forecast_runs.aged_out(product, others, read=read, now=timezone.now()):
        kept.extend(unit for unit in others[run] if makes(product, unit))
    return kept


def makes(product, unit: dict) -> bool:
    """Whether ``unit`` is still one of ``product``'s by its variants' values and its window: a unit parked or
    queued before the product was published without them is not. Its run or period is not asked about."""
    own = {name: value for name, value in unit.items() if name not in (RUN, WINDOW, PERIOD)}
    if unit_hash(own) not in {unit_hash(combination) for combination in _variant_combinations(product)}:
        return False
    if WINDOW not in unit:
        return True
    return list(unit[WINDOW]) in [found[WINDOW] for found in run_windows(product, unit[RUN])]


def without_output(runs):
    """Those of ``runs`` (a DerivationRun queryset) that made an output which has been deleted since."""
    from ..models import DerivationRun

    return runs.filter(status__in=DerivationRun.ENDED_WITH_OUTPUT, produced_item__isnull=True)


def dropped_by_retention(product, units) -> set[str]:
    """The hashes of those of ``units`` whose output ``product`` made and retention deleted since, for its age or
    for a newer run: it would delete one made again too."""
    from ..models import DerivationRun

    runs = DerivationRun.objects.filter(engine_type=product.engine_type)
    deleted = set(without_output(runs).values_list("unit_hash", flat=True))
    if not deleted:
        return set()
    written = {collection.slug: collection for collection in reading.output_collections(product)}
    now = timezone.now()

    def retired(unit) -> bool:
        collection = written.get(variant_collection(product, unit)[0])
        if collection is None:
            return False
        time, reference_time = output_key(product, unit)
        return retention.releases(collection, time=time, reference_time=reference_time, now=now)

    # Which run is the latest is asked of the database once, not for each unit a newer run replaced.
    with load.asking_once():
        return {uhash for unit in units if (uhash := unit_hash(unit)) in deleted and retired(unit)}


def why_no_units(product) -> str:
    """Why ``product`` has no unit yet, in words: what it waits for, or a variant naming no values."""
    waiting = run_modes.run_mode(product).waiting_for(product)
    if waiting:
        return waiting
    if not _variant_combinations(product):
        return "It has no unit: a variant names no values."
    return ""


def run_windows(product, reference_time: datetime) -> list[dict]:
    """``{"run": …, "window": [start, end]}`` of each window of the run at ``reference_time``, in order."""
    start = load._instant(reference_time)
    found = []
    for day in range(checks._days(product)):
        begins = start + timedelta(hours=WINDOW_HOURS * day)
        ends = begins + timedelta(hours=WINDOW_HOURS)
        found.append({RUN: _iso(start), WINDOW: [_iso(begins), _iso(ends)]})
    return found


def _iso(moment: datetime) -> str:
    return load._instant(moment).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def arrival_collection(product):
    """The collection and Variable whose periods a per-arrival product runs for, or ``(None, None)``."""
    found = checks.period_loads(product.graph)
    if len(found) != 1:
        return None, None
    arguments = workflow.load_nodes(product.graph, create._parameters_known(product.graph, product.arguments))[found[0]]
    try:
        collection = load.find_collection(product.organisation, arguments.get("id"))
        return collection, load.find_variable(collection, arguments.get("bands"))
    except (load.CollectionNotFound, ValueError):
        return None, None


def cadence(collection, _seen=()) -> str:
    """How often ``collection`` has a period (a ``Collection.time_resolution``): its own, else — for the
    output of a product run per arrival, made before outputs said it — the cadence of what that product
    reads. One rule for every product, whether it reads data or another product's output."""
    from ..models import DerivedProduct

    if collection is None:
        return ""
    if collection.time_resolution or not collection.derived_by or collection.pk in _seen:
        return collection.time_resolution or ""
    producer = DerivedProduct.for_origin(collection.derived_by)
    if producer is None:
        return ""
    return run_modes.run_mode(producer).cadence(producer, (*_seen, collection.pk))


def arrived(product, items=None) -> list[str]:
    """The periods (ISO 8601) of the arriving input a per-arrival product has: all, or those of ``items``."""
    collection, variable = arrival_collection(product)
    if collection is None or collection.has_runs():  # read one run at a time, which a period does not name
        return []
    pairs = load.load_inputs(collection, variable)
    if items is not None:
        wanted = {item.pk for item in items}
        pairs = [(item, asset) for item, asset in pairs if item.pk in wanted]
    return sorted({item.time.isoformat() for item, _ in pairs})


def variant_collection(product, unit) -> tuple[str, str]:
    """``(address name, name)`` of the collection ``unit``'s output is in: the product's own, with each value
    of a variant that makes collections added — ``relative: true`` is ``<slug>-relative``, ``false`` adds
    nothing, any other value its own words."""
    slug, labels = [product.slug], []
    for name, becomes in sorted((product.variants or {}).items()):
        if becomes != VARIANT_COLLECTIONS or name not in unit:
            continue
        part = _value_slug(name, unit[name])
        if part:
            slug.append(part)
            labels.append(name.replace("_", " ") if unit[name] is True else str(unit[name]))
    name = f"{product.name} ({', '.join(labels)})" if labels else product.name
    return "-".join(slug), name


def _value_slug(name: str, value) -> str:
    from django.utils.text import slugify

    if value is True:
        return slugify(name)
    if value is False or value is None:
        return ""
    return slugify(str(value))


def unit_slot(product, unit) -> dict | None:
    """The calendar slot ``unit`` makes an Item of, if a variant says one."""
    for name in checks._slot_variants(product):
        if slots.is_slot(unit.get(name)):
            return unit[name]
    return None


def baseline(product) -> list[int]:
    """The years ``[first, last]`` a fixed product's range spans."""
    return slots.baseline_of(*create._range(product))


def unit_parameters(product, unit: dict) -> dict:
    """The values of the graph's parameters for ``unit``: the fixed arguments, its variants' values,
    and a per-run unit's run and window."""
    parameters = dict(product.arguments or {})
    for name in [*(product.variants or {}), RUN, WINDOW]:
        if name in unit:
            parameters[name] = unit[name]
    if unit.get(PERIOD):
        # The window's first period up to the unit's own instant: a later period of the
        # window's last is not read.
        moment = load._instant(unit[PERIOD])
        first = checks.window(product, moment)[0][0]
        parameters[PERIOD] = [first.isoformat(), (moment + PERIOD_INSTANT).isoformat()]
    return parameters


def unit_label(unit: dict) -> str:
    """How a unit is named where it must be typed (``run_product --units``, an address): the first eight
    characters of its hash. Shown to an operator, a unit is :func:`unit_title`."""
    return unit_hash(unit)[:8]


def unit_title(product, unit: dict, *, time_resolution=None) -> str:
    """A unit in words, as the Preview's unit picker and the Runs tab show it: what it is an output of
    — a run's day, an arriving period, a calendar slot or the range — then each variant's value making
    a collection of its own. ``"Run 2026-12-17 00Z · day 2"``, ``"2026 dekad 14 · relative"``,
    ``"Dekad 1 (Jan 1)"``, ``"Jan 1991–Dec 2020"``.

    ``time_resolution`` is the arriving collection's, when the caller has it (else it is looked up for
    a unit of an arriving period)."""
    parts = []
    slot_names = set(checks._slot_variants(product))
    if WINDOW in unit and RUN in unit:
        run = load._instant(unit[RUN])
        day = int((load._instant(unit[WINDOW][0]) - run) / timedelta(hours=WINDOW_HOURS)) + 1
        parts.append(f"Run {run.astimezone(UTC):%Y-%m-%d %H}Z · day {day}")
    elif unit.get(PERIOD):
        if time_resolution is None:
            time_resolution = run_modes.run_mode(product).cadence(product)
        parts.append(_period_title(load._instant(unit[PERIOD]), time_resolution))
    else:
        slot = next((unit[n] for n in sorted(slot_names) if slots.is_slot(unit.get(n))), None)
        if slot is not None:
            parts.append(slots.label(slot))
        else:
            try:
                start, end = create._range(product)
                parts.append(_range_title(start, end))
            except ValidationError:
                parts.append(unit_label(unit))
    for name in sorted(product.variants or {}):
        if name in slot_names or name not in unit:
            continue
        parts.append(_variant_words(name, unit[name]))
    return " · ".join(parts)


def unit_titler(product):
    """:func:`unit_title` for many units of ``product``: its arriving collection looked up once."""
    time_resolution = run_modes.run_mode(product).cadence(product)

    def title(unit: dict) -> str:
        return unit_title(product, unit or {}, time_resolution=time_resolution)

    return title


def _range_title(start: datetime, end: datetime) -> str:
    """A range ``[start, end)`` in words: by months when it is whole months, else by days."""
    last = end - timedelta(microseconds=1)
    if (start.day, start.hour, end.day, end.hour, end.minute) == (1, 0, 1, 0, 0):
        return f"{start:%b %Y}–{last:%b %Y}"
    return f"{start:%Y-%m-%d}–{last:%Y-%m-%d}"


def _period_title(moment: datetime, time_resolution: str) -> str:
    """An arriving period in words, by its collection's time resolution."""
    resolution = slots.of_time_resolution(time_resolution or "")
    if resolution == "month":
        return f"{moment:%b %Y}"
    if resolution:
        return f"{moment.year} {resolution} {slots.index(moment, resolution)}"
    if time_resolution in ("daily", ""):
        return f"{moment:%Y-%m-%d}"
    return utc_label(moment)


def _variant_words(name: str, value) -> str:
    """A variant's value in words: ``relative`` for ``relative: true``, ``not relative`` for false."""
    words = name.replace("_", " ")
    if value is True:
        return words
    if value is False:
        return f"not {words}"
    if slots.is_slot(value):
        return slots.label(value)
    return f"{words} {value}"


def output_key(product, unit) -> tuple[datetime, datetime | None]:
    """``(time, reference_time)`` of ``unit``'s output Item: a per-run unit's window end and run."""
    if WINDOW in unit:
        return load._instant(unit[WINDOW][1]), load._instant(unit[RUN])
    return _output_time(product, unit), None


def _output_time(product, unit) -> datetime:
    """The range's start; for a calendar slot, the slot's start in the baseline's first year (ADR 0066 §17);
    for an arriving period, its time."""
    if unit.get(PERIOD):
        return load._instant(unit[PERIOD])
    start = create._range(product)[0]
    slot = unit_slot(product, unit)
    if slot is not None:
        return slots.start(slot, start.year)
    return start


def run_units(product, *, unit_labels=None, only=None, rebuild=False, dispatch=True, reason="manual_rerun"):
    """Run ``product``'s units — all, those whose label starts one of ``unit_labels``, or ``only`` those given.

    ``rebuild`` makes the outputs stale first, as a changed digest does. Raises
    ``ValueError`` when the product cannot run as it stands.
    """
    from ..engine import run as run_engine
    from ..models import DerivedProduct

    if product.state == DerivedProduct.State.DRAFT:
        raise ValueError(f"{product.name} is a draft; publish it first")
    if product.state == DerivedProduct.State.PAUSED:
        raise ValueError(f"{product.name} is paused")
    if held := checks.held_back(product):
        raise ValueError(held)
    # A later version of a process it calls is followed: its outputs are stale, and made again.
    lifecycle.adopt_process_versions(product)
    if product.digest() != product.published_digest:
        raise ValueError(f"{product.name} has changed since it was published; publish it first")
    chosen = list(only) if only is not None else units(product)
    if unit_labels:
        chosen = [u for u in chosen if any(unit_hash(u).startswith(label) for label in unit_labels)]
        if not chosen:
            raise ValueError(f"{product.name} has no unit {', '.join(unit_labels)}")
    if rebuild:
        lifecycle.mark_outputs_stale(product)
    found = engine_adapter.ProductUnits(product)
    return run_engine(found, {"units": chosen}, dispatch=dispatch, origin=product.engine_type, reason=reason)


def product_units(engine_type: str):
    """The engine's view of the live product ``engine_type`` names, or ``None``: none for one held back by
    a product it reads (``checks.held_back``)."""
    from ..models import DerivedProduct

    product = DerivedProduct.for_origin(engine_type)
    if product is None or product.state != DerivedProduct.State.LIVE or checks.held_back(product):
        return None
    return engine_adapter.ProductUnits(product)


def organisation_for_origin(origin: str):
    """The organisation owning the product an origin names, or ``None``."""
    from ..models import DerivedProduct

    product = DerivedProduct.for_origin(origin)
    return product.organisation_id if product else None
