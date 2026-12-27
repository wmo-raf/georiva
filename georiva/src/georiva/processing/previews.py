"""A derived product's preview: one unit, up to any step, drawn on a map (ADR 0066 §25).

A preview runs the product as it would be published — its draft, if it has one —
for one unit, on ``georiva-processing``. It writes nothing the engine writes: no
Item, no lineage, no run. What it makes goes to the ``previews`` bucket, whose
objects expire a day after they are written:

- ``{org}/previews/{key}.json`` — its state (``running``, ``done`` or
  ``failed``) and, once done, what the map says beside it: the value range, the
  unit, where it lies, how wide it was read and whether that was reduced.
  A failure storage refuses to keep is in the cache instead, for as long as its page would wait;
- ``{org}/previews/{key}.png`` — the field, coloured over its range and
  laid out in Web Mercator for MapLibre to place by its corners;
- ``{org}/previews/{key}.geojson`` — for a step drawing areas, the areas, drawn over
  the field they were drawn on.

``key`` is the cache key: the digest of the graph up to the step and of those of
the product's arguments and variants it reads, the unit, the organisation, the width
read at, and the boundary its areas are clipped to, with how: the catalog's the product
writes to, as its published areas are. Asking again for the same is answered from the bucket, without
computing anything — moving back to a step already previewed among them, even after
a later step changed (:func:`states` says which steps have one).

Each field is read at most :func:`max_width` cells wide (512 by default,
``GEORIVA_PREVIEW_MAX_WIDTH``), and the preview says when that reduced it.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import re
from dataclasses import dataclass, field
from datetime import timedelta

import numpy as np
from django.conf import settings
from django.core.cache import cache
from django.utils import timezone
from django.utils.translation import gettext as _

from .units import unit_hash
from .workflows import load, refs
from .workflows import run as workflow

logger = logging.getLogger(__name__)

#: How a preview's colours run from its lowest value to its highest: viridis, by five stops.
RAMP = [
    (0.0, (68, 1, 84)),
    (0.25, (59, 82, 139)),
    (0.5, (33, 145, 140)),
    (0.75, (94, 201, 98)),
    (1.0, (253, 231, 37)),
]

#: A preview still running after this long has died with its worker: it may be asked for again.
GIVEN_UP_AFTER = timedelta(minutes=20)

#: The farthest north or south Web Mercator reaches.
MERCATOR_LIMIT = 85.0511

KEY = re.compile(r"^[0-9a-f]{64}$")

RUNNING, DONE, FAILED, MISSING = "running", "done", "failed", "missing"


#: Which way previews are read and drawn. 2: around the boundary their output is cut to.
DRAWING = 2


def max_width() -> int:
    return int(getattr(settings, "GEORIVA_PREVIEW_MAX_WIDTH", 512))


@dataclass
class Preview:
    """One preview of an organisation, by its key; once read, as the bucket holds it."""

    key: str
    organisation_slug: str
    state: str = MISSING
    #: What its ``.json`` says.
    facts: dict = field(default_factory=dict)

    def __post_init__(self):
        if not KEY.match(self.key):
            raise ValueError(f"Not a preview key: {self.key!r}")

    @property
    def done(self) -> bool:
        return self.state == DONE

    @property
    def image_path(self) -> str:
        return self._path("png")

    @property
    def areas_path(self) -> str:
        return self._path("geojson")

    @property
    def facts_path(self) -> str:
        return self._path("json")

    def _path(self, suffix: str) -> str:
        return f"{self.organisation_slug}/previews/{self.key}.{suffix}"


def _bucket():
    from georiva.core.storage import storage

    return storage.previews


def _write(path: str, content: bytes) -> None:
    bucket = _bucket()
    if not bucket.is_s3 and bucket.exists(path):
        # A local bucket keeps a file it is given a second time under another name.
        bucket.delete(path)
    bucket.put(path, content)


def _read_facts(preview: Preview) -> dict | None:
    bucket = _bucket()
    path = preview.facts_path
    if not bucket.exists(path):
        return None
    with bucket.open(path) as f:
        return json.loads(f.read())


def _record_failure(preview: Preview, error: str, **more) -> dict:
    """Say why ``preview`` failed where its page reads it, and give what was said: in the bucket or, where
    storage refuses that as well, in the cache. A page is never left waiting for what will not come."""
    facts = {"state": FAILED, "error": error, **more, "computed_at": timezone.now().isoformat()}
    try:
        _write(preview.facts_path, json.dumps(facts).encode())
    except Exception as e:
        logger.warning("The failure of preview %s could not be kept in storage: %s", preview.key, e)
        try:
            cache.set(_cache_key(preview), facts, GIVEN_UP_AFTER.total_seconds())
        except Exception:
            logger.exception("Nor in the cache: its page waits until it gives up")
    return facts


def _cache_key(preview: Preview) -> str:
    return f"preview-failure:{preview.organisation_slug}:{preview.key}"


def _refused_failure(preview: Preview, facts: dict | None) -> dict | None:
    """The failure storage refused to keep, if one came after the ``facts`` it holds."""
    try:
        found = cache.get(_cache_key(preview))
    except Exception as e:
        logger.warning("Cannot ask the cache about preview %s: %s", preview.key, e)
        return None
    if not found:
        return None
    since = (facts or {}).get("computed_at") or (facts or {}).get("started_at") or ""
    return found if found["computed_at"] > since else None


def read_image(preview: Preview) -> bytes | None:
    """The preview's picture, or ``None`` when it is not (or no longer) there."""
    bucket = _bucket()
    path = preview.image_path
    if not bucket.exists(path):
        return None
    with bucket.open(path) as f:
        return f.read()


def read_areas(preview: Preview) -> bytes | None:
    """The preview's areas as a GeoJSON document, or ``None`` when its step draws none (or it is gone)."""
    bucket = _bucket()
    path = preview.areas_path
    if not bucket.exists(path):
        return None
    with bucket.open(path) as f:
        return f.read()


# ---- which preview ----------------------------------------------------------------


def preview_graph(graph: dict, step: str | None) -> dict:
    """The graph a preview runs: up to ``step``, or whole."""
    return workflow.upto(graph, step) if step else graph


def preview_key(product, unit: dict, step: str | None = None, *, width: int | None = None) -> str:
    """The cache key of ``product``'s preview of ``unit`` up to ``step``, as it would be published."""
    from .products import edited

    target = edited(product)
    graph = preview_graph(target.graph, step)
    # Only what the steps up to ``step`` read: a later step's argument changing keeps this preview.
    named = workflow.parameters_named(graph)
    arguments = {name: value for name, value in target.fixed_arguments().items() if name in named}
    variants = {name: kind for name, kind in (target.variants or {}).items() if name in named}
    payload = {
        "organisation": target.organisation_id,
        "graph": workflow.digest(graph, arguments, variants=variants),
        "unit": unit_hash(unit),
        "max_width": width or max_width(),
        "drawn_as": drawn_as(target, step),
        "clipped_to": _clipped_to(written_to(target)),
        # Bumped when a preview of the same thing is read or drawn another way, so that one kept is not shown for it.
        "drawing": DRAWING,
    }
    return hashlib.sha256(workflow.canonical(payload).encode()).hexdigest()


def written_to(product):
    """The catalog ``product``'s output is in, or will be once it is published; ``None`` where it has none yet."""
    from .products import create

    if product.output_collection_id is not None:
        return product.output_collection.catalog
    return create.output_catalog(product)


def _clipped_to(catalog) -> dict | None:
    """Which boundary ``catalog`` has, or lost, and how it clips to it: another is another preview."""
    if catalog is None:
        return None
    return {"boundary": catalog.boundary_id, "lost": catalog.lost_boundary, "clip_mode": catalog.clip_mode}


def drawn_as(product, step: str | None = None) -> dict:
    """How a preview of ``product`` up to ``step`` is coloured, by band: the output as it is once published
    (``products.display``); a step before it, ``{}`` — over its own values, by :data:`RAMP`."""
    from .products import display

    return display.hints(product) if step is None else {}


def find(product, unit: dict, step: str | None = None) -> Preview:
    """The preview of ``unit`` up to ``step``, as the bucket has it."""
    return read(Preview(preview_key(product, unit, step), product.organisation.slug))


def states(product, unit: dict, steps) -> dict[str, str]:
    """For each of ``steps`` (``None``: the output), whether its preview of ``unit`` is made,
    being made, failed or missing: what may be moved to without computing anything. A step that cannot be
    previewed — it, or one before it, calls a process no longer installed — has none: the others still have."""
    found = {}
    for step in steps:
        try:
            found[step] = find(product, unit, step).state
        except (workflow.UnknownProcess, ValueError):
            found[step] = MISSING
    return found


def read(preview: Preview) -> Preview:
    """``preview``, as the bucket has it."""
    facts = _read_facts(preview)
    if facts is None or facts.get("state") != DONE:
        facts = _refused_failure(preview, facts) or facts
    if facts is None:
        return Preview(preview.key, preview.organisation_slug)
    state = facts.get("state", MISSING)
    if state == RUNNING and _given_up(facts):
        state = MISSING
    return Preview(preview.key, preview.organisation_slug, state, facts)


def _given_up(facts: dict) -> bool:
    started = facts.get("started_at")
    if not started:
        return True
    from datetime import datetime

    return timezone.now() - datetime.fromisoformat(started) > GIVEN_UP_AFTER


def request(product, unit: dict, step: str | None = None) -> Preview:
    """The preview of ``unit`` up to ``step``: the one already made, or one sent to be made — failed at once,
    saying why, where the queue or storage refuses it."""
    from .products import edited
    from .tasks import preview_task

    found = find(product, unit, step)
    if found.state in (DONE, RUNNING):
        return found
    target = edited(product)
    catalog = written_to(target)
    asked = {
        "organisation_id": target.organisation_id,
        "graph": preview_graph(target.graph, step),
        "parameters": _parameters(target, unit),
        "key": found.key,
        "width": max_width(),
        "display": drawn_as(target, step),
        "catalog_id": catalog.pk if catalog is not None else None,
    }
    facts = {"state": RUNNING, "started_at": timezone.now().isoformat(), "step": step or ""}
    try:
        # Said first, or the task could be done before it is.
        _write(found.facts_path, json.dumps(facts).encode())
        preview_task.delay(**asked)
    except Exception as e:
        logger.exception("Preview %s could not be sent to be computed", found.key)
        why = _("It could not be sent to be computed: %(error)s") % {"error": str(e) or type(e).__name__}
        facts = _record_failure(found, why)
    return Preview(found.key, found.organisation_slug, facts["state"], facts)


def _parameters(product, unit) -> dict:
    from .products import unit_parameters

    return unit_parameters(product, unit)


# ---- making one ---------------------------------------------------------------------


def make(
    *,
    organisation,
    graph: dict,
    parameters: dict,
    key: str,
    width: int,
    display: dict | None = None,
    catalog=None,
) -> dict:
    """Compute ``graph`` and write its preview under ``key``: what the preview task does.

    Nothing the engine writes is written: no Item, no lineage, no run. ``display`` is how it is coloured,
    by band (:func:`drawn_as`); ``catalog`` the one the product writes to, whose boundary its areas are
    clipped to as published ones are.
    """
    from georiva.core import values

    from .products.engine_adapter import boundary_shape, clip_box, clipped_as
    from .workflows.areas import Areas

    preview = Preview(key, organisation.slug)
    try:
        widths_read = []
        near = clip_box(catalog) if catalog is not None else None
        with values.session() as reading:
            result = workflow.run_graph(
                graph,
                organisation=organisation,
                session=reading,
                parameters=parameters,
                max_width=width,
                boundary=boundary_shape(catalog) if catalog is not None else None,
                widths_read=widths_read,
                near=near,
            )
        if isinstance(result, Areas) and catalog is not None:
            result = clipped_as(catalog, result)
        facts, picture = draw(_own_period(result, parameters), display, near)
        areas = _areas_document(result)
        facts.update(_read_width(widths_read, width))
        if facts.get("min") is None:
            facts["empty_why"] = why_empty(organisation, graph, parameters)
        # Kept before it is called done: storage refusing either is a failure to say, too.
        _write(preview.image_path, picture)
        if areas is not None:
            _write(preview.areas_path, areas)
            facts["has_areas"] = True
        facts.update(state=DONE, computed_at=timezone.now().isoformat())
        _write(preview.facts_path, json.dumps(facts).encode())
    except Exception as e:  # a preview's failure is said on its page, not raised
        logger.info("Preview %s failed: %s", key, e)
        why = ""
        try:
            why = why_empty(organisation, graph, parameters)
        except Exception:  # noqa: BLE001 — the failure itself is what is said
            why = ""
        facts = _record_failure(preview, str(e) or type(e).__name__, empty_why=why)
    return facts


def _own_period(result, parameters: dict):
    """``result`` at the period a unit run per arrival makes, as the engine writes it: a lookback window's
    earlier periods are what the unit reads, not what it shows. Any other result as it is."""
    from .products.constants import PERIOD, PERIOD_INSTANT
    from .products.engine_adapter import _at

    period = parameters.get(PERIOD)
    if not period or "t" not in getattr(result, "dims", ()):
        return result
    try:
        if isinstance(period, list | tuple):
            # A lookback window, up to the unit's own instant (``products.unit_parameters``).
            period = (load._instant(period[-1]) - PERIOD_INSTANT).isoformat()
        return _at(result, period)
    except ValueError:
        return result


def _areas_document(result) -> bytes | None:
    """``result``'s areas as the GeoJSON the preview's map draws over its field; ``None`` for a field."""
    from .workflows.areas import Areas

    if not isinstance(result, Areas):
        return None
    return json.dumps(result.feature_collection()).encode()


def _span(extent) -> str:
    """A load's time extent ``[start, end)`` as the days it covers, or ""."""
    if not isinstance(extent, list | tuple) or len(extent) != 2 or not all(extent):
        return ""
    start, end = (load._instant(v) for v in extent)
    last = end - timedelta(seconds=1)
    return f"from {start:%Y-%m-%d} to {last:%Y-%m-%d}"


def _argument(node: dict, name: str, parameters: dict):
    value = node.get("arguments", {}).get(name)
    if refs.is_parameter_ref(value):
        return parameters.get(value["from_parameter"])
    return value


def why_empty(organisation, graph: dict, parameters: dict) -> str:
    """Why a preview holds no value, in words, where it can be told: a dataset read holds nothing in the
    time it is read for, or a calendar normal has fewer of its slot's periods than its fewest; else ""."""
    from georiva.geoprocessing import slots

    from .products.constants import SLOT_PROCESSES

    loads = workflow.load_nodes(graph, parameters)
    read = {}
    for node_id, arguments in loads.items():
        try:
            collection = load.find_collection(organisation, arguments["id"])
            variable = load.find_variable(collection, arguments.get("bands"))
        except (load.CollectionNotFound, ValueError):
            continue
        pairs = load.load_inputs(
            collection, variable, arguments.get("temporal_extent"), arguments.get("reference_time")
        )
        if not pairs:
            span = _span(arguments.get("temporal_extent"))
            return f"{collection.name} holds nothing {span}".strip() + "."
        read[node_id] = pairs
    for node in workflow.nodes(graph).values():
        if node.get("process_id") not in SLOT_PROCESSES:
            continue
        slot, fewest = _argument(node, "slot", parameters), _argument(node, "min_count", parameters)
        source = refs.nodes_read({"data": node.get("arguments", {}).get("data")})
        pairs = next((read[n] for n in source if n in read), None)
        if not slots.is_slot(slot) or not isinstance(fewest, int) or pairs is None:
            continue
        resolution, index = slots.parse(slot)
        found = sum(1 for item, _asset in pairs if slots.index(item.time, resolution) == index)
        if found < fewest:
            return (
                f"{slots.label(slot)} has {found} periods in the time read, fewer than the fewest a normal "
                f"needs ({fewest}): every cell is left without a value."
            )
    return ""


def _read_width(widths_read: list, width: int) -> dict:
    """How wide the widest field read was — the grid its values are on, whatever its Item says — and
    whether the preview read it narrower."""
    widest = max(widths_read, default=0)
    return {"full_width": widest, "max_width": width, "reduced": widest > width}


#: The dimension a result of several fields holds them along.
BANDS = "bands"


def draw(result, display: dict | None = None, within: tuple | None = None) -> tuple[dict, bytes]:
    """``result`` as a picture over Web Mercator, and what to say beside it. Areas are shown
    by the field they were drawn on, with what they hold per level.

    It is coloured as ``display`` says for the field shown (``products.display.stops``), as the output is
    once published; else by :data:`RAMP` over its own values.

    ``within`` is the box the output is cut to: only what is in it is drawn, and the values said are its own. Areas
    say theirs."""
    from .workflows.areas import Areas

    if isinstance(result, Areas):
        facts, picture = draw(result.source, within=result.within or within)
        facts["areas"] = result.summary()
        return facts, picture
    times = None
    if "t" in result.dims:
        # A step before the time is reduced: the last of its times is shown.
        times = int(result.sizes["t"])
        result = result.isel(t=-1)
    bands = None
    band = ""
    if BANDS in result.dims:
        # Several fields (a fitted distribution's parameters): the first is shown, in its own unit.
        bands = [str(band) for band in result[BANDS].values]
        band = bands[0]
        units = (result.attrs.get("band_units") or {}).get(band, "")
        result = result.isel({BANDS: 0}, drop=True).assign_attrs(units=units)
    if set(result.dims) != {"y", "x"}:
        raise ValueError(f"A preview draws one field (y, x), not {tuple(result.dims)}")
    result = result.transpose("y", "x")
    data = np.asarray(result.values, dtype="float32")
    y = np.asarray(result["y"].values, dtype="float64")
    x = np.asarray(result["x"].values, dtype="float64")
    if len(y) > 1 and y[0] < y[-1]:
        data, y = data[::-1], y[::-1]
    if within is not None:
        west, south, east, north = within
        rows, columns = _cells_touching(y, south, north), _cells_touching(x, west, east)
        # A field of one row or column has no spacing to be placed by.
        if rows.sum() > 1 and columns.sum() > 1:
            data, y, x = data[np.ix_(rows, columns)], y[rows], x[columns]
    inside = np.abs(y) <= MERCATOR_LIMIT - _spacing(y)
    data, y = data[inside], y[inside]
    if not len(y):
        raise ValueError("The result lies outside what a web map shows")

    finite = data[np.isfinite(data)]
    low = float(finite.min()) if finite.size else None
    high = float(finite.max()) if finite.size else None
    ramp, drawn = _ramp((display or {}).get(band, {}), data, low, high)
    picture, corners = _picture(data, y, x, result.attrs.get("crs", "EPSG:4326"), *drawn, ramp)
    facts = {
        "min": low,
        "max": high,
        "drawn": list(drawn),
        "unit": result.attrs.get("units") or "",
        "width": int(data.shape[1]),
        "height": int(data.shape[0]),
        "corners": corners,
        "ramp": [[stop, "#{:02x}{:02x}{:02x}".format(*colour)] for stop, colour in ramp],
    }
    if times is not None:
        facts["times"] = times
    if bands is not None:
        facts["bands"] = bands
        labels = result.attrs.get("band_labels") or {}
        facts["band_labels"] = [str(labels.get(band, band)) for band in bands]
    return facts, picture


def _ramp(hint: dict, data, low, high) -> tuple[list, tuple]:
    """The colours a field is drawn by, ``[(position, (r, g, b)), …]`` from 0 to 1, and the values its ends
    stand for: ``hint``'s stops, else :data:`RAMP` over ``low`` to ``high``."""
    from .products.display import stops

    drawn = stops(hint, data) if hint else None
    if not drawn or not drawn[0][0] < drawn[-1][0]:
        return RAMP, (low, high)
    first, last = drawn[0][0], drawn[-1][0]
    ramp = [((value - first) / (last - first), _rgb(colour)) for value, colour in drawn]
    return ramp, (first, last)


def _rgb(colour: str) -> tuple[int, int, int]:
    """``#rrggbb`` (or ``#rgb``) as red, green and blue."""
    digits = colour.lstrip("#")
    if len(digits) == 3:
        digits = "".join(c * 2 for c in digits)
    return tuple(int(digits[i : i + 2], 16) for i in (0, 2, 4))


def _cells_touching(coords, low: float, high: float) -> np.ndarray:
    """Which cells, by their centres, reach into ``low`` to ``high``."""
    half = _spacing(coords)
    return (coords + half > low) & (coords - half < high)


def _spacing(coords) -> float:
    return float(abs(coords[1] - coords[0])) / 2 if len(coords) > 1 else 0.0


def _picture(data, y, x, crs, low, high, ramp=RAMP) -> tuple[bytes, list]:
    """A PNG of ``data`` in Web Mercator and its corners, lon/lat, as MapLibre takes them."""
    from PIL import Image
    from rasterio.transform import array_bounds, from_bounds
    from rasterio.warp import Resampling, calculate_default_transform, reproject, transform_bounds

    height, width = data.shape
    dy, dx = 2 * _spacing(y), 2 * _spacing(x)
    west, east = float(x.min() - dx / 2), float(x.max() + dx / 2)
    south, north = float(y.min() - dy / 2), float(y.max() + dy / 2)
    source = from_bounds(west, south, east, north, width, height)
    target, out_width, out_height = calculate_default_transform(
        crs, "EPSG:3857", width, height, west, south, east, north
    )
    mercator = np.full((out_height, out_width), np.nan, dtype="float32")
    reproject(
        data,
        mercator,
        src_transform=source,
        src_crs=crs,
        dst_transform=target,
        dst_crs="EPSG:3857",
        src_nodata=np.nan,
        dst_nodata=np.nan,
        resampling=Resampling.nearest,
    )
    m_west, m_south, m_east, m_north = array_bounds(out_height, out_width, target)
    lon_west, lat_south, lon_east, lat_north = transform_bounds(
        "EPSG:3857", "EPSG:4326", m_west, m_south, m_east, m_north
    )
    corners = [[lon_west, lat_north], [lon_east, lat_north], [lon_east, lat_south], [lon_west, lat_south]]

    buffer = io.BytesIO()
    Image.fromarray(colour(mercator, low, high, ramp), "RGBA").save(buffer, "PNG")
    return buffer.getvalue(), corners


def colour(data, low, high, ramp=RAMP) -> np.ndarray:
    """RGBA of ``data`` over ``ramp`` (:data:`RAMP`) from ``low`` to ``high``; a missing cell is clear."""
    rgba = np.zeros((*data.shape, 4), dtype="uint8")
    valid = np.isfinite(data)
    if low is None or not valid.any():
        return rgba
    span = (high - low) or 1.0
    scaled = np.clip((np.where(valid, data, low) - low) / span, 0.0, 1.0)
    stops = [stop for stop, _ in ramp]
    for channel in range(3):
        rgba[..., channel] = np.interp(scaled, stops, [c[channel] for _, c in ramp]).astype("uint8")
    rgba[..., 3] = np.where(valid, 230, 0)
    return rgba
