"""A derived product's preview: one unit, up to any step, drawn on a map (ADR 0066 §25).

A preview runs the product as it would be published — its draft, if it has one —
for one unit, on ``georiva-processing``. It writes nothing the engine writes: no
Item, no lineage, no run. What it makes goes to the ``previews`` bucket, whose
objects expire a day after they are written:

- ``{org}/derived-products/{key}.json`` — its state (``running``, ``done`` or
  ``failed``) and, once done, what the map says beside it: the value range, the
  unit, where it lies, how wide it was read and whether that was reduced;
- ``{org}/derived-products/{key}.png`` — the field, coloured over its range and
  laid out in Web Mercator for MapLibre to place by its corners.

``key`` is the cache key: the digest of the graph up to the step and of those of
the product's arguments and variants it reads, the unit, the organisation and the
width read at. Asking again for the same is answered from the bucket, without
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
from django.utils import timezone

from .units import unit_hash
from .workflows import load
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


def max_width() -> int:
    return int(getattr(settings, "GEORIVA_PREVIEW_MAX_WIDTH", 512))


@dataclass
class Preview:
    """One preview, as the bucket holds it."""

    key: str
    organisation_slug: str
    state: str = MISSING
    #: What its ``.json`` says.
    facts: dict = field(default_factory=dict)

    @property
    def done(self) -> bool:
        return self.state == DONE

    @property
    def image_path(self) -> str:
        return image_path(self.organisation_slug, self.key)


def _path(organisation_slug: str, key: str, suffix: str) -> str:
    if not KEY.match(key):
        raise ValueError(f"Not a preview key: {key!r}")
    return f"{organisation_slug}/derived-products/{key}.{suffix}"


def image_path(organisation_slug: str, key: str) -> str:
    return _path(organisation_slug, key, "png")


def facts_path(organisation_slug: str, key: str) -> str:
    return _path(organisation_slug, key, "json")


def _bucket():
    from georiva.core.storage import storage

    return storage.previews


def _write(path: str, content: bytes) -> None:
    bucket = _bucket()
    if not bucket.is_s3 and bucket.exists(path):
        # A local bucket keeps a file it is given a second time under another name.
        bucket.delete(path)
    bucket.put(path, content)


def _read_facts(organisation_slug: str, key: str) -> dict | None:
    bucket = _bucket()
    path = facts_path(organisation_slug, key)
    if not bucket.exists(path):
        return None
    with bucket.open(path) as f:
        return json.loads(f.read())


def read_image(organisation_slug: str, key: str) -> bytes | None:
    """The preview's picture, or ``None`` when it is not (or no longer) there."""
    bucket = _bucket()
    path = image_path(organisation_slug, key)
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
    }
    return hashlib.sha256(workflow.canonical(payload).encode()).hexdigest()


def find(product, unit: dict, step: str | None = None) -> Preview:
    """The preview of ``unit`` up to ``step``, as the bucket has it."""
    return read(product.organisation.slug, preview_key(product, unit, step))


def states(product, unit: dict, steps) -> dict[str, str]:
    """For each of ``steps`` (``None``: the output), whether its preview of ``unit`` is made,
    being made, failed or missing: what may be moved to without computing anything."""
    return {step: find(product, unit, step).state for step in steps}


def read(organisation_slug: str, key: str) -> Preview:
    """The preview ``key`` of an organisation, as the bucket has it."""
    facts = _read_facts(organisation_slug, key)
    if facts is None:
        return Preview(key, organisation_slug)
    state = facts.get("state", MISSING)
    if state == RUNNING and _given_up(facts):
        state = MISSING
    return Preview(key, organisation_slug, state, facts)


def _given_up(facts: dict) -> bool:
    started = facts.get("started_at")
    if not started:
        return True
    from datetime import datetime

    return timezone.now() - datetime.fromisoformat(started) > GIVEN_UP_AFTER


def request(product, unit: dict, step: str | None = None) -> Preview:
    """The preview of ``unit`` up to ``step``: the one already made, or one sent to be made."""
    from .products import edited
    from .tasks import preview_task

    found = find(product, unit, step)
    if found.state in (DONE, RUNNING):
        return found
    target = edited(product)
    facts = {"state": RUNNING, "started_at": timezone.now().isoformat(), "step": step or ""}
    _write(facts_path(found.organisation_slug, found.key), json.dumps(facts).encode())
    preview_task.delay(
        organisation_id=target.organisation_id,
        graph=preview_graph(target.graph, step),
        parameters=_parameters(target, unit),
        key=found.key,
        width=max_width(),
    )
    return Preview(found.key, found.organisation_slug, RUNNING, facts)


def _parameters(product, unit) -> dict:
    from .products import unit_parameters

    return unit_parameters(product, unit)


# ---- making one ---------------------------------------------------------------------


def make(*, organisation, graph: dict, parameters: dict, key: str, width: int) -> dict:
    """Compute ``graph`` and write its preview under ``key``: what the preview task does.

    Nothing the engine writes is written: no Item, no lineage, no run.
    """
    from georiva.core import values

    slug = organisation.slug
    try:
        with values.session() as reading:
            result = workflow.run_graph(
                graph, organisation=organisation, session=reading, parameters=parameters, max_width=width
            )
        facts, picture = draw(result)
        facts.update(_read_width(organisation, graph, parameters, width))
    except Exception as e:  # a preview's failure is said on its page, not raised
        logger.info("Preview %s failed: %s", key, e)
        facts = {"state": FAILED, "error": str(e) or type(e).__name__}
    else:
        _write(image_path(slug, key), picture)
        facts["state"] = DONE
    facts["computed_at"] = timezone.now().isoformat()
    _write(facts_path(slug, key), json.dumps(facts).encode())
    return facts


def _read_width(organisation, graph: dict, parameters: dict, width: int) -> dict:
    """How wide the widest input is, and whether the preview read it narrower."""
    widest = 0
    for arguments in workflow.load_nodes(graph, parameters).values():
        collection = load.find_collection(organisation, arguments["id"])
        variable = load.find_variable(collection, arguments.get("bands"))
        pairs = load.load_inputs(
            collection, variable, arguments.get("temporal_extent"), arguments.get("reference_time")
        )
        if pairs:
            widest = max(widest, pairs[0][0].width or 0)
    return {"full_width": widest, "max_width": width, "reduced": widest > width}


#: The dimension a result of several fields holds them along.
BANDS = "bands"


def draw(result) -> tuple[dict, bytes]:
    """``result`` as a picture over Web Mercator, and what to say beside it. Areas are shown
    by the field they were drawn on, with what they hold per level."""
    from .workflows.areas import Areas

    if isinstance(result, Areas):
        facts, picture = draw(result.source)
        facts["areas"] = result.summary()
        return facts, picture
    times = None
    if "t" in result.dims:
        # A step before the time is reduced: the last of its times is shown.
        times = int(result.sizes["t"])
        result = result.isel(t=-1)
    bands = None
    if BANDS in result.dims:
        # Several fields (a fitted distribution's parameters): the first is shown, in its own unit.
        bands = [str(band) for band in result[BANDS].values]
        units = (result.attrs.get("band_units") or {}).get(bands[0], "")
        result = result.isel({BANDS: 0}, drop=True).assign_attrs(units=units)
    if set(result.dims) != {"y", "x"}:
        raise ValueError(f"A preview draws one field (y, x), not {tuple(result.dims)}")
    result = result.transpose("y", "x")
    data = np.asarray(result.values, dtype="float32")
    y = np.asarray(result["y"].values, dtype="float64")
    x = np.asarray(result["x"].values, dtype="float64")
    if len(y) > 1 and y[0] < y[-1]:
        data, y = data[::-1], y[::-1]
    inside = np.abs(y) <= MERCATOR_LIMIT - _spacing(y)
    data, y = data[inside], y[inside]
    if not len(y):
        raise ValueError("The result lies outside what a web map shows")

    finite = data[np.isfinite(data)]
    low = float(finite.min()) if finite.size else None
    high = float(finite.max()) if finite.size else None
    picture, corners = _picture(data, y, x, result.attrs.get("crs", "EPSG:4326"), low, high)
    facts = {
        "min": low,
        "max": high,
        "unit": result.attrs.get("units") or "",
        "width": int(data.shape[1]),
        "height": int(data.shape[0]),
        "corners": corners,
        "ramp": [[stop, "#{:02x}{:02x}{:02x}".format(*colour)] for stop, colour in RAMP],
    }
    if times is not None:
        facts["times"] = times
    if bands is not None:
        facts["bands"] = bands
    return facts, picture


def _spacing(coords) -> float:
    return float(abs(coords[1] - coords[0])) / 2 if len(coords) > 1 else 0.0


def _picture(data, y, x, crs, low, high) -> tuple[bytes, list]:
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
    Image.fromarray(colour(mercator, low, high), "RGBA").save(buffer, "PNG")
    return buffer.getvalue(), corners


def colour(data, low, high) -> np.ndarray:
    """RGBA of ``data`` over :data:`RAMP` from ``low`` to ``high``; a missing cell is clear."""
    rgba = np.zeros((*data.shape, 4), dtype="uint8")
    valid = np.isfinite(data)
    if low is None or not valid.any():
        return rgba
    span = (high - low) or 1.0
    scaled = np.clip((np.where(valid, data, low) - low) / span, 0.0, 1.0)
    stops = [stop for stop, _ in RAMP]
    for channel in range(3):
        rgba[..., channel] = np.interp(scaled, stops, [c[channel] for _, c in RAMP]).astype("uint8")
    rgba[..., 3] = np.where(valid, 230, 0)
    return rgba
