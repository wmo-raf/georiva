"""The events a product's outputs record: published, retracted."""

from __future__ import annotations

import numpy as np

from ..units import unit_hash
from .constants import GEOJSON


def raster_summary(assets) -> dict:
    """``min``, ``max``, ``mean`` and ``valid_cells`` of the output as written (after any clip)."""
    from georiva.core import values

    readable = [a for a in assets if values.readable(type(a).objects.filter(pk=a.pk)).exists()]
    if not readable:
        return {}
    data = values.field(readable[0]).data
    valid = np.isfinite(data)
    count = int(valid.sum())
    if not count:
        return {"min": None, "max": None, "mean": None, "valid_cells": 0}
    cells = data[valid].astype("float64")
    return {"min": float(cells.min()), "max": float(cells.max()), "mean": float(cells.mean()), "valid_cells": count}


def _snapshot(product, unit, item) -> dict:
    collection = item.collection
    slot = item.calendar_slot
    return {
        "product": product,
        "product_slug": product.slug,
        "product_name": product.name,
        "unit_hash": unit_hash(unit) if unit else "",
        "unit_key": unit or {},
        "collection": collection,
        "collection_slug": collection.slug,
        "catalog_slug": collection.catalog.slug,
        "produced_item_id": item.pk,
        "item_time": item.time,
        "item_baseline": slot[1] if slot else None,
    }


def areas_summary(assets) -> dict | None:
    """What a GeoJSON output holds, per level (ADR 0066 §15), as it was written; ``None`` for a raster output."""
    for asset in assets:
        if asset.format == GEOJSON:
            return dict((asset.extra_fields or {}).get("areas") or {})
    return None


def record_published(product, unit, item, assets):
    from georiva.events.recording import record

    from ..models import ProductOutputPublished

    summary = areas_summary(assets)
    if summary is None:
        summary = raster_summary(assets)
    return record(ProductOutputPublished, output_summary=summary, **_snapshot(product, unit, item))


def withdraw(product, unit, item) -> None:
    """Delete ``item``, an output of ``product``, and record that it was withdrawn. Its files follow on commit."""
    from georiva.core.models import Item

    record_retracted(product, unit, item)
    Item.objects.filter(pk=item.pk).delete_locked()


def record_retracted(product, unit, item):
    """Recorded with the summary the Item was last published with: what was withdrawn."""
    from georiva.events.recording import record

    from ..models import ProductOutputPublished, ProductOutputRetracted

    last = ProductOutputPublished.objects.filter(produced_item_id=item.pk).order_by("-occurred_at").first()
    snapshot = _snapshot(product, unit, item)
    if not unit and last is not None:
        snapshot.update(unit_hash=last.unit_hash, unit_key=last.unit_key)
    return record(ProductOutputRetracted, output_summary=last.output_summary if last else {}, **snapshot)
