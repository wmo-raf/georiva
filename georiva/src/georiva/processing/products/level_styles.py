"""How each level of a product's areas is shown: its colour, and a name for it (ADR 0066 §20, ADR 0067).

Kept in ``DerivedProduct.level_styles``, ``{"50": {"color": "#f97316", "name": "Heavy rain"}}``, beside the
product's arguments and never in them: they are not in its digest, so changing one shows at once, over the areas
already made, and makes nothing again. No page reads them out of the GeoJSON, which has none.

A level nobody styled is drawn in the shade of its place among the levels (:data:`SHADES`).
"""

from __future__ import annotations

import re

#: Mildest to most severe. ``visualization/static/js/shapes.js`` has them too, for areas no product tells of.
SHADES = ("#fde68a", "#fbbf24", "#f97316", "#dc2626", "#991b1b", "#4c0519")

COLOR = re.compile(r"#[0-9a-fA-F]{6}")
NAME_LENGTH = 60


def key(level) -> str:
    """How a level is written as a key: 50 and 50.0 are one level."""
    number = float(level)
    return str(int(number)) if number.is_integer() else repr(number)


def by_severity(levels, direction: str = "above") -> list:
    """``levels`` mildest first: upwards for areas above them, downwards for areas below."""
    return sorted(levels, reverse=direction == "below")


def shown(styles: dict | None, levels) -> list[dict]:
    """``levels`` in their order, each ``{"level", "color", "name"}``: its own, or its place's shade and no name."""
    found = []
    for i, level in enumerate(levels or []):
        style = (styles or {}).get(key(level)) or {}
        color = style.get("color") or SHADES[min(i, len(SHADES) - 1)]
        found.append({"level": level, "color": color, "name": style.get("name") or ""})
    return found


def chosen(styles: dict | None) -> list[dict]:
    """What was chosen, for a page that draws the levels itself: ``[{"level", "color", "name"}]``."""
    return [{"level": float(level), **style} for level, style in (styles or {}).items()]


def of_collection(collection) -> dict:
    """The styles of the product writing ``collection``; empty when none does (its product was deleted)."""
    from ..models import DerivedProduct

    product = DerivedProduct.for_origin(collection.derived_by)
    return (product.level_styles or {}) if product is not None else {}


def save(product, styles: dict) -> None:
    """Show ``product``'s levels as ``styles`` says, from now on; a level it does not name keeps its own, as a
    live level does while its draft has another in its place."""
    from django.db import transaction

    from .drafts import lock

    with transaction.atomic():
        lock(product)
        product.level_styles = {**(product.level_styles or {}), **styles}
        product.save(update_fields=["level_styles", "modified"])
