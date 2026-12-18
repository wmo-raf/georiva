"""How a product's output is drawn when its Variable is first made (ADR 0066 §14).

An output Variable starts drawable: its template's ``display["styles"]`` for its band
(``""`` for a result of one field), else what its result's process says
(``ProcessEntry.display``) — SPI from dry browns to wet blues over ±3. A hint is fixed
stops (``{"stops": [[value, colour], …]}``) or colours laid over the first field written
(``{"colours": […]}``). With no hint, the Variable's range is still the first field's,
so its grey ramp shows something. Only a Variable just made is given one: whatever is
set on its Styling page afterwards is the operator's.
"""

from __future__ import annotations

import numpy as np

#: The share of a first field's values left out at each end of the range laid over it.
TAIL_PERCENT = 2


def hint(product, band: str | None = None) -> dict:
    """How ``product``'s output (or its ``band``) is drawn by default: its template's, else its result's
    process's; empty when neither says."""
    from ..workflows.templates import template_catalogue
    from .create import _result_process

    key = band or ""
    template = template_catalogue.get(product.template) if product.template else None
    styles = (template.display.get("styles") or {}) if template is not None else {}
    if key in styles:
        return dict(styles[key])
    entry = _result_process(product.graph)
    return dict(entry.display.get(key) or {}) if entry is not None else {}


def first_range(array) -> tuple[float, float] | None:
    """A range for the values of ``array``, the first field written: its 2nd to 98th percentiles, to two
    significant figures; ``None`` when it holds no value."""
    values = np.asarray(array, dtype="float64")
    values = values[np.isfinite(values)]
    if not values.size:
        return None
    low, high = (float(v) for v in np.percentile(values, [TAIL_PERCENT, 100 - TAIL_PERCENT]))
    low, high = _round(low), _round(high)
    if not low < high:
        spread = abs(low) or 1.0
        low, high = low - spread / 2, high + spread / 2
    return low, high


def _round(value: float) -> float:
    return float(f"{value:.2g}") if value else 0.0


def seed(variable, hint: dict, array=None) -> None:
    """Give ``variable``, just made, its range and a default style from ``hint`` and the first field
    written, ``array``. Nothing is written for a Variable with a style already."""
    from georiva.core.models import VariableStyle

    if variable.styles.exists():
        return
    stops = [[float(value), str(colour)] for value, colour in hint.get("stops") or []]
    colours = list(hint.get("colours") or [])
    span = first_range(array) if array is not None else None
    if not stops and colours and span is not None:
        low, high = span
        step = (high - low) / max(len(colours) - 1, 1)
        stops = [[low + i * step, colour] for i, colour in enumerate(colours)]
    if stops:
        span = (stops[0][0], stops[-1][0])
    if span is None:
        return
    variable.set_served_range(*span)
    variable.save(update_fields=["value_min", "value_max", "scale", "offset", "modified"])
    if stops:
        VariableStyle.objects.create(
            variable=variable,
            name="Default",
            slug="default",
            is_default=True,
            stops=variable.stored_stops([{"value": value, "color": colour} for value, colour in stops]),
        )
