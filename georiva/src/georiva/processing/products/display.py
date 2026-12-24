"""How a product's output is drawn when its Variable is first made (ADR 0066 §14).

An output Variable starts drawable: its template's ``display["styles"]`` for its band
(``""`` for a result of one field), else what its result's process says
(``ProcessEntry.display``) — SPI from dry browns to wet blues over ±3. A hint is fixed
stops (``{"stops": [[value, colour], …]}``), colours laid over the first field written
(``{"colours": […]}``), or colours laid evenly about zero over the first field's widest side
(``{"diverging": […]}``: an anomaly, a trend), on a diverging scale. With no hint, the
Variable's range is still the first field's, so its grey ramp shows something. Only a
Variable just made is given one: whatever is set on its Styling page afterwards is the
operator's. A preview of the output is drawn by
the same hint (``previews.draw``), so it looks as the output will once published.
"""

from __future__ import annotations

import math

import numpy as np

#: The share of a first field's values left out at each end of the range laid over it.
TAIL_PERCENT = 2

#: Two values this near each other, for their size, are one: what storing them in 32 bits may tell apart.
SAME = 1e-6


def hints(product) -> dict[str, dict]:
    """How each of ``product``'s outputs is drawn by default, by band (``""`` for a result of one field):
    its template's, else its result's process's. A band neither says anything about is left out.

    A hint may say how an amount is drawn instead (``{"amounts": {…}}``): taken when the output is a total —
    an anomaly of rain drawn drier to wetter, where one of temperature is drawn colder to warmer."""
    from ..workflows.templates import template_catalogue
    from . import create

    entry = create._result_process(product.graph)
    found = {str(key): dict(value) for key, value in (entry.display if entry is not None else {}).items()}
    template = template_catalogue.get(product.template) if product.template else None
    styles = (template.display.get("styles") or {}) if template is not None else {}
    found.update({str(key): dict(value) for key, value in styles.items()})
    if any(AMOUNTS in value for value in found.values()):
        amount = create.output_statistic(product).statistic == "sum"
        found = {
            key: dict(value[AMOUNTS]) if amount and AMOUNTS in value else _without_amounts(value)
            for key, value in found.items()
        }
    return found


#: The key of a hint's other hint, for an output that is an amount.
AMOUNTS = "amounts"


def _without_amounts(hint: dict) -> dict:
    return {key: value for key, value in hint.items() if key != AMOUNTS}


def hint(product, band: str | None = None) -> dict:
    """How ``product``'s output (or its ``band``) is drawn by default: its template's, else its result's
    process's; empty when neither says."""
    return hints(product).get(band or "", {})


def stops(hint: dict, array=None) -> list[list] | None:
    """The stops ``hint`` draws with, ``[[value, colour], …]``: its fixed ones, or its colours laid evenly
    over :func:`first_range` of ``array`` — about zero, for colours ``diverging``. ``None`` when it says
    none of these, or lays colours over no value."""
    fixed = [[float(value), str(colour)] for value, colour in hint.get("stops") or []]
    if fixed:
        return fixed
    diverging = list(hint.get("diverging") or [])
    colours = diverging or list(hint.get("colours") or [])
    span = first_range(array) if colours and array is not None else None
    if span is None:
        return None
    low, high = span
    if diverging:
        # Its middle colour at zero exactly, each side as wide as the field's wider one.
        widest, last = max(abs(low), abs(high)), max(len(colours) - 1, 1)
        return [[widest * (2 * i - last) / last, str(colour)] for i, colour in enumerate(colours)]
    step = (high - low) / max(len(colours) - 1, 1)
    return [[low + i * step, str(colour)] for i, colour in enumerate(colours)]


def first_range(array) -> tuple[float, float] | None:
    """A range for the values of ``array``, the first field written: its 2nd to 98th percentiles, rounded
    outwards to two significant figures of what lies between them (1004 to 1021, not 1000 to 1000); one
    value everywhere, half of it either side. ``None`` when it holds no value."""
    values = np.asarray(array, dtype="float64")
    values = values[np.isfinite(values)]
    if not values.size:
        return None
    low, high = (float(v) for v in np.percentile(values, [TAIL_PERCENT, 100 - TAIL_PERCENT]))
    spread = high - low
    if spread <= abs(low) * SAME:
        about = float(f"{low:.2g}")
        spread = abs(about) or 1.0
        return about - spread / 2, about + spread / 2
    digits = 1 - math.floor(math.log10(spread))
    return _outwards(low, digits, math.floor), _outwards(high, digits, math.ceil)


def _outwards(value: float, digits: int, to) -> float:
    """``value`` rounded ``to`` (down or up) to ``digits`` decimals, or tens, hundreds… for a negative; one
    already so round but for a floating-point error stays."""
    return round(to(round(value * 10.0**digits, 6)) / 10.0**digits, max(digits, 0))


def seed(variable, hint: dict, array=None) -> None:
    """Give ``variable``, just made, its range and a default style from ``hint`` and the first field
    written, ``array``. Nothing is written for a Variable with a style already."""
    from georiva.core.models import VariableStyle

    if variable.styles.exists():
        return
    drawn = stops(hint, array)
    span = (drawn[0][0], drawn[-1][0]) if drawn else (first_range(array) if array is not None else None)
    if span is None:
        return
    variable.set_served_range(*span)
    fields = ["value_min", "value_max", "scale", "offset", "modified"]
    if hint.get("diverging"):
        variable.scale_type = type(variable).ScaleType.DIVERGING
        fields.append("scale_type")
    variable.save(update_fields=fields)
    if drawn:
        VariableStyle.objects.create(
            variable=variable,
            name="Default",
            slug="default",
            is_default=True,
            stops=variable.stored_stops([{"value": value, "color": colour} for value, colour in drawn]),
        )
