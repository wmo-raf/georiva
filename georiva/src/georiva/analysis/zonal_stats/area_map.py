"""
What an area map shows and in which colours (#991).

Decided here, once, for every page that draws one: the page is given the
statistic, its stops in the served unit and its legend, and draws them.

- **Mean, min and max** take the area map's own fixed style (#992), or else the
  Variable's default style, so a colour means the same amount on every date;
  grey over the Variable's range without either.
- **Sum** grows with the number of cells in an area, so no fixed range suits
  every level. Its colours are stretched from the lowest to the highest sum of
  the map being drawn: the ramp and direction chosen for it, or else the default
  style's if it was made from one, else grey.

An area without a value is the page's to leave out: the tiles carry no
property for it.
"""

from __future__ import annotations

from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from typing import TYPE_CHECKING

from django.db.models import Max, Min
from django.utils.translation import gettext as _

from georiva.core.machine_plane.colour_table import TRANSPARENT, rgba, style_stops
from georiva.core.machine_plane.legend import even_legend, legend
from georiva.core.models import OutOfRange, Variable, VariableStyle
from georiva.core.models.visualization import hex_to_rgba_list, ramp_stops_over

if TYPE_CHECKING:
    from georiva.core.models import AreaStyle, Asset, ColorRamp

Statistic = Variable.AreaStatistic


def area_map(asset: Asset, level: int, statistic: str, own: AreaStyle | None) -> dict:
    """The statistic, stops and legend ``asset``'s area map at ``level`` is drawn
    with, once its rows are there: ``statistic`` under the area style ``own``,
    each saved or not (#993). No stops and no legend when a sum has no value to
    be stretched over."""
    sums = value_range(asset, Statistic.SUM, [level]) if statistic == Statistic.SUM else (None, None)
    return coloured(asset.variable, statistic, own, sums)


def coloured(variable, statistic: str, own: AreaStyle | None, sums: tuple = (None, None)) -> dict:
    """What ``statistic`` of ``variable`` is drawn with when ``own`` is the area
    map's own style, saved or not; ``None`` is no style of its own. ``sums`` are
    the lowest and highest of the map being drawn (:func:`value_range`), which only
    a sum needs."""
    if statistic == Statistic.SUM:
        stops = _stretched_stops(*_sum_ramp(variable, own), *sums)
        # No value lies beyond the stops, so neither end gets an arrow.
        ends = {"under": OutOfRange.TRANSPARENT, "over": OutOfRange.TRANSPARENT}
        drawn = even_legend(stops, **ends) if stops else None
        note = _("This scale is for this map only.")
    else:
        stops, drawn = _fixed(variable, own)
        note = ""
    return {
        "statistic": statistic,
        "statistic_label": str(Statistic(statistic).label),
        "unit": variable.units,
        "stops": stops,
        "legend": drawn and {"title": _title(statistic, variable.name), "note": note, **drawn},
    }


def _title(statistic: str, name: str) -> str:
    # Mid-sentence, so "Precipitation" loses its capital; "CAPE" and "U wind" keep theirs.
    if name[1:2].islower():
        name = name[0].lower() + name[1:]
    titles = {
        Statistic.MEAN: _("Mean %(variable)s by area"),
        Statistic.MIN: _("Minimum %(variable)s by area"),
        Statistic.MAX: _("Maximum %(variable)s by area"),
        Statistic.SUM: _("Sum of grid cells, %(variable)s by area"),
    }
    return titles[statistic] % {"variable": name}


def _fixed(variable, own: AreaStyle | None) -> tuple[list, dict]:
    """The fixed stops, served, and their legend: ``own``'s, else the default
    style's, else grey, even over the Variable's range."""
    is_own = own is not None and own.is_fixed
    style = own if is_own else variable.default_style
    source = style_stops(style)
    if not source:
        stops = _grey(*variable.served_range)
        return stops, even_legend(stops)
    stops = [[value, rgba(colour)] for value, colour in variable.served_palette(source)]
    # Its own style has a range of its own, so the Variable's range and curve say nothing of it.
    drawn = even_legend(stops, under=style.under, over=style.over) if is_own else legend(variable, style)
    # What the style leaves undrawn beyond its stops is undrawn here too (#788).
    # A value on the first stop itself goes with those below it, as on the raster
    # over a range starting there: 0 mm is undrawn under a style starting at 0.
    if style.under == OutOfRange.TRANSPARENT:
        stops.insert(0, [stops[0][0], list(TRANSPARENT)])
    if style.over == OutOfRange.TRANSPARENT:
        stops.append([stops[-1][0], list(TRANSPARENT)])
    return stops, drawn


def value_range(asset: Asset, statistic: str, levels: list[int]) -> tuple[float | None, float | None]:
    """The lowest and highest ``statistic`` of ``asset``'s areas at ``levels``, in
    the served unit; ``None`` twice when no area has a value."""
    from .models import BoundaryZonalStats

    found = BoundaryZonalStats.objects.filter(
        time=asset.item.time, item=asset.item, variable=asset.variable, boundary__level__in=levels
    ).aggregate(lowest=Min(statistic), highest=Max(statistic))
    # A sum is only offered where the conversion is a scale alone, so it converts
    # as a value does; the rounding also keeps float dust from being stretched.
    return asset.variable.served(found["lowest"]), asset.variable.served(found["highest"])


def rounded_range(low: float, high: float) -> tuple[float, float]:
    """``low`` and ``high`` as numbers to read and edit: three significant digits,
    or as many more as a range narrow beside its values needs. Rounded outwards,
    so nothing between them falls outside."""
    tail = _last_digit(high - low)
    return _rounded(low, tail, ROUND_FLOOR), _rounded(high, tail, ROUND_CEILING)


def _last_digit(value: float) -> int:
    """The power of ten of ``value``'s third significant digit."""
    return Decimal(str(value)).adjusted() - 2


def _rounded(value: float, tail: int, rounding: str) -> float:
    if value:
        tail = min(tail, _last_digit(value))
    return float(Decimal(str(value)).quantize(Decimal(1).scaleb(tail), rounding=rounding))


def _sum_ramp(variable, own: AreaStyle | None) -> tuple[ColorRamp | None, bool]:
    """The ramp a sum is drawn with and whether it runs the other way: the one
    chosen for it, else the default style's if it was made from one."""
    if own is not None and own.sum_ramp is not None:
        return own.sum_ramp, own.sum_reverse
    style = variable.default_style
    if style is not None and style.origin == VariableStyle.Origin.RAMP:
        return style.ramp, style.reverse
    return None, False


def _stretched_stops(ramp: ColorRamp | None, reverse: bool, lowest: float | None, highest: float | None) -> list:
    """``ramp``, or grey, laid evenly from ``lowest`` to ``highest``; one stop
    when they are the same."""
    if lowest is None:
        return []
    stops = []
    if ramp is not None:
        stops = [
            [stop["value"], rgba(hex_to_rgba_list(stop["color"]))]
            for stop in ramp_stops_over(ramp, lowest, highest, reverse=reverse)
        ]
    if not stops:
        stops = _grey(lowest, highest)
    if lowest == highest:
        return stops[:1]
    # A ramp may place its first colour after its start, or its last before its end.
    if stops[0][0] > lowest:
        stops.insert(0, [lowest, stops[0][1]])
    if stops[-1][0] < highest:
        stops.append([highest, stops[-1][1]])
    return stops


def _grey(low: float, high: float) -> list:
    return [[value, rgba(colour)] for value, colour in Variable.grayscale_palette(low, high)]
