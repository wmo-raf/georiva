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


def area_map(asset: Asset, level: int) -> dict:
    """The statistic, stops and legend ``asset``'s area map at ``level`` is drawn
    with, once its rows are there. No stops and no legend when a sum has no
    value to be stretched over."""
    variable = asset.variable
    statistic = variable.shown_area_statistic
    sums = sum_range(asset, level) if statistic == Statistic.SUM else (None, None)
    return coloured(variable, statistic, variable.own_area_style, sums)


def coloured(variable, statistic: str, own: AreaStyle | None, sums: tuple = (None, None)) -> dict:
    """What ``statistic`` of ``variable`` is drawn with when ``own`` is the area
    map's own style, saved or not; ``None`` is no style of its own. ``sums`` are
    the lowest and highest of the map being drawn (:func:`sum_range`), which only
    a sum needs."""
    if statistic == Statistic.SUM:
        stops = _stretched_stops(*_sum_ramp(variable, own), *sums)
        drawn = even_legend(stops, ends=OutOfRange.TRANSPARENT) if stops else None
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
    # What the style leaves undrawn beyond its stops is undrawn here too (#788).
    # A value on the first stop itself goes with those below it, as on the raster
    # over a range starting there: 0 mm is undrawn under a style starting at 0.
    if style.under == OutOfRange.TRANSPARENT:
        stops.insert(0, [stops[0][0], list(TRANSPARENT)])
    if style.over == OutOfRange.TRANSPARENT:
        stops.append([stops[-1][0], list(TRANSPARENT)])
    return stops, legend(variable, style, evenly=is_own)


def sum_range(asset: Asset, level: int) -> tuple[float | None, float | None]:
    """The lowest and highest sum of the map, in the served unit."""
    from .models import BoundaryZonalStats

    sums = BoundaryZonalStats.objects.filter(
        time=asset.item.time, item=asset.item, variable=asset.variable, boundary__level=level
    ).aggregate(lowest=Min("sum"), highest=Max("sum"))
    # Only offered where the conversion is a scale alone, so a sum converts as a
    # value does; its rounding also keeps float dust from being stretched.
    return asset.variable.served(sums["lowest"]), asset.variable.served(sums["highest"])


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
