"""
What an area map shows and in which colours (#991).

Decided here, once, for every page that draws one: the page is given the
statistic, its stops in the served unit and its legend, and draws them.

- **Mean, min and max** take the Variable's default style, so a colour means
  the same amount on every date; grey over the Variable's range without one.
- **Sum** grows with the number of cells in an area, so no fixed range suits
  every level. Its colours are stretched from the lowest to the highest sum of
  the map being drawn: the default style's ramp, the way that style runs it, if
  it was made from one, else grey.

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
    from georiva.core.models import Asset

Statistic = Variable.AreaStatistic


def area_map(asset: Asset, level: int) -> dict:
    """The statistic, stops and legend ``asset``'s area map at ``level`` is drawn
    with, once its rows are there. No stops and no legend when a sum has no
    value to be stretched over."""
    variable = asset.variable
    statistic = variable.shown_area_statistic
    if statistic == Statistic.SUM:
        stops = _stretched_stops(variable.default_style, *_sum_range(asset, level))
        drawn = even_legend(stops, ends=OutOfRange.TRANSPARENT) if stops else None
        note = _("This scale is for this map only.")
    else:
        stops, drawn = _default_style(variable)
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


def _default_style(variable) -> tuple[list, dict]:
    """The default style's stops, served, and its legend; grey, even over the range, without one."""
    style = variable.default_style
    own = style_stops(style)
    if not own:
        stops = _grey(*variable.served_range)
        return stops, even_legend(stops)
    stops = [[value, rgba(colour)] for value, colour in variable.served_palette(own)]
    # What the style leaves undrawn beyond its stops is undrawn here too (#788).
    # A value on the first stop itself goes with those below it, as on the raster
    # over a range starting there: 0 mm is undrawn under a style starting at 0.
    if style.under == OutOfRange.TRANSPARENT:
        stops.insert(0, [stops[0][0], list(TRANSPARENT)])
    if style.over == OutOfRange.TRANSPARENT:
        stops.append([stops[-1][0], list(TRANSPARENT)])
    return stops, legend(variable, style)


def _sum_range(asset: Asset, level: int) -> tuple[float | None, float | None]:
    """The lowest and highest sum of the map, in the served unit."""
    from .models import BoundaryZonalStats

    sums = BoundaryZonalStats.objects.filter(
        time=asset.item.time, item=asset.item, variable=asset.variable, boundary__level=level
    ).aggregate(lowest=Min("sum"), highest=Max("sum"))
    # Only offered where the conversion is a scale alone, so a sum converts as a
    # value does; its rounding also keeps float dust from being stretched.
    return asset.variable.served(sums["lowest"]), asset.variable.served(sums["highest"])


def _stretched_stops(style: VariableStyle | None, lowest: float | None, highest: float | None) -> list:
    """``style``'s ramp, if it was made from one, or grey, laid evenly from
    ``lowest`` to ``highest``; one stop when they are the same."""
    if lowest is None:
        return []
    stops = []
    if style is not None and style.origin == VariableStyle.Origin.RAMP and style.ramp is not None:
        stops = [
            [stop["value"], rgba(hex_to_rgba_list(stop["color"]))]
            for stop in ramp_stops_over(style.ramp, lowest, highest, reverse=style.reverse)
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
