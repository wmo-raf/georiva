"""An output's summary in words (ADR 0066 §15), for every page that shows one.

The product page in the admin, its preview, and the public dataset pages say
what an output holds from the summary its ``ProductOutputPublished`` event
carries, without reading the output again.
"""

from __future__ import annotations

from django.utils.translation import gettext as _
from django.utils.translation import ngettext

from georiva.core.unit_utils import shown_unit
from georiva.processing.products import level_styles


def _number(value) -> str:
    return "—" if value is None else f"{value:,.3f}".rstrip("0").rstrip(".")


def _value(value) -> str:
    """A value read from a field, as a person reads it: two decimals at most, thousands separated."""
    return "—" if value is None else f"{value:,.2f}".rstrip("0").rstrip(".")


def _km2(value) -> str:
    """An area in km²: whole square kilometres, thousands separated; a tenth below ten."""
    if value is None:
        return "—"
    return f"{value:,.0f}" if value >= 10 else f"{value:.1f}".rstrip("0").rstrip(".")


def _level_label(level, direction: str, units: str, styles: dict | None) -> str:
    """``Above 50 mm``, or ``Heavy rain (above 50 mm)`` for a level its product names."""
    words = {"above": (_("Above"), _("above")), "below": (_("Below"), _("below"))}
    capital, small = words["above" if direction == "above" else "below"]
    value = f"{_value(level)} {units}".strip()
    name = ((styles or {}).get(level_styles.key(level)) or {}).get("name") if level is not None else ""
    return f"{name} ({small} {value})" if name else f"{capital} {value}"


def output_facts(summary: dict, styles: dict | None = None) -> tuple[list[tuple[str, str]], str]:
    """``(facts, empty)``: an output's summary (ADR 0066 §15) as ``(label, value)`` pairs in words, and,
    when it holds nothing — no cell with a value, or no area at any level — that, in words. Areas say, per
    level, how many, how large and the most extreme value inside: the highest above a level, the lowest
    below one. ``styles`` are its product's ``level_styles``, whose names are said."""
    summary = summary or {}
    if "levels" in summary:
        facts = []
        direction = summary.get("direction", "above")
        above = direction == "above"
        units = shown_unit(summary.get("units"))
        for level in summary.get("levels") or []:
            label = _level_label(level.get("level"), direction, units, styles)
            if level.get("empty"):
                facts.append((label, _("no area")))
                continue
            count = level.get("polygons", 0)
            value = ngettext("%(n)s area, %(km2)s km²", "%(n)s areas, %(km2)s km²", count) % {
                "n": count,
                "km2": _km2(level.get("area_km2")),
            }
            extreme = level.get("max") if above else level.get("min")
            if extreme is not None:
                inside = _("highest inside") if above else _("lowest inside")
                value = f"{value}, {inside} {_value(extreme)} {units}".strip()
            facts.append((label, value))
        return facts, _("It holds no areas: no place is beyond any level.") if summary.get("empty") else ""
    if not summary:
        return [], ""
    if not summary.get("valid_cells"):
        return [], _("It holds no values: no cell of it has one.")
    facts = [
        (_("Lowest"), _number(summary.get("min"))),
        (_("Highest"), _number(summary.get("max"))),
        (_("Mean"), _number(summary.get("mean"))),
        (_("Cells with a value"), f"{summary['valid_cells']:,}"),
    ]
    return facts, ""


def area_counts(summary: dict, styles: dict | None = None) -> list[tuple[str, str]]:
    """Areas' summary as ``(level, count)`` pairs, short enough for a card: ``("Above 10 mm", "119 areas")``.

    Nothing for a summary that is not of areas.
    """
    summary = summary or {}
    if "levels" not in summary:
        return []
    direction = summary.get("direction", "above")
    units = shown_unit(summary.get("units"))
    counts = []
    for level in summary.get("levels") or []:
        label = _level_label(level.get("level"), direction, units, styles)
        count = 0 if level.get("empty") else level.get("polygons", 0)
        said = ngettext("%(n)s area", "%(n)s areas", count) % {"n": count} if count else _("no area")
        counts.append((label, said))
    return counts


def area_counts_by_item(item_ids) -> dict[int, list[tuple[str, str]]]:
    """The :func:`area_counts` of each of ``item_ids`` a product published, by item id: its latest publication's.

    One query, for a page of cards. An Item no product published (an ingested one) is absent.
    """
    from georiva.processing.models import ProductOutputPublished

    latest = (
        ProductOutputPublished.objects.filter(produced_item_id__in=list(item_ids))
        .order_by("produced_item_id", "-occurred_at")
        .distinct("produced_item_id")
        .values_list("produced_item_id", "output_summary", "product__level_styles")
    )
    return {item_id: area_counts(summary, styles) for item_id, summary, styles in latest}
