"""The CRS a collection's rasters are in, asked of its Items (#1074).

Each Item records the CRS its rasters are in, and where they are in several, each Asset its own
(``core.grids``). ``Collection.crs`` is another thing: the CRS of the collection's
extent, longitude and latitude whatever the rasters are in. STAC, the dataset pages and the Collection page
ask here how a collection's data is projected. EDR's ``x-georiva.crs`` does not: it serves the extent's CRS.
"""

from __future__ import annotations

import re
from collections.abc import Iterable

from django.utils.translation import gettext_lazy as _

#: What a definition is called when its author gave it no name.
_NAMELESS = {"", "unknown", "unnamed", "undefined"}

#: What a page shows for an Item recording none: a Remote one whose Upstream states none, until its file is read.
NOT_STATED = _("Not stated")


def crs_of_collections(collection_pks: Iterable[int]) -> dict[int, list[str]]:
    """Each collection's distinct Item CRSs, as recorded: codes first, in order. One query, however many
    collections, and a second where an Item says none; a collection none of whose Items records one is not in
    the answer."""
    recorded = {pk: [crs for crs in several if crs] for pk, several in _recorded(collection_pks).items()}
    return {pk: several for pk, several in recorded.items() if several}


def _recorded(collection_pks: Iterable[int]) -> dict[int, list[str]]:
    """The same, with "" last where an Item, and its Assets, record none."""
    from georiva.core.models import Item

    found: dict[int, list[str]] = {}
    # The model's ordering by time is dropped: with it, every Item would be distinct.
    rows = Item.objects.filter(collection__in=set(collection_pks)).order_by()
    for pk, crs in rows.values_list("collection_id", "crs").distinct():
        found.setdefault(pk, []).append(crs)
    # An Item says none where nobody has said, or where its Assets are in several: then they say.
    unsaid = [pk for pk, several in found.items() if "" in several]
    if unsaid:
        rows = Item.objects.filter(collection__in=unsaid, crs="").order_by()
        for pk in unsaid:
            found[pk].remove("")
        for pk, crs in rows.values_list("collection_id", "assets__crs").distinct():
            if (crs or "") not in found[pk]:
                found[pk].append(crs or "")
    for several in found.values():
        several.sort(key=lambda crs: (not crs, epsg(crs) is None, epsg(crs) or 0, crs))
    return found


def labels_of_collection(collection) -> list[str]:
    """The names a page shows for the CRSs of ``collection``'s rasters; empty when it has no Items."""
    return list(dict.fromkeys(label(crs) for crs in _recorded([collection.pk]).get(collection.pk, [])))


def epsg(crs: str) -> int | None:
    """The EPSG code of a recorded CRS, or ``None`` when it has none (another authority's code, or WKT)."""
    if crs and crs.upper().startswith("EPSG:"):
        try:
            return int(crs.split(":")[1])
        except ValueError:
            pass
    return None


def wkt(crs: str) -> str | None:
    """The definition of a recorded CRS, or ``None`` when it cannot be read."""
    try:
        from rasterio.crs import CRS

        return CRS.from_user_input(crs).to_wkt()
    except Exception:
        return None


def label(crs: str) -> str:
    """A recorded CRS as a page shows it, never its WKT: the code, or the name in the WKT of one without a
    code, or the projection's where the WKT names nothing."""
    if not crs:
        return str(NOT_STATED)
    quoted = crs.split('"')
    if len(quoted) == 1:
        return crs
    if quoted[1].strip().lower() not in _NAMELESS:
        return quoted[1]
    projection = re.search(r'\b(?:PROJECTION|METHOD)\["([^"]+)"', crs)
    return f"{projection[1].replace('_', ' ')} (no name given)" if projection else "No name given"
