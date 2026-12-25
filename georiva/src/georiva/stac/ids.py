"""How STAC names a Collection and an Item, and where an Item's document is served.

A STAC Collection is one Variable, named by its catalog, its collection and
itself (ADR 0072). An Item's document lives under one of its Variables; the
Item itself is named by its times — ``<valid>``, or
``<run>_<valid>`` for an item of a model run.
"""

from datetime import datetime

from django.urls import reverse

STAC_TIME_FORMAT = "%Y%m%dT%H%M%SZ"


def stac_collection_id(variable) -> str:
    """The STAC Collection id of ``variable``, ``{catalog}/{collection}/{variable}``: the path it is served at too."""
    collection = variable.collection
    return f"{collection.catalog.slug}/{collection.slug}/{variable.slug}"


def stac_item_id(item) -> str:
    """The Item's STAC id: its valid time, preceded by its run's when it has one."""
    valid = item.time.strftime(STAC_TIME_FORMAT)
    if item.reference_time:
        return f"{item.reference_time.strftime(STAC_TIME_FORMAT)}_{valid}"
    return valid


def parse_stac_item_id(item_id: str) -> tuple[datetime | None, datetime]:
    """The ``(reference_time, valid_time)`` an id names; no run is ``None``.

    The times are naive, read as UTC, as they always have been. Raises
    ``ValueError`` for anything that is not one or two times.
    """
    parts = item_id.split("_")
    if len(parts) == 1:
        return None, datetime.strptime(parts[0], STAC_TIME_FORMAT)
    if len(parts) == 2:
        return datetime.strptime(parts[0], STAC_TIME_FORMAT), datetime.strptime(parts[1], STAC_TIME_FORMAT)
    raise ValueError(f"not a STAC item id: {item_id!r}")


def stac_item_path(item, variable) -> str:
    """The host-relative path of ``item``'s STAC document for ``variable``."""
    collection = variable.collection
    return reverse(
        "stac:item-detail",
        kwargs={
            "catalog_slug": collection.catalog.slug,
            "collection_slug": collection.slug,
            "variable_slug": variable.slug,
            "item_id": stac_item_id(item),
        },
    )


class StacItemIdConverter:
    """A STAC item id in a URL path: one time, or a run's and a valid time.

    Registered as ``stacitem`` where a route addresses an item by its STAC id.
    It matches the shape only; :func:`parse_stac_item_id` still reads the times.
    """

    regex = r"[0-9]{8}T[0-9]{6}Z(?:_[0-9]{8}T[0-9]{6}Z)?"

    def to_python(self, value: str) -> str:
        return value

    def to_url(self, value: str) -> str:
        return value
