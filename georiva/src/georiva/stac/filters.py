"""Which Items a STAC request asks for: its parameters, read and checked, as a filter on Items (#1082).

An items listing and a search, by GET or by POST, are read here alike. A parameter narrows the answer or is refused
with a 400 naming it. It is never dropped: a narrow request answered with everything reads as success (ADR 0012).
Ids are the other case: one that names nothing is no mistake, and finds nothing.
"""

import json
import math
from datetime import UTC, datetime

from django.db.models import Q
from rest_framework.exceptions import ParseError
from rest_framework.request import Request

from georiva.core.utils import whole_day_end
from georiva.geoprocessing.geojson import read_geometry

from .ids import parse_stac_item_id

#: What a parameter holds when nothing is asked by it: clients send some of them unasked, a null in a body among them.
BLANK = (None, "", [])

#: The parameters of extensions this API does not have that would narrow the answer, and their extensions.
NOT_SUPPORTED = {"filter": "Filter", "query": "Query"}

#: The geometries `intersects` can be. Each is matched by its box.
GEOMETRY_TYPES = ("Point", "Polygon")


def read_parameters(request: Request) -> dict:
    """The parameters of a request, from its address or, sent by POST, its body."""
    if request.method != "POST":
        # A list is separated by commas or, as some clients send it, by repeating the parameter.
        sent = {name: request.query_params.getlist(name) for name in ("collections", "ids")}
        lists = {
            name: [part.strip() for value in values for part in value.split(",")] if any(values) else []
            for name, values in sent.items()
        }
        return {**request.query_params.dict(), **lists}
    if not isinstance(request.data, dict):
        raise ParseError("The body of a search is a JSON object.")
    return request.data


def items_asked_for(parameters: dict) -> Q:
    """The filters of an items listing and of a search, but a search's `collections`, whose ids only its view can
    look up."""
    for name, extension in NOT_SUPPORTED.items():
        if parameters.get(name) not in (*BLANK, {}):
            raise ParseError(f"`{name}` is not supported: this API does not have the {extension} extension.")
    return (
        _named(read_ids(parameters, "ids"))
        & _when(parameters.get("datetime"))
        & _where(parameters.get("bbox"))
        & _intersecting(parameters.get("intersects"))
    )


def read_ids(parameters: dict, name: str) -> list[str]:
    """The ids the parameter called ``name`` lists; none when it is not given."""
    ids = parameters.get(name)
    if ids in BLANK:
        return []
    if not isinstance(ids, list) or not all(isinstance(one, str) and _is_storable(one) for one in ids):
        raise ParseError(f"`{name}` is a list of ids, each of them text.")
    return ids


def _is_storable(text: str) -> bool:
    """Whether the database can be asked for this text: it holds neither a NUL nor half a character."""
    try:
        text.encode()
    except UnicodeEncodeError:
        return False
    return "\x00" not in text


def _named(ids: list[str]) -> Q:
    if not ids:
        return Q()
    named = Q(pk__in=[])
    for item_id in ids:
        # A longer id is read by its last two times.
        try:
            run, valid = parse_stac_item_id("_".join(item_id.split("_")[-2:]))
        except ValueError:
            continue
        named |= Q(time=valid, reference_time__isnull=True) if run is None else Q(time=valid, reference_time=run)
    return named


def _when(value) -> Q:
    if value in BLANK:
        return Q()
    try:
        start, *end = value.split("/")
        if not end:
            day_end = whole_day_end(start)
            return Q(time__range=(_time(start), day_end)) if day_end else Q(time=_time(start))
        (end,) = end
        after = Q() if start in ("..", "") else Q(time__gte=_time(start))
        before = Q() if end in ("..", "") else Q(time__lte=whole_day_end(end) or _time(end))
        return after & before
    except (ValueError, AttributeError, OverflowError):
        raise ParseError(
            "`datetime` is a time such as 2026-05-01T00:00:00Z, or a range such as "
            "2026-05-01T00:00:00Z/2026-05-31T00:00:00Z, where `..` leaves an end open. "
            "A day with no time, 2026-05-01, is the whole of that day, in UTC. "
            "In an address, a `+` is written %2B."
        ) from None


def _time(text: str) -> datetime:
    """A time as written, in UTC unless it says otherwise."""
    time = datetime.fromisoformat(text.upper())
    return time.replace(tzinfo=UTC) if time.tzinfo is None else time.astimezone(UTC)


def _where(value) -> Q:
    if value in BLANK:
        return Q()
    try:
        if not isinstance(value, str | list):
            raise TypeError
        box = [float(edge) for edge in (value.split(",") if isinstance(value, str) else value)]
        if len(box) == 6:
            # With heights, which no Item has.
            west, south, _, east, north, _ = box
        else:
            west, south, east, north = box
        if south > north or not all(map(math.isfinite, box)):
            raise ValueError
    except (ValueError, TypeError, OverflowError):
        raise ParseError(
            "`bbox` is four numbers, west,south,east,north, or six with the lowest height third and the highest last. "
            "South is not above north."
        ) from None
    return _touching(west, south, east, north)


def _touching(west: float, south: float, east: float, north: float) -> Q:
    """The Items whose bounds meet a box. A box whose west is past its east crosses 180 degrees, which the bounds of an
    Item never do (``geoprocessing.placement.wgs84_extent``)."""
    reaches_west, reaches_east = Q(bounds__2__gte=west), Q(bounds__0__lte=east)
    across = reaches_west | reaches_east if west > east else reaches_west & reaches_east
    return across & Q(bounds__1__lte=north, bounds__3__gte=south)


def _intersecting(value) -> Q:
    # An empty list is no geometry, and no way of leaving one out.
    if value is None or value == "":
        return Q()
    try:
        box = read_geometry(json.loads(value) if isinstance(value, str) else value, GEOMETRY_TYPES).bounds
        if all(map(math.isfinite, box)):
            return _touching(*box)
    except ValueError:
        pass
    raise ParseError(f"`intersects` is a GeoJSON geometry, one of {' and '.join(GEOMETRY_TYPES)}, with coordinates.")
