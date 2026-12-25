"""How the STAC API pages: one page of a queryset, its token, and the link to the next (#1082).

A page starts after the last row of the one before, named by its **page key**: the columns the rows are ordered by,
which together must be unique to a row. A valid time alone is not: each run of a forecast has an Item for it, and a
page ending among them would leave the rest out.
"""

from base64 import urlsafe_b64decode, urlsafe_b64encode
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from django.db.models import Q, QuerySet
from rest_framework.exceptions import ParseError
from rest_framework.request import Request

from georiva.core.utils import get_full_url_by_request

DEFAULT_LIMIT = 100
MAX_LIMIT = 1000


def _time(text: str) -> datetime:
    time = datetime.fromisoformat(text)
    if time.tzinfo is None:
        raise ValueError("a time without its offset")
    return time.astimezone(UTC)


#: A page key: each column's name on the row, and how its value is read back from the text in a token. Every column is
#: ordered greatest first. Rows that are not one to an Item need a further column to tell them apart.
PageKey = tuple[tuple[str, Callable[[str], object]], ...]

#: Newest valid time first, then the Items sharing one.
ITEM_KEY: PageKey = (("time", _time), ("pk", int))


@dataclass(frozen=True)
class Page:
    rows: list
    #: How many rows match over all the pages.
    matched: int
    #: The token of the next page, or None on the last.
    next_token: str | None


def read_limit(value) -> int:
    """How many rows a page holds, from what the caller asked for: at least one, and at most ``MAX_LIMIT``."""
    if value is None or value == "":
        return DEFAULT_LIMIT
    try:
        return min(max(1, int(value)), MAX_LIMIT)
    except (ValueError, TypeError, OverflowError):
        raise ParseError(f"`limit` is a whole number, from 1 to {MAX_LIMIT}.") from None


def paginate(queryset: QuerySet, *, limit: int, token: str | None, key: PageKey = ITEM_KEY) -> Page:
    """The page of ``queryset`` that ``token`` names, the first when it is blank. A token that cannot be read is a 400:
    read as no token, it would answer the first page for ever."""
    after = None if token is None or token == "" else _read_token(token, key)
    matched = queryset.count()
    if after is not None:
        queryset = queryset.filter(_beyond(after))
    rows = list(queryset.order_by(*(f"-{name}" for name, _ in key))[: limit + 1])
    more = len(rows) > limit
    rows = rows[:limit]
    return Page(rows=rows, matched=matched, next_token=_write_token(rows[-1], key) if more else None)


def next_link(request: Request, token: str) -> dict:
    """The link to the page ``token`` names, of the same request: a search sent by POST is sent again, body and all."""
    link = {"rel": "next", "type": "application/geo+json"}
    if request.method == "POST":
        return {
            **link,
            "method": "POST",
            "href": get_full_url_by_request(request, request.path),
            "body": {**request.data, "token": token},
        }
    query = request.query_params.copy()
    query["token"] = token
    return {**link, "href": get_full_url_by_request(request, f"{request.path}?{query.urlencode()}")}


def _beyond(after: list[tuple[str, object]]) -> Q:
    """The rows ordered after the one with these values."""
    (name, value), *rest = after
    if not rest:
        return Q(**{f"{name}__lt": value})
    # The bound on the first column alone is what an index can use.
    return Q(**{f"{name}__lte": value}) & (Q(**{f"{name}__lt": value}) | _beyond(rest))


def _write_token(row, key: PageKey) -> str:
    # Base64, so that nothing in it needs escaping in an address and nobody builds one by hand.
    return urlsafe_b64encode(",".join(str(getattr(row, name)) for name, _ in key).encode()).decode()


def _read_token(token: str, key: PageKey) -> list[tuple[str, object]]:
    try:
        texts = urlsafe_b64decode(token).decode().split(",")
        return [(name, read(text)) for (name, read), text in zip(key, texts, strict=True)]
    except (ValueError, TypeError, OverflowError) as exc:
        raise ParseError("Unreadable token: follow the `next` link as it was given.") from exc
