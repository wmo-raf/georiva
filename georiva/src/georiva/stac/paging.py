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
    #: How many rows match over all the pages, counted when the first was read.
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


def paginate(
    queryset: QuerySet, *, limit: int, token: str | None, key: PageKey = ITEM_KEY, items: QuerySet | None = None
) -> Page:
    """The page of ``queryset`` that ``token`` names, the first when it is blank. A token that cannot be read is a 400:
    read as no token, it would answer the first page for ever.

    Only the first page counts the rows. Its token carries the count to the others, as counting is most of the work.

    Where a row is an Item and something further, ``items`` are the Items of ``queryset``, each once: every one of them
    must have a row. The page is then looked for among its first few Items, not by sorting every row there is.
    """
    after, matched = (None, None) if token is None or token == "" else _read_token(token, key)
    if matched is None:
        matched = queryset.count()
    items_left = False
    if items is not None:
        # One row more than the page, and the Item the last page ended in, which may have no more.
        enough = limit + 2
        items = _first(items.filter(_beyond(after[: len(ITEM_KEY)], inclusive=True)) if after else items, ITEM_KEY)
        pks = list(items.values_list("pk", flat=True)[:enough])
        queryset = queryset.filter(pk__in=pks)
        items_left = len(pks) == enough
    if after is not None:
        queryset = queryset.filter(_beyond(after))
    rows = list(_first(queryset, key)[: limit + 1])
    # An Item that lost its rows since its pk was read leaves the page short, and is not the end.
    more = len(rows) > limit or (items_left and bool(rows))
    rows = rows[:limit]
    return Page(rows=rows, matched=matched, next_token=_write_token(rows[-1], key, matched) if more else None)


def _first(queryset: QuerySet, key: PageKey) -> QuerySet:
    return queryset.order_by(*(f"-{name}" for name, _ in key))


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


def _beyond(after: list[tuple[str, object]], *, inclusive: bool = False) -> Q:
    """The rows ordered after the one with these values, with that one too when ``inclusive``."""
    (name, value), *rest = after
    if not rest:
        return Q(**{f"{name}__lte" if inclusive else f"{name}__lt": value})
    # The bound on the first column alone is what an index can use.
    return Q(**{f"{name}__lte": value}) & (Q(**{f"{name}__lt": value}) | _beyond(rest, inclusive=inclusive))


def _write_token(row, key: PageKey, matched: int) -> str:
    """The page key of ``row``, the last of its page, then how many rows match over all the pages."""
    values = [*(getattr(row, name) for name, _ in key), matched]
    # Base64, so that nothing in it needs escaping in an address and nobody builds one by hand.
    return urlsafe_b64encode(",".join(map(str, values)).encode()).decode()


def _read_token(token: str, key: PageKey) -> tuple[list[tuple[str, object]], int]:
    try:
        *texts, matched = urlsafe_b64decode(token).decode().split(",")
        return [(name, read(text)) for (name, read), text in zip(key, texts, strict=True)], int(matched)
    except (ValueError, TypeError, OverflowError) as exc:
        raise ParseError("Unreadable token: follow the `next` link as it was given.") from exc
