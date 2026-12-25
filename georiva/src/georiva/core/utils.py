from datetime import UTC, date, datetime, time
from urllib.parse import urlsplit

from django.utils.dateparse import parse_datetime
from django.utils.encoding import force_str
from wagtail.models import Site


def get_full_url_by_request(request, path):
    # Already an absolute URL — return as-is (mirrors build_absolute_uri,
    # which is idempotent for absolute inputs). Prevents double-prefixing
    # things like S3/MinIO asset URLs that are already fully qualified.
    if path and urlsplit(force_str(path)).scheme:
        return path

    site = Site.find_for_request(request)
    if site is None:
        # No Wagtail Site matches the request host; fall back to the request.
        return request.build_absolute_uri(path)

    base_url = site.root_url

    # We only want the scheme and netloc
    base_url_parsed = urlsplit(force_str(base_url))

    base_url = base_url_parsed.scheme + "://" + base_url_parsed.netloc

    return base_url + path


def iso_utc_z(dt) -> str:
    """ISO 8601 UTC with a ``Z`` suffix — the one spelling of a timestamp in
    API URLs, storage-facing addresses and WMTS dimension values. ``Item``'s
    ``time_iso`` properties and the WMTS capabilities document both write
    through this, so the spelling cannot drift between them."""
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_time(text: str) -> datetime | None:
    """The time ``text`` names in ISO 8601, with a zone only if it says one, or None when it names none: not a time,
    or one no date has (2026-13-45), for which ``parse_datetime`` raises (#1082)."""
    try:
        return parse_datetime(text)
    except ValueError:
        return None


def whole_day_end(end) -> datetime | None:
    """The last moment, in UTC, of the day ``end`` names, when it is a day with no time ("2024-12-31"): where a
    range ends, or on its own, that is the whole of the day (#1077, #1082). None for anything else, a midnight
    written out included, which the caller reads as it reads any time."""
    if not isinstance(end, str):
        return None
    try:
        return datetime.combine(date.fromisoformat(end), time.max, tzinfo=UTC)
    except ValueError:
        return None


def utc_label(moment: datetime) -> str:
    """A time as the admin's text says it, ``2026-03-01 06:00 UTC``, whatever zone it is held
    in; one with no zone is UTC's already. For people: an address takes :func:`iso_utc_z`."""
    if moment.tzinfo is not None:
        moment = moment.astimezone(UTC)
    return f"{moment:%Y-%m-%d %H:%M} UTC"


def get_base_stac_api_url(request=None):
    path = "/api/stac/"

    if request:
        return get_full_url_by_request(request, path)

    return path
