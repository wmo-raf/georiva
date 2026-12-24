from datetime import datetime
from pathlib import Path

import pytz

from georiva.core.storage.filename import parse_filename, split_valid_time

_FORMAT_PATTERNS = {
    "YYYYMMDD": "%Y%m%d",
    "DDMMYYYY": "%d%m%Y",
    "YYYYMMDDHH": "%Y%m%d%H",
    "YYYYMMDDHHMM": "%Y%m%d%H%M",
    "DDMMYY": "%d%m%y",
    "YYMMDD": "%y%m%d",
}


class ValidTimeRefused(Exception):
    """A push feed's file whose name must state its valid time, and does not."""


def feed_valid_time(catalog, plugin, filename: str) -> datetime | None:
    """The valid time a push feed's file states in its name, for a format with no time of its own.

    This one answer decides both whether the file is admitted and the time it is stored at.
    None when the name is not where the time is read under a feed: the format reads it from
    the file, or the catalog has no push feed and the format plugin reads the name itself.
    Raises ``ValidTimeRefused``, with an operator's message, when the name does not state it.
    """
    from georiva.ingestion.models import PushFeed

    if plugin is None or not plugin.time_from_filename:
        return None
    feed = PushFeed.objects.filter(catalog=catalog).first()
    if feed is None:
        return None

    name = Path(filename).name
    valid_time = extract_times(name, feed.valid_time_format).get("valid_time")
    if valid_time is not None:
        return valid_time

    if feed.valid_time_format not in _FORMAT_PATTERNS:
        raise ValidTimeRefused(
            f"Could not extract a valid time from filename '{name}'. This feed is set to read times from "
            f"file content, and a {plugin.display_name} file has none. Choose a filename format on the feed's "
            f"File format step."
        )
    raise ValidTimeRefused(
        f"Could not extract a valid time from filename '{name}'. "
        f"Expected the filename stem to match: {feed.valid_time_format} "
        f"(optionally with a GR--YYYYMMDDTHHMM-- reference time prefix)."
    )


def extract_times(filename: str, format_choice: str) -> dict:
    """
    Determine reference_time and valid_time from a filename.

      1. GR--{reftime}-- prefix in filename → reference_time
      2. VT--{validtime}-- prefix, a date typed on the Upload page → valid_time
      3. Otherwise the stem of the original filename, exactly format_choice → valid_time

    A run time a file states inside it is read during ingestion, by
    ``georiva.ingestion.reference_time``.

    Never raises. Returns a partial or empty dict when fields cannot be resolved.
    """
    result = {}

    parsed = parse_filename(Path(filename).name)
    if parsed["reference_time"] is not None:
        result["reference_time"] = parsed["reference_time"]

    valid_time, original_name = split_valid_time(parsed["original_name"])
    if valid_time is None:
        valid_time = _parse_stem(Path(original_name).stem, format_choice)
    if valid_time is not None:
        result["valid_time"] = valid_time

    return result


def _parse_stem(stem: str, format_choice: str) -> datetime | None:
    pattern = _FORMAT_PATTERNS.get(format_choice)
    if not pattern:
        return None
    # strptime takes one digit, or a space and one, where a field has two: only the exact
    # length in digits is this format and not another read as if it were.
    if len(stem) != len(format_choice) or not (stem.isascii() and stem.isdigit()):
        return None
    try:
        return pytz.utc.localize(datetime.strptime(stem, pattern))
    except ValueError:
        return None
