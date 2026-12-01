from pathlib import Path

import pytz

from georiva.core.storage.filename import parse_filename

_FORMAT_PATTERNS = {
    "YYYYMMDD": "%Y%m%d",
    "DDMMYYYY": "%d%m%Y",
    "YYYYMMDDHH": "%Y%m%d%H",
    "YYYYMMDDHHMM": "%Y%m%d%H%M",
    "DDMMYY": "%d%m%y",
    "YYMMDD": "%y%m%d",
}


def extract_times(filename: str, format_choice: str) -> dict:
    """
    Determine reference_time and valid_time from a filename.

      1. GR--{reftime}-- prefix in filename → reference_time
      2. Stem of original filename parsed with format_choice → valid_time

    A run time a file states inside it is read during ingestion, by
    ``georiva.ingestion.reference_time``.

    Never raises. Returns a partial or empty dict when fields cannot be resolved.
    """
    result = {}

    parsed = parse_filename(Path(filename).name)
    if parsed["reference_time"] is not None:
        result["reference_time"] = parsed["reference_time"]

    original_name = parsed["original_name"]
    stem = Path(original_name).stem
    valid_time = _parse_stem(stem, format_choice)
    if valid_time is not None:
        result["valid_time"] = valid_time

    return result


def _parse_stem(stem: str, format_choice: str):
    pattern = _FORMAT_PATTERNS.get(format_choice)
    if not pattern:
        return None
    from datetime import datetime

    try:
        dt = datetime.strptime(stem, pattern)
        return pytz.utc.localize(dt)
    except ValueError:
        return None
