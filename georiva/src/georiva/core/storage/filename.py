"""
GeoRiva Filename Convention

Files with a reference time (forecast/analysis) MUST use the GR-- prefix:

    GR--{YYYYMMDDTHHMM}--{original_name}.{ext}

Files without a reference time use their original name as-is:

    {original_name}.{ext}

A GeoTIFF whose valid time a person typed on the Upload page carries it in a VT-- prefix
(after the GR-- one, when it has both), so the time stays with the file wherever it goes:

    VT--{YYYYMMDDTHHMM}--{original_name}.{ext}

Path convention — the first segment of every key, on every bucket, is the
owning organisation's slug (collection is optional):
    georiva-{bucket}/{org}/{catalog}/[{collection}/][GR--YYYYMMDDTHHMM--]{name}.{ext}
    georiva-assets/{org}/{catalog}/{collection}/{variable}/{YYYY}/{MM}/{DD}/[GR--YYYYMMDDTHHMM--]{name}.{ext}

Examples:
    kenya/weather-models/gfs/GR--20250115T0600--gfs_025.grib2  ← org + catalog + collection + ref time
    kenya/satellite-imagery/ndvi/sentinel2_20250115.tif        ← org + catalog + collection, no ref time
    kenya/weather-models/GR--20250115T0600--gfs_025.grib2      ← org + catalog only + ref time
    kenya/station-data/synop_hourly.csv                        ← org + catalog only, no ref time
"""

import re
from datetime import datetime
from pathlib import Path

import pytz

# Pattern: GR--YYYYMMDDTHHMM--rest_of_filename
GEORIVA_REFTIME_PATTERN = re.compile(r"^GR--(\d{8}T\d{4})--(.+)$")
GEORIVA_REFTIME_FORMAT = "%Y%m%dT%H%M"

# Pattern: VT--YYYYMMDDTHHMM--rest_of_filename
GEORIVA_VALIDTIME_PATTERN = re.compile(r"^VT--([0-9]{8}T[0-9]{4})--(.+)$")


# =============================================================================
# Filename operations
# =============================================================================


def has_reference_time(filename: str) -> bool:
    """Check if a filename carries a GR-- reference time prefix."""
    return GEORIVA_REFTIME_PATTERN.match(filename) is not None


def parse_filename(filename: str) -> dict:
    """
    Parse a filename, extracting reference time if present.

    Args:
        filename: Just the filename (not a full path).

    Returns:
        {
            'reference_time': datetime (UTC) or None,
            'original_name': str,
        }

    Examples:
        >>> parse_filename("GR--20250115T0600--gfs_025.grib2")
        {'reference_time': datetime(2025,1,15,6,0, tzinfo=utc), 'original_name': 'gfs_025.grib2'}

        >>> parse_filename("sentinel2_ndvi.tif")
        {'reference_time': None, 'original_name': 'sentinel2_ndvi.tif'}
    """
    match = GEORIVA_REFTIME_PATTERN.match(filename)

    if not match:
        return {
            "reference_time": None,
            "original_name": filename,
        }

    ref_str, original_name = match.groups()

    try:
        reference_time = datetime.strptime(ref_str, GEORIVA_REFTIME_FORMAT)
        reference_time = pytz.utc.localize(reference_time)
    except ValueError:
        return {
            "reference_time": None,
            "original_name": filename,
        }

    return {
        "reference_time": reference_time,
        "original_name": original_name,
    }


def build_filename(
    original_filename: str,
    reference_time: datetime | None = None,
) -> str:
    """
    Build a filename, adding GR-- prefix only if reference_time is provided.

    Args:
        original_filename: Original filename with extension.
        reference_time: Optional forecast/analysis reference time (must be timezone-aware).

    Returns:
        Filename string.

    Raises:
        ValueError: If reference_time is naive (no timezone).

    Examples:
        >>> build_filename("gfs_025.grib2", datetime(2025, 1, 15, 6, 0, tzinfo=timezone.utc))
        'GR--20250115T0600--gfs_025.grib2'

        >>> build_filename("sentinel2_ndvi.tif")
        'sentinel2_ndvi.tif'
    """
    if reference_time is None:
        return original_filename

    if reference_time.tzinfo is None:
        raise ValueError(
            "reference_time must be timezone-aware (UTC). Got naive datetime. Use datetime(..., tzinfo=timezone.utc)"
        )

    utc_time = reference_time.astimezone(pytz.utc)
    ref_str = utc_time.strftime(GEORIVA_REFTIME_FORMAT)
    return f"GR--{ref_str}--{original_filename}"


def split_valid_time(original_name: str) -> tuple[datetime | None, str]:
    """The valid time a VT-- prefix states (UTC), and the name without it.

    ``original_name`` is what ``parse_filename`` leaves once the GR-- prefix is off.

    Examples:
        >>> split_valid_time("VT--20250302T0630--scene.tif")
        (datetime(2025,3,2,6,30, tzinfo=utc), 'scene.tif')

        >>> split_valid_time("scene.tif")
        (None, 'scene.tif')
    """
    match = GEORIVA_VALIDTIME_PATTERN.match(original_name)
    if not match:
        return None, original_name
    try:
        valid_time = pytz.utc.localize(datetime.strptime(match.group(1), GEORIVA_REFTIME_FORMAT))
    except ValueError:
        return None, original_name
    return valid_time, match.group(2)


def with_valid_time(original_name: str, valid_time: datetime) -> str:
    """``original_name`` with a VT-- prefix stating ``valid_time`` (aware), in place of any it had."""
    if valid_time.tzinfo is None:
        raise ValueError("valid_time must be timezone-aware (UTC). Got naive datetime.")
    _stated, name = split_valid_time(original_name)
    return f"VT--{valid_time.astimezone(pytz.utc).strftime(GEORIVA_REFTIME_FORMAT)}--{name}"


# =============================================================================
# Full path operations
# =============================================================================


def parse_path(file_path: str) -> dict:
    """
    Parse a GeoRiva storage path.

    Handles both:
        {org}/{catalog}/{collection}/{filename}   → org + catalog + collection
        {org}/{catalog}/{filename}                → org + catalog, no collection

    The distinction: if the path has 4+ parts, the third part is
    treated as a collection. If only 3 parts, there's no collection.

    Args:
        file_path: Path relative to bucket root.

    Returns:
        {
            'org': str or None,
            'catalog': str or None,
            'collection': str or None,
            'reference_time': datetime (UTC) or None,
            'original_name': str,
        }
    """
    parts = Path(file_path).parts
    filename = Path(file_path).name
    parsed = parse_filename(filename)

    if len(parts) >= 4:
        # {org}/{catalog}/{collection}/[...dirs...]/{filename}
        org = parts[0]
        catalog = parts[1]
        collection = parts[2]
    elif len(parts) == 3:
        # {org}/{catalog}/{filename}
        org = parts[0]
        catalog = parts[1]
        collection = None
    else:
        org = None
        catalog = None
        collection = None

    return {
        "org": org,
        "catalog": catalog,
        "collection": collection,
        "reference_time": parsed["reference_time"],
        "original_name": parsed["original_name"],
    }


def validate_path(file_path: str) -> dict:
    """
    Validate a file path has at minimum an org, a catalog and a filename.

    Does NOT require collection or GR-- prefix.

    Args:
        file_path: Path relative to bucket root.

    Returns:
        Parsed metadata dict.

    Raises:
        ValueError: If path doesn't have at least org/catalog/filename.
    """
    parts = Path(file_path).parts

    if len(parts) < 3:
        raise ValueError(f"Invalid path: '{file_path}'. Expected at minimum: {{org}}/{{catalog}}/filename.ext")

    return parse_path(file_path)
