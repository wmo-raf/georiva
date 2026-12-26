from collections.abc import Generator
from datetime import datetime

import numpy as np
import pandas as pd
import pytz

from georiva.geoprocessing.placement import turned, wgs84_extent


def iter_windows(width: int, height: int, block_size: int = 2048) -> Generator[tuple[int, int, int, int], None, None]:
    """
    Yield (x_offset, y_offset, width, height) windows for chunked processing.
    """
    for y in range(0, height, block_size):
        h = min(block_size, height - y)
        for x in range(0, width, block_size):
            w = min(block_size, width - x)
            yield x, y, w, h


def grid_fields(bounds: list | tuple, crs: str, width: int | None, height: int | None) -> dict:
    """What an Item records of the raster written for it: ``bounds``, the extent
    in longitude and latitude, and ``raster_bounds``, the raster's own in its
    ``crs`` where the extent does not say them."""
    extent = wgs84_extent(bounds, crs)
    own = list(turned(bounds, crs))
    return {
        "bounds": extent,
        "raster_bounds": own if width and own != extent else None,
        "crs": crs,
        "width": width,
        "height": height,
    }


def ensure_utc(dt) -> datetime | None:
    """
    Coerce any datetime-like value to a timezone-aware UTC datetime.

    Handles: str, pandas Timestamp, numpy datetime64, and Python datetime.
    Naive datetimes are assumed to be UTC.
    """
    if dt is None:
        return None

    if isinstance(dt, str):
        dt = pd.Timestamp(dt).to_pydatetime()

    if isinstance(dt, pd.Timestamp):
        dt = dt.to_pydatetime()

    if isinstance(dt, np.datetime64):
        dt = pd.Timestamp(dt).to_pydatetime()

    if dt.tzinfo is None:
        return pytz.utc.localize(dt)

    return dt.astimezone(pytz.utc)


def compute_stats(data: np.ndarray) -> dict:
    """
    Compute basic descriptive statistics from a masked float array.

    Uses nanmin/nanmax/nanmean/nanstd so that NaN nodata pixels
    (introduced by clipping or source data) are excluded.

    An array with no finite value — all nodata, e.g. a ratio over a zero
    denominator — has no stats: None values, never NaN, which is not JSON and
    would reach STAC as such.

    Returns None values on failure — stats should not abort asset creation.
    """
    try:
        if not np.isfinite(data).any():
            return {"min": None, "max": None, "mean": None, "std": None}
        return {
            "min": float(np.nanmin(data)),
            "max": float(np.nanmax(data)),
            "mean": float(np.nanmean(data)),
            "std": float(np.nanstd(data)),
        }
    except Exception:
        return {"min": None, "max": None, "mean": None, "std": None}
