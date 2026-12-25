"""A GeoJSON geometry somebody sent, read or refused.

What a client writes as a geometry can be anything at all, so whoever answers it reads it here, and says of a
``ValueError`` what its own answer says of a bad request.
"""

from __future__ import annotations

from collections.abc import Sequence

from shapely.errors import ShapelyError
from shapely.geometry import shape
from shapely.geometry.base import BaseGeometry


def read_geometry(geometry, kinds: Sequence[str]) -> BaseGeometry:
    """``geometry``, a GeoJSON object of one of ``kinds``. Raises ``ValueError``, saying why, for one of another kind,
    one whose coordinates are not those of its kind, and an empty one. It need not be a valid one: a ring may cross
    itself, and a coordinate be infinite."""
    if not isinstance(geometry, dict):
        raise ValueError("Must be a GeoJSON geometry object.")
    kind = geometry.get("type")
    if kind not in kinds:
        raise ValueError(f"geometry.type must be {' or '.join(kinds)}, got {kind!r}.")
    if "coordinates" not in geometry:
        raise ValueError("geometry must have a 'coordinates' key.")
    # What shapely raises depends on where in the coordinates it gives up.
    try:
        read = shape(geometry)
    except (ValueError, TypeError, LookupError, AttributeError, OverflowError, ShapelyError):
        raise ValueError(f"geometry.coordinates are not those of a {kind}.") from None
    if read.is_empty:
        raise ValueError("geometry is empty.")
    return read
