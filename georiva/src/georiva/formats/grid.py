"""Placing a grid by bounds plus one resolution: what that needs, shared by the handlers.

A handler publishes a grid as its bounds and one cell size per axis. That only
holds for 1D, evenly spaced axes laid out west to east within -180..180; the
helpers here check the first and arrange the second, raising
UnsupportedGridError for a grid they cannot make placeable (#543, #616).

A file stores its rows either way up, and a window counts them from the north;
``stored_window`` turns one into the other (#1074).
"""

from __future__ import annotations

import numpy as np

from .base import UnsupportedGridError

# How far, in cells, any coordinate may sit from the evenly spaced axis running
# between the axis's two ends. Float32 jitter and decimal-rounded coordinates
# stay under 0.01 of a cell. A 9 km Mercator grid drifts ~1 cell over -12..15 deg
# and ~3.6 over -35..-20; a +-5 deg equatorial strip drifts 0.03 (~270 m) and passes.
SPACING_TOLERANCE_CELLS = 0.1

REPROJECT_ADVICE = (
    "Only regular grids can be placed — reproject the file onto a regular latitude-longitude grid before ingesting it."
)


def require_even_spacing(coords: np.ndarray, name: str) -> None:
    """Refuse a 1D axis with missing values or spacing that drifts past the tolerance."""
    coords = np.asarray(coords, dtype=np.float64)
    if not np.isfinite(coords).all():
        raise UnsupportedGridError(
            f"The grid's '{name}' axis has missing (NaN or infinite) coordinates, so its "
            f"cells cannot be placed. {REPROJECT_ADVICE}"
        )
    if coords.size < 3:
        return
    cell = (coords[-1] - coords[0]) / (coords.size - 1)
    even = np.linspace(coords[0], coords[-1], coords.size)
    drift = float(np.max(np.abs(coords - even))) / abs(cell) if cell else np.inf
    if drift > SPACING_TOLERANCE_CELLS:
        raise UnsupportedGridError(
            f"The grid's '{name}' axis is not evenly spaced: its coordinates drift up to "
            f"{drift:.2f} cells from an even spacing (tolerance "
            f"{SPACING_TOLERANCE_CELLS} cells), so placing it by one resolution would "
            f"misplace the data. {REPROJECT_ADVICE}"
        )


def stored_window(
    window: tuple[int, int, int, int], width: int, height: int, *, south_up: bool
) -> tuple[int, int, int, int]:
    """Where a grid of ``width`` × ``height`` cells stores the cells of ``window``.

    ``window`` is ``(x_offset, y_offset, width, height)`` with its rows counted
    from the north, as every caller of a format plugin counts them. A grid stored
    ``south_up`` holds those rows counted from its other end. A window reaching
    past the grid's east or south edge is cut to it first.
    """
    x_off, y_off, w, h = window
    w = min(w, width - x_off)
    h = min(h, height - y_off)
    return x_off, height - y_off - h if south_up else y_off, w, h


def same_grid(one: dict, other: dict) -> bool:
    """Whether two answers of ``get_metadata_for_variable`` describe the same cells: as many, in the same CRS,
    and in the same place to within the rounding of a file's coordinates."""
    if any(one.get(key) != other.get(key) for key in ("width", "height", "crs")):
        return False
    west, south, east, north = one["bounds"]
    cell = ((east - west) / one["width"], (north - south) / one["height"])
    apart = np.abs(np.subtract(one["bounds"], other["bounds"]))
    return bool((apart <= SPACING_TOLERANCE_CELLS * np.array([*cell, *cell])).all())


def described(grid: dict) -> str:
    """A grid as an error message says it."""
    west, south, east, north = grid["bounds"]
    cells = f"{grid['width']} × {grid['height']} cells"
    return f"{cells} over {west:g}..{east:g} by {south:g}..{north:g} in {grid.get('crs')}"


def cell_sizes(rows: np.ndarray, columns: np.ndarray) -> tuple[float, float]:
    """``(x_res, y_res)`` of a grid with evenly spaced cell centres ``rows`` and ``columns``.

    One row (or column) does not say how high it is, so its cells are taken to be
    square. A grid of a single cell says nothing of its size, and is refused.
    """
    y_res, x_res = _cell(rows), _cell(columns)
    if not (x_res or y_res):
        raise UnsupportedGridError(
            "The grid is a single cell, and the file does not say how large it is, so it cannot be placed."
        )
    return x_res or y_res, y_res or x_res


def _cell(coords: np.ndarray) -> float:
    coords = np.asarray(coords, dtype=np.float64)
    return abs(float(coords[-1] - coords[0])) / (coords.size - 1) if coords.size > 1 else 0.0


def bounds_of(rows: np.ndarray, columns: np.ndarray, cell: tuple[float, float]) -> tuple[float, float, float, float]:
    """``(west, south, east, north)``: the outer edges of cells of size ``cell`` centred on ``rows`` and ``columns``."""
    rows, columns = np.asarray(rows, dtype=np.float64), np.asarray(columns, dtype=np.float64)
    x_res, y_res = cell
    return (
        float(columns.min() - x_res / 2),
        float(rows.min() - y_res / 2),
        float(columns.max() + x_res / 2),
        float(rows.max() + y_res / 2),
    )


def require_degrees(lats: np.ndarray, lons: np.ndarray, lat_name: str, lon_name: str, how_to_declare: str) -> None:
    """Refuse the axes of a grid with no projected CRS that cannot be latitudes and longitudes.

    A global grid registered on its cells' corners rather than their centres is
    up to a cell past the pole, and passes.
    """
    past_lat, past_lon = min(_cell(lats), 1.0), min(_cell(lons), 1.0)
    if np.abs(lats).max() > 90 + past_lat or lons.min() < -180 - past_lon or lons.max() > 360 + past_lon:
        raise UnsupportedGridError(
            f"The grid's '{lat_name}'/'{lon_name}' axes are not in degrees (they span "
            f"{lats.min():g}..{lats.max():g} and {lons.min():g}..{lons.max():g}) and the file "
            f"declares no projected CRS, so its cells cannot be placed. Declare the CRS ({how_to_declare}) or "
            "reproject the file onto a regular latitude-longitude grid before ingesting it."
        )


def west_to_east(var, lon_name: str):
    """*var* with the columns of its 1D ``lon_name`` axis running west to east,
    reordered with their coordinates where the file stores them the other way."""
    lons = var.coords[lon_name].values
    if lons.size > 1 and lons[0] > lons[-1]:
        return var.isel({var.coords[lon_name].dims[0]: slice(None, None, -1)})
    return var


def recentred(lons: np.ndarray, name: str) -> tuple[np.ndarray, np.ndarray]:
    """How a longitude axis is laid out within -180..180, west to east:
    ``(columns, lons)``, the stored column that goes in each place and its longitude there.

    Wrapping a 0..360 axis's coordinate values alone would leave the columns in their stored
    order, so a global grid starting at Greenwich would be placed 180 degrees
    off; the columns are reordered with it. A global grid that repeats its seam
    column (0..360 inclusive) loses the repeat. The 180 column of a 0..360 grid
    becomes the -180 one, so a global grid begins at the antimeridian as one
    stored from -180 does, and one lying wholly at or east of 180 moves west
    whole. A regional grid that straddles 180 splits in two under -180..180 and
    is refused.
    """
    lons = np.asarray(lons, dtype=np.float64)
    columns = np.arange(lons.size)
    rounding = _cell(lons) * 1e-3
    if lons.max() <= 180 + rounding:
        if lons[0] > lons[-1]:
            columns = columns[::-1]
        return columns, lons[columns]
    columns = columns[~np.isclose(lons, lons.min() + 360, rtol=0, atol=max(rounding, 1e-9))]
    kept = lons[columns]
    from_180 = kept >= 180 - rounding
    if not from_180.all() and kept.max() - kept.min() < 360 - 1.5 * _cell(kept):
        # Regional, on both sides of 180: its own 180 column could go to either.
        from_180 = kept > 180 + rounding
    wrapped = np.where(from_180, kept - 360, kept)
    order = np.argsort(wrapped, kind="stable")
    try:
        require_even_spacing(wrapped[order], name)
    except UnsupportedGridError:
        raise UnsupportedGridError(
            f"The grid's '{name}' axis crosses the antimeridian ({lons.min():g}..{lons.max():g} "
            "degrees east) without covering the globe, so it splits in two under -180..180. "
            "Split the file at 180 degrees, or reproject it onto -180..180, before ingesting it."
        ) from None
    return columns[order], wrapped[order]


def recentre_longitudes(var, lon_name: str):
    """*var* with its 1D ``lon_name`` axis laid out as :func:`recentred` has it, columns and all.
    Run it on the whole grid, before any window is cut from it."""
    lons = var.coords[lon_name].values
    if lons.max() <= 180:
        return west_to_east(var, lon_name)
    dim = var.coords[lon_name].dims[0]
    columns, wrapped = recentred(lons, lon_name)
    if columns.size != lons.size or (columns != np.arange(lons.size)).any():
        var = var.isel({dim: columns})
    return var.assign_coords({lon_name: (dim, wrapped, var.coords[lon_name].attrs)})
