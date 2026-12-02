"""The cells of a raster under a bounding box — the one rule every cut uses.

A cell is under a bbox when the bbox covers any part of it: the first column is
the bbox's west edge rounded *down* to a cell edge, the last its east edge
rounded *up*, each measured on the raster's own grid. Ingestion crops a stored
raster to its catalog's boundary with this rule (``ingestion.clipper``), and
``core.values`` reads an area's window with it. Because both cut on the same
grid with the same rounding, cropping to a bbox **B** and then reading a bbox
**A** inside it gives exactly the cells — and the coordinates — that reading
**A** from the uncropped raster gives. A publisher that pins its point list
(Forti) therefore does not notice its catalog starting to clip.

Two rules for the same question is how a crop once kept one cell fewer on the
east and the south than the read beside it expected.
"""

from __future__ import annotations

import math
from collections.abc import Sequence

from affine import Affine

#: Below this, a bounding-box edge is on a cell edge rather than inside a cell.
EDGE = 1e-9


def cells_under(
    transform: Affine,
    width: int,
    height: int,
    bounds: Sequence[float],
) -> tuple[int, int, int, int]:
    """``(col_off, row_off, cols, rows)`` of the cells ``bounds`` covers, clipped to the raster.

    ``bounds`` is ``(west, south, east, north)`` in the raster's CRS. A bbox that
    misses the raster gives zero ``cols`` or ``rows``. Works for a raster stored
    north-up or south-up: the corners go through the inverse transform, so which
    way the rows run is the transform's business.
    """
    west, south, east, north = bounds
    inverse = ~transform
    corners = [inverse * corner for corner in ((west, south), (west, north), (east, south), (east, north))]
    cols, rows = [c for c, _ in corners], [r for _, r in corners]
    col0 = max(0, math.floor(min(cols) + EDGE))
    col1 = min(width, math.ceil(max(cols) - EDGE))
    row0 = max(0, math.floor(min(rows) + EDGE))
    row1 = min(height, math.ceil(max(rows) - EDGE))
    return col0, row0, max(0, col1 - col0), max(0, row1 - row0)
