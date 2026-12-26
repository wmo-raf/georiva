"""The cells of a raster band its file hides: under a mask, or transparent in its alpha band.

Such a cell can hold any number, so read alone it passes for a value. Ingestion, a harvest's local
copies and ``core.values`` all ask here, so the same file has gaps in the same cells whichever reads
it (#1077). A nodata value is not asked about: it is judged of the cells as stored, by each reader.
"""

from __future__ import annotations

import numpy as np


def hidden_cells(src, band: int, read=None) -> np.ndarray | None:
    """Which cells of ``band`` of ``src``, an open raster, its file hides; None where it says nothing of any.

    ``read(method, number)`` is how a caller that wants only some of the cells, or in another order, has
    ``method`` of ``src`` read them of band ``number``. The whole band without it."""
    from rasterio.enums import ColorInterp, MaskFlags

    read = read or (lambda method, number: method(number))
    if MaskFlags.per_dataset in src.mask_flag_enums[band - 1]:
        return read(src.read_masks, band) == 0
    # GDAL makes no mask of an alpha band of floats, nor of any where the file declares a nodata value too.
    kinds = src.colorinterp
    if ColorInterp.alpha in kinds and kinds[band - 1] != ColorInterp.alpha:
        return read(src.read, kinds.index(ColorInterp.alpha) + 1) == 0
    return None
