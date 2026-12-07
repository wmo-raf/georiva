"""How a Timeseries store is laid out (ADR 0058) — pure arithmetic, no I/O.

A forecast Collection's store holds one array per Variable, dimensioned
``reference_time × step × y × x``. One chunk spans one whole run's steps, so a
point series over a run is one chunk read, and a run is written as whole
chunks. The spatial tile is what is left to choose: the largest square,
doubling from one cell, that keeps a chunk of float32 values within
:data:`MAX_CHUNK_BYTES` — so a chunk on a grid larger than its tile lands
between a quarter of that and all of it (about 2–8 MB, 5 MB for KMSA's
surface grid). A grid smaller than the tile is one tile.
"""

from __future__ import annotations

#: Bytes per value: the store holds float32, NaN for nodata.
VALUE_BYTES = 4

#: The most one chunk may hold, uncompressed.
MAX_CHUNK_BYTES = 8 * 1024 * 1024


def chunk_shape(*, steps: int, height: int, width: int) -> tuple[int, int, int, int]:
    """The chunk of a forecast store over a ``height × width`` grid whose runs
    have ``steps`` steps: ``(1, steps, tile_h, tile_w)``.

    >>> chunk_shape(steps=76, height=224, width=274)   # KMSA surface: about 5 MB
    (1, 76, 128, 128)
    """
    if min(steps, height, width) < 1:
        raise ValueError(f"A chunk needs at least one step and one cell, not {steps} × {height} × {width}.")
    side = 1
    while steps * (side * 2) ** 2 * VALUE_BYTES <= MAX_CHUNK_BYTES:
        side *= 2
    return (1, steps, min(side, height), min(side, width))
