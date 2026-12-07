"""How a Timeseries store is laid out (ADR 0058) — pure arithmetic, no I/O.

A forecast Collection's store holds one array per Variable, dimensioned
``reference_time × step × y × x``. One chunk spans one whole run's steps, so a
point series over a run is one chunk read, and a run is written as whole
chunks. The spatial tile is what is left to choose: the largest square,
doubling from one cell, that keeps a chunk of float32 values within
:data:`MAX_CHUNK_BYTES` — so a chunk on a grid larger than its tile lands
between a quarter of that and all of it (about 2–8 MB, 5 MB for KMSA's
surface grid). A grid smaller than the tile is one tile.

An admin may override the tile (#915): :func:`check_tile` says whether an
override can be used, and what is unwise about it; :func:`retiled` puts a tile
— the override, or the automatic one — on a chunk shape. Both work on any
chunk whose last two terms are the tile: the time extent before them (one run,
or one calendar period) is never the admin's to change.
"""

from __future__ import annotations

import math

#: Bytes per value: the store holds float32, NaN for nodata.
VALUE_BYTES = 4

#: The most one chunk may hold, uncompressed.
MAX_CHUNK_BYTES = 8 * 1024 * 1024

MB = 1024 * 1024

#: The range a chunk is aimed at; an override outside :data:`FAR_FROM_TARGET` is warned about.
TARGET_CHUNK_MB = (4, 8)
#: Half the low end, twice the high end: a chunk this far off reads or writes noticeably slower.
FAR_FROM_TARGET = (2 * MB, 16 * MB)


class ChunkOverrideInvalid(ValueError):
    """An overriding tile that cannot be used: empty, or larger than the grid."""


def chunk_shape(*, steps: int, height: int, width: int) -> tuple[int, int, int, int]:
    """The chunk of a forecast store over a ``height × width`` grid whose runs
    have ``steps`` steps: ``(1, steps, tile_h, tile_w)``.

    >>> chunk_shape(steps=76, height=224, width=274)   # KMSA surface: about 5 MB
    (1, 76, 128, 128)
    """
    if min(steps, height, width) < 1:
        raise ValueError(f"A chunk needs at least one step and one cell, not {steps} × {height} × {width}.")
    return (1, steps, *automatic_tile(steps, height=height, width=width))


def automatic_tile(time_extent: int, *, height: int, width: int) -> tuple[int, int]:
    """The largest power-of-two square tile keeping a chunk of ``time_extent``
    values per cell within :data:`MAX_CHUNK_BYTES`, clipped to the grid."""
    side = 1
    while time_extent * (side * 2) ** 2 * VALUE_BYTES <= MAX_CHUNK_BYTES:
        side *= 2
    return (min(side, height), min(side, width))


def retiled(shape, tile: tuple[int, int] | None, *, height: int, width: int) -> tuple[int, ...]:
    """``shape`` with its tile (its last two terms) replaced by ``tile`` — or,
    with no override, by the automatic tile for its time extent — clipped to
    the ``height × width`` grid. The time extent is kept as it is."""
    leading = tuple(int(term) for term in shape[:-2])
    if tile is None:
        tile = automatic_tile(math.prod(leading), height=height, width=width)
    return (*leading, min(int(tile[0]), height), min(int(tile[1]), width))


def check_tile(tile: tuple[int, int], *, time_extent: int | None, height: int | None, width: int | None) -> list[str]:
    """Whether ``tile`` can override a store's tile: raises
    :class:`ChunkOverrideInvalid` when it cannot, and returns warnings — empty
    when it is fine. ``time_extent`` is the values per cell one chunk holds
    (a run's steps, a period's); the grid and the time extent may not be known
    yet, and what is not known is not checked."""
    tile_height, tile_width = tile
    if tile_height < 1 or tile_width < 1:
        raise ChunkOverrideInvalid(f"A tile needs at least one cell each way, not {tile_height} × {tile_width}.")
    if height is not None and width is not None and (tile_height > height or tile_width > width):
        raise ChunkOverrideInvalid(f"A {tile_height} × {tile_width} tile is larger than the grid ({height} × {width}).")
    if not time_extent:
        return []
    size = time_extent * tile_height * tile_width * VALUE_BYTES
    low, high = FAR_FROM_TARGET
    if low <= size <= high:
        return []
    lowest, highest = TARGET_CHUNK_MB
    return [
        f"A {tile_height} × {tile_width} tile makes each chunk {size / MB:.2f} MB, far from the "
        f"{lowest}–{highest} MB aimed at: timeseries will read {'slower' if size > high else 'in many small pieces'}."
    ]
