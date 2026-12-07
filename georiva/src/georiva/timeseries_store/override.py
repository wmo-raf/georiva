"""An admin's override of a Timeseries store's chunk (#915, ADR 0058).

Admins do not normally choose chunk sizes: :mod:`.layout` does. A Collection
may override the spatial tile (``timeseries_tile_height`` × ``…_width``) and,
for a Collection without runs, the calendar period (``timeseries_chunk_period``,
read by the period layout). A forecast chunk's time extent is one run, always.

The override is checked against what is known of the store when it is saved:
its grid and the time extent of its chunk. Changing it marks the store stale
(``signals``); its next build rewrites it in the new shape (``writer.rewrite``)
while readers keep the snapshot they had.
"""

from __future__ import annotations

import math

from django.core.exceptions import ValidationError

from .layout import ChunkOverrideInvalid, check_tile

#: The Collection fields an override is made of; a change of any of them rewrites the store.
OVERRIDE_FIELDS = ("timeseries_tile_height", "timeseries_tile_width", "timeseries_chunk_period")


def tile_of(collection) -> tuple[int, int] | None:
    """The tile ``collection`` overrides its store's with, or None to let GeoRiva choose."""
    height, width = collection.timeseries_tile_height, collection.timeseries_tile_width
    if height is None or width is None:
        return None
    return (height, width)


def check_override(collection) -> list[str]:
    """Raise ValidationError (by field) for an override that cannot be used;
    return warnings for one that can but is unwise."""
    errors: dict[str, str] = {}
    if collection.timeseries_chunk_period and collection.is_forecast:
        errors["timeseries_chunk_period"] = (
            "A forecast collection's chunk spans one run; only a collection without runs has a period to choose."
        )
    height, width = collection.timeseries_tile_height, collection.timeseries_tile_width
    warnings: list[str] = []
    if (height is None) != (width is None):
        missing = "timeseries_tile_width" if width is None else "timeseries_tile_height"
        errors[missing] = "Give both the tile's height and its width, or neither."
    elif height is not None:
        grid, time_extent = _known_shape(collection)
        try:
            warnings = check_tile((height, width), time_extent=time_extent, height=grid[0], width=grid[1])
        except ChunkOverrideInvalid as exc:
            errors["timeseries_tile_height"] = str(exc)
    if errors:
        raise ValidationError(errors)
    return warnings


def _known_shape(collection) -> tuple[tuple[int | None, int | None], int | None]:
    """The grid ``(height, width)`` and chunk time extent known for ``collection``'s
    store: its own, once it has written; the newest asset's grid before that."""
    from .models import TimeseriesStore
    from .writer import grid_of

    store = TimeseriesStore.objects.filter(collection_id=collection.pk).first() if collection.pk else None
    if store is not None and store.chunk_shape:
        grid = grid_of(store)
        if grid is not None:
            return grid, math.prod(store.chunk_shape[:-2])
    return _newest_asset_grid(collection), None


def _newest_asset_grid(collection) -> tuple[int | None, int | None]:
    from georiva.core.models import Asset

    if not collection.pk:
        return (None, None)
    asset = (
        Asset.objects.filter(
            variable__collection=collection, format=Asset.Format.COG, width__isnull=False, height__isnull=False
        )
        .order_by("-item__time")
        .values_list("height", "width")
        .first()
    )
    return asset or (None, None)
