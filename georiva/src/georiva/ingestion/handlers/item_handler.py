"""
ItemHandler — get-or-create an Item record and keep its spatial fields current.
"""

import logging
from datetime import datetime
from typing import TYPE_CHECKING, Optional

from django.db import transaction
from django.db.models import F

from georiva.core.extent_recalculation import item_moved
from georiva.core.models import Collection, Item
from georiva.ingestion.utils import ensure_utc, grid_fields

if TYPE_CHECKING:
    from georiva.ingestion.models import FileIngestion

logger = logging.getLogger(__name__)


class ItemHandler:
    """
    Manages Item creation and spatial-field maintenance.

    One Item represents one (collection, valid_time, reference_time) tuple.
    On re-ingest the Item is updated rather than duplicated. Where it is follows
    its Assets, as each is recorded (``core.grids``): this file may write only some.
    """

    def get_or_create(
        self,
        *,
        collection: Collection,
        timestamp: datetime,
        reference_time: datetime | None,
        source_file: str,
        ingestion_log: Optional["FileIngestion"],
        bounds: tuple | list,
        width: int,
        height: int,
        crs: str,
    ) -> tuple[Item, bool]:
        """
        Return (item, created).

        ``bounds`` are the raster's own, in ``crs``; the Item records the extent
        they cover beside them. An Item that exists and holds Assets keeps what it
        says of them until this file's are recorded; one without any takes these.
        """
        ts_utc = ensure_utc(timestamp)
        ref_utc = ensure_utc(reference_time) if reference_time else None
        spatial = {
            **grid_fields(bounds, crs, width, height),
            "resolution_x": abs((bounds[2] - bounds[0]) / width) if width else 0,
            "resolution_y": abs((bounds[3] - bounds[1]) / height) if height else 0,
        }

        item, created = Item.objects.get_or_create(
            collection=collection,
            time=ts_utc,
            reference_time=ref_utc,
            defaults={"source_file": source_file, **spatial},
        )

        if created:
            # Counted as made, as a delete counts it out (``core.apps.on_item_delete``):
            # one deleted before its assets landed — an empty one, or one pruned
            # mid-ingest — leaves the count as it found it (#769).
            self.increment_collection_item_count(collection)
        else:
            logger.info("Item already exists for %s @ %s — updating assets", collection, ts_utc)
            if item.source_file != source_file:
                item.source_file = source_file
                item.save(update_fields=["source_file"])
            if any(getattr(item, name) != value for name, value in spatial.items()):
                self._place_if_empty(item, spatial)

        return item, created

    def _place_if_empty(self, item: Item, spatial: dict) -> None:
        """Give an Item no Asset speaks for the grid of the file that fills it now."""
        with transaction.atomic():
            # Read again under the lock: another file may have moved it since.
            row = Item.objects.select_for_update().filter(pk=item.pk).first()
            if row is None or row.assets.exists():
                return
            was = row.bounds
            for name, value in spatial.items():
                setattr(item, name, value)
            item.save(update_fields=list(spatial))
            item_moved(item, was)

    def increment_collection_item_count(self, collection: Collection) -> None:
        """Atomically increment Collection.item_count as a new Item is created."""
        Collection.objects.filter(pk=collection.pk).update(item_count=F("item_count") + 1)

    def delete_orphan(self, item: Item) -> None:
        """
        Delete an Item that ended up with no assets.

        Called by IngestionHandler when every variable in a timestamp fails
        to produce any output — keeps the catalog free of empty shells.

        Another file may share the Item and have written assets to it
        meanwhile; then it is no orphan and is kept (#704). The row lock waits
        out an Asset being recorded, which holds the Item's row meanwhile.
        """
        with transaction.atomic():
            if not Item.objects.select_for_update().filter(pk=item.pk).exists():
                return
            if item.assets.exists():
                logger.info("Item %s holds assets another file wrote — kept", item.pk)
                return
            logger.warning("No assets created for Item %s — deleting orphan item", item.pk)
            item.delete()
