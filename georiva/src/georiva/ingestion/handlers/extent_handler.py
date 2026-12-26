"""
CollectionExtentHandler — expand a Collection's temporal and spatial extent.
"""

from datetime import datetime

from georiva.core.models import Collection


class CollectionExtentHandler:
    """Expands a Collection's temporal and spatial extent to include a new Item."""

    def expand(
        self,
        collection: Collection,
        timestamp: datetime,
        bounds: tuple | list,
    ) -> None:
        """
        Expand *collection* extent to include *timestamp* and *bounds*, an extent
        in longitude and latitude within -180..180 (``wgs84_extent``).

        Safe beside other workers writing the same collection (``Collection.widen_extent``).
        """
        collection.widen_extent(timestamp, timestamp, bounds)
