"""
GeoRiva Item and Asset Models

Item: a spatiotemporal entry in a Collection — a plain table (ADR 0047)
Asset: Individual files associated with an Item, linked to Variables
"""

from django.db import models, transaction
from django.utils.functional import cached_property
from django.utils.translation import gettext_lazy as _
from django_extensions.db.models import TimeStampedModel
from modelcluster.fields import ParentalKey
from modelcluster.models import ClusterableModel
from wagtail.models import Orderable

from georiva.core import raster_crs
from georiva.core.grids import Grid, extent_of
from georiva.core.lead_times import lead_label
from georiva.core.utils import iso_utc_z, utc_label

from .base import AbstractAsset, AbstractSpatialItem, HarvestProvenance

# =============================================================================
# Custom Manager
# =============================================================================


class ItemQuerySet(models.QuerySet):
    def drawable_for(self, variable):
        """These items, narrowed to those holding an asset Titiler can draw for
        ``variable`` — a COG, or a Store asset read from its store.

        The one spelling of "a map of this variable can show this item": the
        preview's latest and neighbouring items and a run's per-variable valid
        times (#896) all ask it. Both conditions sit in one ``filter`` so they
        hold of the *same* asset, never a drawable asset of another variable.
        """
        from georiva.core.storage.asset_location import drawable_q

        return self.filter(
            drawable_q("assets__"),
            collection_id=variable.collection_id,
            assets__variable=variable,
        ).distinct()

    def delete_locked(self):
        """Delete these Items once no Asset is being recorded for them (#704).

        Django deletes an Item by collecting its Assets first, then deleting
        them, then the Item; an Asset committed in between names no Item and
        fails the delete at commit. Locking the Items before collecting waits
        out the writer, which holds the Item's row while it records
        (``AssetMaterializer.record_cog``), so its Asset is collected too.
        The filter is asked again by the delete, of the rows locked.
        """
        with transaction.atomic(using=self.db):
            locked = list(self.select_for_update(of=("self",)).values_list("pk", flat=True))
            return self.filter(pk__in=locked).delete()


class ItemManager(models.Manager.from_queryset(ItemQuerySet)):
    """Custom manager for Item with common query patterns."""

    def for_collection(self, collection):
        """Get items for a collection, ordered by time descending."""
        return self.filter(collection=collection).order_by("-time")

    def latest(self, collection=None):
        """Get the most recent item."""
        qs = self.all()
        if collection:
            qs = qs.filter(collection=collection)
        return qs.order_by("-time").first()

    def recent_reference_times(self, collection, limit):
        """The newest ``limit`` run reference times in ``collection``, newest first.

        The first half of answering "which runs may I show?" without reading a
        row per lead time: there is one item per ``(reference_time, time)``, so
        a caller that wants runs must ask for runs (issue #600).
        """
        return list(
            self.filter(collection=collection, reference_time__isnull=False)
            .order_by("-reference_time")
            .values_list("reference_time", flat=True)
            .distinct()[:limit]
        )

    def valid_times_by_run(self, collection, reference_times):
        """Each named run's valid times as ISO strings, oldest first, keyed by run.

        One query for a caller that has already decided which runs it will
        answer for — the EDR document's run window and the runs route's opt-in
        valid times are the same question asked of two routes (issue #600). A
        run whose items have not arrived yet maps to an empty list rather than
        going missing, so a caller can serve every key it promised.
        """
        times = {reference_time: [] for reference_time in reference_times}
        if not reference_times:
            return times
        rows = (
            self.filter(collection=collection, reference_time__in=reference_times)
            .order_by("reference_time", "time")
            .values_list("reference_time", "time")
        )
        for reference_time, time in rows:
            times.setdefault(reference_time, []).append(time.isoformat())
        return times

    def drawn_steps_by_run(self, variable, reference_times) -> dict:
        """Each named run's steps that a map of ``variable`` can show, oldest first,
        keyed by run: valid time as an ISO string → data version (#896, #1080).

        Fewer than :meth:`valid_times_by_run` may give: a run-total accumulation
        has no step 0. The version is the second half of a texture's ``v=``, of
        the asset ``addresses.py`` writes it from and Titiler is told of. One
        query, as there.
        """
        from georiva.core.machine_plane.addresses import data_version_token

        steps = {reference_time: {} for reference_time in reference_times}
        if not reference_times:
            return steps
        rows = (
            self.filter(reference_time__in=reference_times)
            .drawable_for(variable)
            .order_by("reference_time", "time", "assets__sort_order")
            .values_list("reference_time", "time", "assets__modified", "assets__checksum")
        )
        for reference_time, time, modified, checksum in rows:
            # The first of a step's assets, as `addresses.py` takes it.
            steps[reference_time].setdefault(time.isoformat(), data_version_token(modified, checksum))
        return steps

    def latest_for_variable(self, variable):
        """The item a preview of ``variable`` should show: newest run, earliest
        horizon.

        Plain ``-time`` ordering answers the wrong question on a forecast feed.
        Its newest valid time is the *furthest* horizon — a ten-day-out field —
        so an operator judging a style against it is judging a guess, not the
        weather. The newest ``reference_time`` therefore decides first and the
        earliest valid time within that run decides second; a collection whose
        items carry no reference time degenerates to the newest valid time,
        which for observations is the same question correctly answered.

        Only items carrying an asset Titiler can draw for this variable are
        candidates — a COG, or a Store asset read from its store: the encoded
        texture is derived from it and nothing else can stand in.
        """
        candidates = self.drawable_for(variable)
        latest_ref = (
            candidates.filter(reference_time__isnull=False)
            .order_by("-reference_time")
            .values_list("reference_time", flat=True)
            .first()
        )
        if latest_ref is not None:
            return candidates.filter(reference_time=latest_ref).order_by("time").first()
        return candidates.order_by("-time").first()

    def neighbour_for_variable(self, variable, item, direction):
        """The item before or after ``item`` in a preview of ``variable``, or None.

        The same candidates :meth:`latest_for_variable` draws from, ordered by
        valid time and held to ``item``'s own run: a forecast feed repeats a
        valid time once per run that predicted it, so stepping across runs would
        repeat times and jump between forecasts. A feed with no reference times
        is one long run in time order.
        """
        return self._neighbour(self.drawable_for(variable), item, direction)

    def neighbour_shown(self, item, direction):
        """The item before or after ``item`` on its public page, or None: by the
        rule of :meth:`neighbour_for_variable`, among the collection's items with
        an asset of any active variable to show, as that page switches variable in
        place.
        """
        from georiva.core.storage.asset_location import showable_q

        shown = Asset.objects.filter(showable_q(), item=models.OuterRef("pk"), variable__is_active=True)
        candidates = self.filter(models.Exists(shown), collection_id=item.collection_id)
        return self._neighbour(candidates, item, direction)

    @staticmethod
    def _neighbour(candidates, item, direction):
        """The one of ``candidates`` before or after ``item`` in its run."""
        if direction not in ("prev", "next"):
            raise ValueError(f"direction must be 'prev' or 'next', not {direction!r}")
        if item.reference_time is not None:
            candidates = candidates.filter(reference_time=item.reference_time)
        else:
            candidates = candidates.filter(reference_time__isnull=True)
        if direction == "next":
            later = models.Q(time__gt=item.time) | models.Q(time=item.time, pk__gt=item.pk)
            return candidates.filter(later).order_by("time", "pk").first()
        earlier = models.Q(time__lt=item.time) | models.Q(time=item.time, pk__lt=item.pk)
        return candidates.filter(earlier).order_by("-time", "-pk").first()

    def latest_forecast_run(self, collection):
        """Get items from the latest forecast run."""
        latest_ref = (
            self.filter(collection=collection, reference_time__isnull=False)
            .order_by("-reference_time")
            .values("reference_time")
            .first()
        )
        if latest_ref:
            return self.filter(collection=collection, reference_time=latest_ref["reference_time"]).order_by("time")
        return self.none()

    def in_time_range(self, start, end, collection=None):
        """Get items within a time range."""
        qs = self.filter(time__gte=start, time__lte=end)
        if collection:
            qs = qs.filter(collection=collection)
        return qs.order_by("time")

    def valid_at(self, valid_time, collection=None):
        """Get items valid at a specific time."""
        qs = self.filter(time=valid_time)
        if collection:
            qs = qs.filter(collection=collection)
        return qs.order_by("-reference_time")

    def with_assets(self):
        """Prefetch assets for efficiency."""
        return self.prefetch_related("assets", "assets__variable")


class Item(AbstractSpatialItem, HarvestProvenance, TimeStampedModel, ClusterableModel):
    """
    A single spatiotemporal entry in a Collection.

    A plain table with a primary key, not a hypertable: its reads name a
    collection, not a time window, and a hypertable's planning cost on every
    query bought nothing (ADR 0047). ``time`` is the valid time.

    Spatial/raster fields (source_file, bounds, raster_bounds, geometry, width, height,
    resolution_x/y, crs, properties) are inherited from AbstractSpatialItem. They say what is true of
    all its Assets (``core.grids``): where they are on several grids, only ``bounds``, which covers them.
    """

    # Excluded from Wagtail's reference index: an Item is machine-generated data
    # written on every ingestion/derivation, not editorial content whose usage or
    # delete-protection matters. Snippet registration would otherwise enrol it,
    # making every save run update_reference_index_task inline in the pipeline
    # workers. See core/test_reference_index_exclusion.py.
    wagtail_reference_index_ignore = True

    ORGANISATION_LOOKUP = "collection__catalog__organisation"

    objects = ItemManager()

    collection = models.ForeignKey(
        "georivacore.Collection",
        on_delete=models.CASCADE,
        related_name="items",
        db_index=False,  # (collection, time) leads with it
    )

    # Time dimensions
    # valid time: what time the data represents
    time = models.DateTimeField()
    reference_time = models.DateTimeField(
        null=True,
        blank=True,
        help_text=_("When data was produced (model run time for forecasts)"),
    )

    class Meta:
        ordering = ["-time"]
        constraints = [
            models.UniqueConstraint(
                fields=["collection", "time"],
                name="unique_time_per_collection",
                condition=models.Q(reference_time__isnull=True),
            ),
            models.UniqueConstraint(
                fields=["collection", "time", "reference_time"],
                name="unique_time_collection_reference",
                condition=models.Q(reference_time__isnull=False),
            ),
        ]
        indexes = [
            # Also serves ``collection = …`` alone, and ``-time`` by a backward scan.
            models.Index(fields=["collection", "time"]),
            models.Index(fields=["collection", "reference_time", "time"]),
            # A STAC search over several collections pages newest first, by a backward scan (#1082).
            models.Index(fields=["time", "id"], name="item_time_id"),
        ]

    def __str__(self):
        return f"{self.collection.slug} @ {self.time}"

    # =========================================================================
    # Time Properties
    # =========================================================================

    @property
    def valid_time(self):
        """Alias for the ``time`` field."""
        return self.time

    @property
    def horizon(self):
        """Forecast horizon as timedelta."""
        if self.reference_time is not None:
            return self.time - self.reference_time
        return None

    @property
    def horizon_hours(self):
        """Forecast horizon in hours: 0.0 at the run's first step, a fraction where steps are
        minutes apart, None for an item of no run. To show it, use ``lead_label``."""
        if self.horizon is not None:
            return self.horizon.total_seconds() / 3600
        return None

    @property
    def lead_label(self) -> str:
        """The horizon as people read it ("+6h", "+30min"), or "" for an item of no run."""
        return lead_label(self.horizon) if self.horizon is not None else ""

    @property
    def is_forecast(self):
        """True if this is forecast data (has reference_time)."""
        return self.reference_time is not None

    # =========================================================================
    # Asset Access Helpers
    # =========================================================================

    def get_asset(self, variable_slug: str) -> "Asset":
        """Get asset for a specific variable."""
        return self.assets.filter(variable__slug=variable_slug).first()

    def get_asset_by_role(self, role: str) -> "Asset":
        """Get asset by role."""
        return self.assets.filter(roles__contains=[role]).first()

    @property
    def data_assets(self):
        """Get all data assets."""
        return self.assets.filter(roles__contains=["data"])

    @property
    def time_iso(self) -> str:
        """ISO 8601 UTC string with Z suffix, for use in API URLs and templates."""
        return iso_utc_z(self.time)

    @property
    def reference_time_iso(self) -> str | None:
        """ISO 8601 UTC string with Z suffix for reference_time, or None."""
        if self.reference_time:
            return iso_utc_z(self.reference_time)
        return None

    # The resolutions whose valid time is a date; any other, or none, has a time of day.
    _DATE_FORMATS = {
        "daily": "%d %b %Y",
        "pentadal": "%d %b %Y",
        "dekadal": "%d %b %Y",
        "monthly": "%b %Y",
        "sub_seasonal": "%d %b %Y",
        "seasonal": "%b %Y",
        "annual": "%Y",
        "climatology": "%b %Y",
    }
    _TIME_FORMAT = "%d %b %Y %H:%M"

    @property
    def grid_bounds(self) -> list | None:
        """The edges, in ``crs``, of the grid all its Assets share: with ``width`` and ``height``, where each cell
        is. ``bounds`` is only the extent recorded for the catalog, cut to -180..180 and -90..90.

        Where they are on several grids there is no such grid, ``width`` and ``height`` are ``None``, and this is
        only ``bounds``. ``Asset.grid`` says where one Asset's cells are."""
        return self.raster_bounds or self.bounds

    @property
    def crs_label(self) -> str:
        """``crs`` as a page shows it: the code, or the name in the WKT of one without a code. Of Assets in
        several, each one's, in the order the collection's are named."""
        if self.crs:
            return raster_crs.label(self.crs)
        recorded = sorted({asset.crs for asset in self.assets.all() if asset.crs}, key=raster_crs.in_order)
        several = dict.fromkeys(map(raster_crs.label, recorded))
        return ", ".join(several) or raster_crs.label("")

    @property
    def calendar_slot(self) -> tuple[dict, list] | None:
        """``(slot, baseline)`` of an Item that is one calendar slot over a baseline — a normal (ADR 0066
        §17) — or ``None``. Such an Item is of no one date: its ``time`` is a storage key only."""
        from georiva.geoprocessing import slots

        properties = self.properties or {}
        slot, baseline = properties.get("georiva:slot"), properties.get("georiva:baseline")
        if not slots.is_slot(slot) or not isinstance(baseline, list) or len(baseline) != 2:
            return None
        return slot, baseline

    def _slot_label(self) -> str | None:
        from georiva.geoprocessing import slots

        found = self.calendar_slot
        return slots.label(*found) if found else None

    def display_time(self, time_resolution: str = "") -> str:
        """
        Format valid_time according to the collection's time resolution; a calendar slot's
        Item as its slot over its baseline ("December, 1991–2020").
        """
        return self._slot_label() or self.time.strftime(self._DATE_FORMATS.get(time_resolution, self._TIME_FORMAT))

    def display_time_utc(self, time_resolution: str = "") -> str:
        """:meth:`display_time`, saying its time of day, where it has one, is UTC's."""
        label = self.display_time(time_resolution)
        if self.calendar_slot or time_resolution in self._DATE_FORMATS:
            return label
        return f"{label} UTC"

    @property
    def time_label(self) -> str:
        """Its time as the admin's tables show it, ``2026-03-01 06:00 UTC``; a calendar slot's Item as its slot over
        its baseline, which is what it is of."""
        return self._slot_label() or utc_label(self.time)

    @property
    def display_reference_time_utc(self) -> str | None:
        """The model run, or ``None``. With its hour whatever the resolution: a model runs several times a day."""
        return self.reference_time and f"{self.reference_time.strftime(self._TIME_FORMAT)} UTC"


class Asset(AbstractAsset, HarvestProvenance, TimeStampedModel, Orderable):
    """
    A stored data file for a specific Variable within an Item.

    Links Item (when/where) to Variable (what) with the actual file (href).

    File/classification/stats fields and the Role/Format enums are inherited
    from AbstractAsset; only the relations live here.
    """

    ORGANISATION_LOOKUP = "item__collection__catalog__organisation"

    # Parent Item
    item = ParentalKey(
        Item,
        on_delete=models.CASCADE,
        related_name="assets",
    )

    # Link to Variable (carries units, styling, visualization config)
    variable = models.ForeignKey(
        "georivacore.Variable",
        on_delete=models.CASCADE,
        related_name="assets",
    )

    # Kept beside the harvest Provenance, and like it outlives the feed (ADR 0044 §3).
    store_array = models.CharField(
        max_length=255,
        blank=True,
        default="",
        editable=False,
        help_text=_(
            "For a Store asset: the full path, in the upstream store its href names, of the array it is a "
            "slice of. Which slice is its item's reference time and valid time."
        ),
    )
    store_selection = models.JSONField(
        default=dict,
        blank=True,
        editable=False,
        help_text=_(
            "For a Store asset whose array has extra axes — ensemble members, statistics, levels: the value of "
            "each it is read at, by the axis's name. Empty for an array with none."
        ),
    )

    class Meta:
        ordering = ["sort_order"]
        constraints = [
            models.UniqueConstraint(fields=["item", "variable", "format"], name="unique_format_per_variable_per_item"),
        ]
        indexes = [
            models.Index(fields=["item"]),
            models.Index(fields=["item", "variable"]),
        ]

    def __str__(self):
        return f"{self.item} / {self.variable.slug} - {self.format}"

    # =========================================================================
    # Where it is (core.grids)
    # =========================================================================

    @property
    def grid(self) -> Grid | None:
        """Where the cells of its raster are, or ``None`` where that is not recorded: not a raster, or a Remote or
        Store asset, whose own file says it. One written before it was recorded has its Item's, when they are of one
        size."""
        if self.format not in (self.Format.COG, self.Format.GEOTIFF):
            return None
        if self.raster_bounds:
            if not (self.width and self.height):
                return None
            return Grid(tuple(self.raster_bounds), self.crs or "EPSG:4326", self.width, self.height)
        item = self.item
        if self.location.is_remote or not (item.width and item.height and item.grid_bounds):
            return None
        if self.width and (self.width, self.height) != (item.width, item.height):
            return None
        return Grid(tuple(item.grid_bounds), item.crs or "EPSG:4326", item.width, item.height)

    @property
    def extent(self) -> list | None:
        """The area it covers, in longitude and latitude: a map lays its texture there. Its Item's where it is not
        recorded."""
        if self.raster_bounds:
            return extent_of(self.raster_bounds, self.crs)
        return self.item.bounds

    # =========================================================================
    # Properties from Variable (convenience accessors)
    # =========================================================================

    @property
    def name(self):
        return self.variable.name

    @property
    def unit(self):
        return self.variable.unit.symbol if self.variable.unit else ""

    # =========================================================================
    # Format checks
    # =========================================================================

    @property
    def is_visual(self) -> bool:
        return self.format in (self.Format.PNG, self.Format.WEBP, self.Format.JPEG)

    @property
    def is_data(self) -> bool:
        return self.format in (self.Format.COG, self.Format.GEOTIFF, self.Format.ZARR)

    @property
    def is_cog(self) -> bool:
        return self.format == self.Format.COG

    @property
    def is_zarr(self) -> bool:
        return self.format == self.Format.ZARR

    @property
    def is_drawable(self) -> bool:
        """Whether Titiler can draw this asset — a COG or a Store asset (#686).
        Its queryset half is ``storage.asset_location.drawable_q``."""
        return self.location.is_drawable

    @property
    def is_shapes(self) -> bool:
        """Whether this is a GeoJSON in our bucket that the page draws itself (ADR 0067).
        Its queryset half is ``storage.asset_location.shapes_q``."""
        return self.location.is_shapes

    @property
    def is_showable(self) -> bool:
        """Whether a page can show this asset: Titiler draws it, or it is Shapes (ADR 0067).
        Its queryset half is ``storage.asset_location.showable_q``."""
        return self.location.is_showable

    # =========================================================================
    # Extra fields accessors
    # =========================================================================

    @property
    def overviews(self):
        """For COG: overview levels."""
        return self.extra_fields.get("overviews", [])

    @property
    def compression(self):
        """For COG: compression method."""
        return self.extra_fields.get("compression")

    @property
    def nodata(self):
        """Nodata value."""
        return self.extra_fields.get("nodata")

    # =========================================================================
    # URL Generation
    # =========================================================================
    @property
    def location(self):
        """Where this asset's bytes are: our bucket, or upstream (ADR 0043 §1)."""
        from georiva.core.storage.asset_location import AssetLocation

        return AssetLocation(self.href, self.format)

    @property
    def store_vector(self):
        """For a vector Variable's Store asset, the two arrays it is computed
        from and which quantity of them it is (a ``VectorComponents``, ADR 0048);
        ``None`` for any other asset. Such an asset names no array of its own."""
        if self.store_array or not self.location.is_store:
            return None
        return self.variable.vector_components

    @cached_property
    def url(self) -> str:
        """The URL a consumer is given for this asset's file.

        The Download gate's when its Download access is Restricted (ADR 0057 §5);
        otherwise the bucket URL, or the upstream href itself for a Remote asset.
        """
        from georiva.downloads.access import asset_public_url

        return asset_public_url(self)

    @property
    def preview_url(self) -> str:
        """TiTiler preview URL for this asset."""
        from georiva.core.machine_plane import titiler_preview_url

        return titiler_preview_url(self.item, self.variable)
