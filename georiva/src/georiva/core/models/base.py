"""
Abstract STAC base models: the **non-relational** fields of ``Collection``,
``Item`` and ``Asset`` (``Item`` is one row per timestep, a plain table — ADR 0047).

The relational fields stay on the concrete models, as do their ``Meta``, panels
and methods. There was once a second, staging tier built on these too; it is
gone (ADR 0066 §8).
"""

from django.contrib.postgres.fields import ArrayField
from django.db import models
from django.utils.translation import gettext_lazy as _


class AbstractCollection(models.Model):
    """Non-relational fields of a Collection."""

    slug = models.SlugField(max_length=100)
    name = models.CharField(max_length=200)
    description = models.TextField(blank=True)

    # Spatial extent (auto-updated)
    bounds = ArrayField(
        models.FloatField(),
        size=4,
        null=True,
        blank=True,
    )
    # Of ``bounds``, so longitude and latitude whatever the rasters are in: theirs is each Item's to say
    # (``core.raster_crs``).
    crs = models.CharField(max_length=50, default="EPSG:4326")

    class Meta:
        abstract = True

    def __str__(self):
        return self.slug


class AbstractSpatialItem(models.Model):
    """Non-relational spatial/raster fields of an Item."""

    # Source tracking — convention: "{bucket}:{file_path}".
    source_file = models.CharField(
        max_length=500,
        blank=True,
        db_index=True,
        help_text=_("Original source file path"),
    )

    # Spatial metadata. Written by ``core.grids.settle``: what is true of all the Item's Assets, each of which
    # says its own grid.
    bounds = ArrayField(
        models.FloatField(),
        size=4,
        null=True,
        blank=True,
        help_text=_("Bounding box [west, south, east, north] in longitude and latitude"),
    )
    raster_bounds = ArrayField(
        models.FloatField(),
        size=4,
        null=True,
        blank=True,
        help_text=_("The raster's own edges [west, south, east, north] in its CRS, where the bounding box differs"),
    )
    geometry = models.JSONField(
        null=True,
        blank=True,
        help_text=_("GeoJSON geometry for non-rectangular footprints"),
    )

    # Raster dimensions, where all the Assets are on one grid; else empty.
    width = models.IntegerField(null=True, blank=True)
    height = models.IntegerField(null=True, blank=True)
    resolution_x = models.FloatField(null=True, blank=True)
    resolution_y = models.FloatField(null=True, blank=True)
    # The raster's: a code, or its WKT where it has none. ``bounds`` are longitude and latitude whatever it is.
    # Empty where nobody has said (a Remote Item whose Upstream states none, until its file is read here), and
    # where the Assets are in several.
    crs = models.TextField(default="EPSG:4326")

    # Flexible metadata
    properties = models.JSONField(default=dict, blank=True)

    class Meta:
        abstract = True


class AbstractAsset(models.Model):
    """
    Non-relational fields of an Asset. The ``item`` parent and ``variable`` FK
    stay on the concrete model.
    """

    class Role(models.TextChoices):
        DATA = "data", _("Data")
        VISUAL = "visual", _("Visual")
        THUMBNAIL = "thumbnail", _("Thumbnail")
        OVERVIEW = "overview", _("Overview")
        METADATA = "metadata", _("Metadata")
        SOURCE = "source", _("Source")  # raw acquisition artifact

    class Format(models.TextChoices):
        COG = "cog", _("Cloud-Optimized GeoTIFF")
        ZARR = "zarr", _("Zarr")
        GEOTIFF = "geotiff", _("GeoTIFF")
        NETCDF = "netcdf", _("NetCDF")
        GRIB2 = "grib2", _("GRIB2")
        PNG = "png", _("PNG")
        WEBP = "webp", _("WebP")
        JPEG = "jpeg", _("JPEG")
        JSON = "json", _("JSON")
        #: Areas a product drew (ADR 0066 §18): a FeatureCollection, a feature per level.
        GEOJSON = "geojson", _("GeoJSON")

    # File location
    href = models.CharField(
        max_length=500,
        help_text=_("Storage path or URL"),
    )
    media_type = models.CharField(
        max_length=100,
        blank=True,
        help_text=_("MIME type"),
    )

    # Classification
    roles = ArrayField(
        models.CharField(max_length=20, choices=Role.choices),
        default=list,
    )
    format = models.CharField(
        max_length=20,
        choices=Format.choices,
        blank=True,
    )

    # File metadata
    file_size = models.BigIntegerField(null=True, blank=True)
    checksum = models.CharField(max_length=64, blank=True)

    # Raster info. Where its cells are: read ``Asset.grid``, not these (``core.grids``).
    raster_bounds = ArrayField(
        models.FloatField(),
        size=4,
        null=True,
        blank=True,
        editable=False,
        help_text=_(
            "The outer edges [west, south, east, north], in its CRS, of its raster, or of the area its shapes were "
            "drawn over. Empty for a file that is not ours, and for one written before this was recorded."
        ),
    )
    crs = models.TextField(null=True, blank=True, editable=False, help_text=_("The CRS of those edges."))
    width = models.IntegerField(null=True, blank=True)
    height = models.IntegerField(null=True, blank=True)
    bands = models.IntegerField(null=True, blank=True, default=1)

    # Statistics (computed during processing)
    stats_min = models.FloatField(null=True, blank=True)
    stats_max = models.FloatField(null=True, blank=True)
    stats_mean = models.FloatField(null=True, blank=True)
    stats_std = models.FloatField(null=True, blank=True)

    # Format-specific fields
    extra_fields = models.JSONField(default=dict, blank=True)

    class Meta:
        abstract = True


class HarvestProvenance(models.Model):
    """The durable mark on a harvested row naming the Harvest feed that created it (ADR 0042 §7).

    Set once, when a harvest creates the row, and never rewritten: it survives
    Materialization as history, and it survives the feed. There is deliberately no
    database constraint and no cascade — deleting a feed leaves its rows with
    Provenance pointing nowhere, and they are then nobody's. So read
    ``harvested_by_id``; following the relation may find no feed.

    Null on every row a harvest did not create, and a row
    without it is in no Mirror's Jurisdiction, wherever its href points.
    """

    harvested_by = models.ForeignKey(
        "georivasources.DataFeed",
        null=True,
        blank=True,
        editable=False,
        on_delete=models.DO_NOTHING,
        db_constraint=False,
        related_name="+",
        help_text=_("The harvest feed that created this row, if one did."),
    )

    class Meta:
        abstract = True
