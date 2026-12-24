from django.db import models
from django_extensions.db.fields import AutoSlugField
from django_extensions.db.models import TimeStampedModel
from wagtail.admin.panels import FieldPanel
from wagtail.search import index
from wagtail.search.index import Indexed

from georiva.organisations.lookups import SHARED_REFERENCE_DATA

from .download_access import download_access_field


class Topic(Indexed, TimeStampedModel):
    """
    Thematic topic for classifying Catalogs

    Shared reference data: curated once for the instance and read by every
    organisation, so deliberately not org-scoped (decision #259).
    """

    ORGANISATION_LOOKUP = SHARED_REFERENCE_DATA
    name = models.CharField(max_length=100, unique=True)
    slug = AutoSlugField(populate_from="name", unique=True, editable=False)
    description = models.TextField(blank=True)
    icon = models.CharField(max_length=50, blank=True, help_text="Bootstrap Icons class e.g. bi-thermometer-half")
    sort_order = models.PositiveIntegerField(default=0)

    search_fields = [
        index.SearchField("name"),
    ]

    class Meta:
        ordering = ["sort_order", "name"]
        verbose_name = "Topic"
        verbose_name_plural = "Topics"

    def __str__(self):
        return self.name

    panels = [
        FieldPanel("name"),
        FieldPanel("description"),
        FieldPanel("icon"),
        FieldPanel("sort_order"),
    ]


class Catalog(Indexed, TimeStampedModel):
    """
    A data source that produces multiple collections.

    Examples: GFS, CHIRPS, ERA5, MSG

    This is an organizational grouping - it defines how data is ingested

    A Catalog is the tenancy root of the data tree: everything beneath it
    (Collection, Variable, Item, Asset, DataFeed, upload configs, zonal stats)
    belongs to the catalog's organisation transitively through the FK chain,
    and carries no organisation FK of its own.
    """

    # The tenancy root: everything beneath declares the path that reaches this
    # field. See organisations/access.py.
    ORGANISATION_LOOKUP = "organisation"

    organisation = models.ForeignKey(
        "organisations.Organisation",
        on_delete=models.CASCADE,
        related_name="catalogs",
        help_text="The organisation that owns this catalog and everything under it.",
    )
    name = models.CharField(max_length=255)
    # Unique per organisation, not globally: two institutions may each run a
    # catalog called `forecast`. The organisation slug is the first segment of
    # every storage key, so the pair stays unambiguous on disk too.
    slug = models.SlugField(max_length=100)
    description = models.TextField(blank=True)

    # Provider information
    provider = models.CharField(max_length=255, blank=True)
    provider_url = models.URLField(blank=True)
    license = models.CharField(max_length=255, blank=True)

    topics = models.ManyToManyField(
        "georivacore.Topic", blank=True, related_name="catalogs", help_text="Thematic topics for this catalog."
    )

    # Source file format
    class FileFormat(models.TextChoices):
        GRIB = "grib2", "GRIB/GRIB2"
        NETCDF = "netcdf", "NetCDF"
        GEOTIFF = "geotiff", "GeoTIFF"
        ZARR = "zarr", "ZARR"

    class ClipMode(models.TextChoices):
        NONE = "none", "No clipping"
        BBOX = "bbox", "Bounding box only"
        MASK = "mask", "Precise geometry mask"
        DISPLAY = "display", "Bounding box, masked on the map only"

    file_format = models.CharField(max_length=20, choices=FileFormat.choices)
    archive_source_files = models.BooleanField(default=False, help_text="Should archive source files")
    is_active = models.BooleanField(default=True)
    # Who may take this catalog's files: the root of the Download access chain
    # (ADR 0057 §1). Read through ``georiva.downloads.access``, never directly.
    download_access = download_access_field()

    boundary = models.ForeignKey(
        "adminboundarymanager.AdminBoundary",
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        help_text="Boundary to clip data to",
    )
    # Which boundary this catalog was clipped to, where that row has been deleted
    # (``core.boundaries.identity_of``). Null where none was: a clip mode with
    # neither this nor a boundary is a catalog that never chose one.
    lost_boundary = models.JSONField(null=True, blank=True, editable=False)
    clip_mode = models.CharField(
        max_length=20,
        choices=ClipMode.choices,
        default=ClipMode.MASK,
        help_text=(
            "How to apply boundary clipping. 'Precise geometry mask' blanks everything outside the "
            "boundary in the stored data. 'Bounding box, masked on the map only' stores the full "
            "bounding box and crops only what the tile server draws, so every other consumer "
            "still gets complete data."
        ),
    )

    # The admin header search uses autocomplete() (partial/as-you-type
    # matching) whenever any AutocompleteField exists, and autocomplete()
    # only looks at autocomplete fields — so we must declare BOTH name and
    # collection names as AutocompleteFields for partial search to reach
    # them. SearchFields are kept for the full-word search path.
    search_fields = [
        index.SearchField("name"),
        index.AutocompleteField("name"),
        index.SearchField("get_collection_names"),
        index.AutocompleteField("get_collection_names"),
        # The admin search runs through the search backend rather than the ORM,
        # and a backend can only honour a filter on a field it indexes. Without
        # this the org-scoped queryset the listing hands it raises — which is the
        # right failure, but the search box is meant to work.
        index.FilterField("organisation"),
    ]

    class Meta:
        ordering = ["name"]
        verbose_name_plural = "Catalogs"
        constraints = [
            models.UniqueConstraint(
                fields=["organisation", "slug"],
                name="unique_catalog_slug_per_organisation",
            ),
        ]

    def __str__(self):
        return self.name

    def save(self, *args, **kwargs):
        # Choosing a boundary, or not to clip, settles the loss of the one before.
        if self.lost_boundary and (self.boundary_id is not None or self.clip_mode == self.ClipMode.NONE):
            from georiva.core.boundaries import revive_files_of

            revive_files_of(self)
            self.lost_boundary = None
            if kwargs.get("update_fields") is not None:
                kwargs["update_fields"] = {*kwargs["update_fields"], "lost_boundary"}
        super().save(*args, **kwargs)

    def clean(self):
        super().clean()
        # A change of Download access must fit the assets bucket policy (ADR 0057 §6).
        from georiva.downloads.bucket_policy import measure_change

        measure_change(self)

    @property
    def storage_prefix(self) -> str:
        """``{org}/{catalog}`` — the first two segments of every key holding this
        catalog's data, on every bucket. The single place that ordering is
        spelled out, so path-building and prefix scans cannot drift apart."""
        return f"{self.organisation.slug}/{self.slug}"

    def get_collection_names(self):
        """Space-joined collection names, indexed so the admin header search
        can find a catalog by the name of any collection it contains.

        Kept fresh by a post_save/post_delete signal on Collection that
        reindexes the parent catalog (see core/apps.py)."""
        return " ".join(self.collections.values_list("name", flat=True))
