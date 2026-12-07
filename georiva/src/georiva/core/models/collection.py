from datetime import datetime

from django import forms
from django.contrib.postgres.fields import ArrayField
from django.db import models
from django_extensions.db.models import TimeStampedModel
from modelcluster.models import ClusterableModel
from wagtail.admin.forms import WagtailAdminModelForm
from wagtail.admin.panels import FieldPanel, InlinePanel, MultiFieldPanel, ObjectList, TabbedInterface, TitleFieldPanel

from georiva.core.widget import ConditionalCheckbox

from .base import AbstractCollection, HarvestProvenance
from .download_access import download_access_field

ADM_LEVEL_CHOICES = [
    (1, "Level 1"),
    (2, "Level 2"),
    (3, "Level 3"),
]


def default_adm_levels():
    return [1, 2]


class CollectionForm(WagtailAdminModelForm):
    boundary_stats_levels = forms.MultipleChoiceField(
        choices=ADM_LEVEL_CHOICES,
        widget=forms.CheckboxSelectMultiple,
        required=False,
        initial=[1, 2],
    )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        variables = self.formsets.get("variables")
        if variables is not None:
            # Swapped before the formset builds its forms (`forms` and
            # `empty_form` are lazy), so every row — and the blank row
            # "Add Variables" clones — is built from it.
            variables.form = _source_unit_locking_form(variables.form)
            if not self.instance.reads_variables_from_files:
                variables.form = _not_file_read_variable_form(variables.form, self.instance)

    def clean_boundary_stats_levels(self):
        # Convert list of strings → list of ints for the ArrayField
        return [int(v) for v in self.cleaned_data.get("boundary_stats_levels", [])]


#: The Variable fields that only say how to read a band out of an ingested file.
#: ``source_unit`` is not one: every Variable says what its bytes hold (ADR 0046 §8).
FILE_READ_VARIABLE_FIELDS = ("sources", "transform_type")


def _source_unit_locking_form(form_class):
    """`form_class` with ``source_unit`` read-only on a Variable that has an
    asset (ADR 0046 §8): it states what bytes that already exist hold, so only
    the Correct source unit action changes it. A disabled field ignores what is
    posted for it and keeps the stored value."""

    class SourceUnitLockingForm(form_class):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            field = self.fields.get("source_unit")
            variable = self.instance
            if field is None or not variable.source_unit_locked():
                return
            from django.urls import reverse
            from django.utils.html import format_html

            field.disabled = True
            field.help_text = format_html(
                "Locked: this variable has data stored in this unit. "
                'If the label is wrong, use <a href="{}">Correct source unit</a>.',
                reverse("variable_correct_source_unit", args=[variable.collection_id, variable.pk]),
            )

    return SourceUnitLockingForm


def _not_file_read_variable_form(form_class, collection):
    """`form_class` for a Variable of `collection`, whose Variables are not read
    from files: the file-reading fields are dropped, so their panels do not
    render and their stored values are left as they are.

    A new row's instance is not attached to its collection until the formset
    saves, so it is attached here — `Variable.clean()` asks the collection how
    its Variables are fed.

    A store collection's Variable keeps them: it may be a vector over two of
    the store's arrays, named as its u and v sources (ADR 0048)."""
    keeps_transform = collection.store_mapping() is not None

    class NotFileReadVariableForm(form_class):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            if not keeps_transform:
                for name in FILE_READ_VARIABLE_FIELDS:
                    self.fields.pop(name, None)
            if self.instance.collection_id is None:
                self.instance.collection = collection

    return NotFileReadVariableForm


def visible_visibilities(request):
    """The visibility tiers ``request`` sees *by membership*, most-open first.

    Narrower than :func:`visible_q` since ADR 0057 §3: a grantee sees a
    ``private`` collection their grant reaches, which no tuple of tiers can say.
    Core no longer reads it; it stays for plugins that filter their own rows by
    tier, which therefore show a grantee only what is public. New code asks
    :func:`visible_q` or :meth:`CollectionQuerySet.visible_to`.
    """
    from georiva.organisations.access import may_see_private

    if may_see_private(request):
        return (Collection.Visibility.PUBLIC, Collection.Visibility.PRIVATE)
    return (Collection.Visibility.PUBLIC,)


def visible_q(request, prefix=""):
    """The audience rule as a ``Q`` over collections, ``prefix`` naming the path to one.

    For the places that cannot take a queryset of collections — a filter across a
    relation (``prefix="collections__"``) or a ``Count(..., filter=...)`` — and
    must still agree with :meth:`CollectionQuerySet.visible_to`, which is this
    rule applied. It says nothing about ``is_active`` or ``internal``: that is
    :meth:`CollectionQuerySet.servable`'s, and a caller across a relation adds it.

    ``public`` goes to anyone. ``private`` goes to members of the organisation the
    request is served for, and to the holders of a live Download grant reaching
    something in that collection — only that collection (ADR 0057 §3, amending
    ADR 0014).
    """
    # Late imports: ``access`` reads the organisation models, and the grants live
    # in an app built on core; importing either while the core models are still
    # being defined would close that circle.
    from georiva.organisations.access import may_see_private

    public = models.Q(**{f"{prefix}visibility": Collection.Visibility.PUBLIC})
    private = models.Q(**{f"{prefix}visibility": Collection.Visibility.PRIVATE})
    if may_see_private(request):
        return public | private
    user = getattr(request, "user", None)
    if user is None or not user.is_authenticated:
        return public
    from georiva.downloads.models import DownloadGrant

    granted = DownloadGrant.objects.held_by(user).live().collections().values("pk")
    return public | (private & models.Q(**{f"{prefix}pk__in": granted}))


class CollectionQuerySet(models.QuerySet):
    """Query vocabulary shared by every surface that serves collections."""

    def servable(self):
        """Everything this instance is willing to serve to *somebody*.

        Two conditions that travel together everywhere — the collection is
        active and its catalog is active — plus the one tier that is never
        served to anyone: ``internal`` is a derivation intermediate, read by the
        engine as an input and published to nothing. It is not a private dataset
        with a small audience; it is not a dataset.

        On its own this is not an answer to "what may this caller see" — it is
        the set the audience filters below narrow. Callers want
        :meth:`visible_to`.
        """
        return self.filter(
            is_active=True,
            catalog__is_active=True,
            visibility__in=(Collection.Visibility.PUBLIC, Collection.Visibility.PRIVATE),
        )

    def public(self):
        """The collections this instance will serve to anybody who asks.

        Three conditions travel together everywhere — the collection is active,
        its catalog is active, and its visibility is public — and getting one of
        them wrong publishes a derivation intermediate or a retired dataset. They
        are written here once so STAC, EDR, the dataset pages and the analysis
        endpoints cannot drift apart on what "public" means.

        Deliberately says nothing about *whose* collections these are: tenancy is
        the caller's job, applied by wrapping this in ``scoped_queryset`` so the
        organisation filter stays visible at every call site (ADR 0011).
        """
        return self.servable().filter(visibility=Collection.Visibility.PUBLIC)

    def visible_to(self, request):
        """The collections ``request`` may be served, by tier and by audience.

        The seam every serving surface reaches for. ``public`` goes to anyone;
        ``private`` goes to authenticated members of the organisation the
        request is being served for and to the holders of a live Download grant
        reaching into that collection (ADR 0057 §3), and to nobody else;
        ``internal`` goes nowhere, granted or not. A caller who may not see a private collection does not get a
        403 out of this — the collection is simply absent from the queryset, so
        listings omit it and a fetch by name 404s, which is the whole point of
        the tier (#273).

        Like :meth:`public` it says nothing about *whose* rows these are: the
        organisation filter is still the caller's, applied by wrapping this in
        ``scoped_queryset`` (ADR 0011). Membership is decided by
        ``organisations.access``, one implementation shared with the admin.
        """
        return self.servable().filter(visible_q(request))


class Collection(AbstractCollection, HarvestProvenance, TimeStampedModel, ClusterableModel):
    """
    Groups one or more Variables.

    Examples:
        - gfs-temperature-2m (single variable)
        - gfs-wind-10m (wind_speed + wind_direction)
        - sentinel-vegetation (ndvi + nir + red)
    """

    base_form_class = CollectionForm

    objects = CollectionQuerySet.as_manager()

    ORGANISATION_LOOKUP = "catalog__organisation"

    class Visibility(models.TextChoices):
        PUBLIC = "public", "Public"  # served via STAC/EDR/pages/tiles to anyone
        PRIVATE = "private", "Private"  # served only to members of the owning org
        INTERNAL = "internal", "Internal"  # derivation intermediate — never served

    class TimeResolution(models.TextChoices):
        SUB_HOURLY = "sub_hourly", "Sub-Hourly"
        HOURLY = "hourly", "Hourly"
        THREE_HOURLY = "3hourly", "3-Hourly"
        SIX_HOURLY = "6hourly", "6-Hourly"
        TWELVE_HOURLY = "12hourly", "12-Hourly"
        DAILY = "daily", "Daily"
        PENTADAL = "pentadal", "Pentadal"
        DEKADAL = "dekadal", "Dekadal"
        MONTHLY = "monthly", "Monthly"
        SUB_SEASONAL = "sub_seasonal", "Sub-Seasonal"
        SEASONAL = "seasonal", "Seasonal"
        ANNUAL = "annual", "Annual"
        CLIMATOLOGY = "climatology", "Climatology"

    catalog = models.ForeignKey("georivacore.Catalog", on_delete=models.CASCADE, related_name="collections")

    # Identity (slug, name, description), spatial extent (bounds, crs)
    # are inherited from AbstractCollection.

    # Temporal extent (auto-updated)
    time_resolution = models.CharField(max_length=20, choices=TimeResolution.choices, blank=True)
    time_start = models.DateTimeField(null=True, blank=True, editable=False)
    time_end = models.DateTimeField(null=True, blank=True, editable=False)
    item_count = models.PositiveIntegerField(default=0, editable=False)

    # Status
    is_active = models.BooleanField(default=True)
    visibility = models.CharField(
        max_length=10,
        choices=Visibility.choices,
        default=Visibility.PUBLIC,
        help_text=(
            "Public collections are served via STAC/EDR/pages/tiles to anyone. "
            "Private collections are served only to signed-in members of this "
            "organisation, over a session or an API key, and are invisible to "
            "everybody else. Internal collections are derivation intermediates "
            "— read by the engine as inputs but never served."
        ),
    )
    # Download access (ADR 0057 §1): empty inherits the catalog's. A separate axis
    # from ``visibility``. Read through ``georiva.downloads.access``, never directly.
    download_access = download_access_field()

    # --- Forecast config ---
    is_forecast = models.BooleanField(
        default=False, help_text="Check if items represent forecast (future) data with a reference_time"
    )
    forecast_horizon_hours = models.PositiveIntegerField(
        null=True, blank=True, help_text="Max forecast horizon in hours (e.g. 240 for GFS)"
    )
    retain_past_forecasts = models.BooleanField(
        default=False,
        help_text="If checked, keep items whose valid_time is in the past. If False, a cleanup task prunes them.",
    )
    retain_latest_run_only = models.BooleanField(
        default=False, help_text="If checked, only keep items from the most recent reference_time run."
    )

    sort_order = models.PositiveIntegerField(default=0)

    # How timeseries are answered (ADR 0058): by reading each asset in the
    # window, or from a time-chunked Timeseries store GeoRiva keeps beside the
    # COGs, which stay the source of truth.
    class TimeseriesRoute(models.TextChoices):
        DIRECT = "direct", "Direct"
        FULL_ZARR = "full_zarr", "Full Zarr"

    timeseries_route = models.CharField(
        "Timeseries route",
        max_length=10,
        choices=TimeseriesRoute.choices,
        default=TimeseriesRoute.DIRECT,
        help_text=(
            "Direct reads a timeseries from each file in the requested window. Full Zarr also keeps a "
            "time-chunked copy of the values, written as each forecast run closes or, for a collection without "
            "runs, as each calendar period ends, so long series read fast; "
            "what the copy does not hold yet is still read directly."
        ),
    )

    # An advanced override of the Timeseries store's chunk (#915, ADR 0058).
    # Blank: GeoRiva chooses. The time extent of a forecast chunk is one run and
    # is not overridable; a Collection without runs may name its period.
    class TimeseriesChunkPeriod(models.TextChoices):
        DAY = "day", "Day"
        MONTH = "month", "Month"
        YEAR = "year", "Year"

    timeseries_tile_height = models.PositiveIntegerField(
        "Timeseries store tile height",
        null=True,
        blank=True,
        help_text=(
            "Advanced. The rows of the grid one chunk of the timeseries store spans. Leave blank, with the width, "
            "to let GeoRiva choose a tile that keeps each chunk about 4–8 MB. Changing it rewrites the store."
        ),
    )
    timeseries_tile_width = models.PositiveIntegerField(
        "Timeseries store tile width",
        null=True,
        blank=True,
        help_text="Advanced. The columns of the grid one chunk of the timeseries store spans.",
    )
    timeseries_chunk_period = models.CharField(
        "Timeseries store period",
        max_length=5,
        choices=TimeseriesChunkPeriod.choices,
        blank=True,
        default="",
        help_text=(
            "Advanced, for a collection without forecast runs: the calendar period one chunk of the timeseries "
            "store spans. Leave blank to let GeoRiva choose from the collection's cadence."
        ),
    )

    # Provenance (derivation): the recipe whose output this collection is, set
    # once, when a recipe or its product creates the row, and never rewritten —
    # the derivation counterpart of ``harvested_by``. Blank: no recipe made it.
    derived_by_recipe = models.CharField(
        max_length=100,
        blank=True,
        default="",
        editable=False,
        help_text="The type of the recipe that created this collection to hold its output, if one did.",
    )

    boundary_stats_levels = ArrayField(
        models.IntegerField(choices=ADM_LEVEL_CHOICES),
        blank=True,
        null=True,
        default=default_adm_levels,
        help_text=(
            "Administrative boundary levels for zonal statistics. "
            "1 = region, 2 = district, 3 = sub-district. "
            "Leave blank to disable. Stats are computed for all selected levels."
        ),
    )

    class Meta:
        unique_together = ["catalog", "slug"]
        ordering = ["catalog", "sort_order", "name"]

    def __str__(self):
        return f"{self.catalog.slug}/{self.slug}"

    def clean(self):
        super().clean()
        # A change of Download access must fit the assets bucket policy (ADR 0057 §6).
        from georiva.downloads.bucket_policy import measure_change

        measure_change(self)
        # An override of the Timeseries store's chunk must fit the store (#915).
        from georiva.timeseries_store.override import check_override

        self.timeseries_chunk_warnings = check_override(self)

    panels = [
        MultiFieldPanel(
            [
                TitleFieldPanel("name", placeholder=False),
                FieldPanel("catalog"),
                FieldPanel("description"),
            ],
            heading="Identity",
        ),
        MultiFieldPanel(
            [
                FieldPanel("bounds"),
                FieldPanel("crs"),
                FieldPanel("time_resolution"),
            ],
            heading="Extent",
        ),
        MultiFieldPanel(
            [
                FieldPanel("is_active"),
                FieldPanel("visibility"),
                FieldPanel("sort_order"),
            ],
            heading="Status",
        ),
        FieldPanel(
            "is_forecast",
            widget=ConditionalCheckbox(target_panel_id="panel-child-details-forecast_configuration-section"),
        ),
        MultiFieldPanel(
            [
                FieldPanel("forecast_horizon_hours"),
                FieldPanel("retain_past_forecasts"),
                FieldPanel("retain_latest_run_only"),
            ],
            heading="Forecast Configuration",
        ),
        FieldPanel(
            "boundary_stats_levels",
        ),
        FieldPanel("timeseries_route"),
        MultiFieldPanel(
            [
                FieldPanel("timeseries_tile_height"),
                FieldPanel("timeseries_tile_width"),
                FieldPanel("timeseries_chunk_period"),
            ],
            heading="Timeseries store chunk (advanced)",
            classname="collapsed",
        ),
        InlinePanel("variables", label="Variables"),
    ]

    slug_panels = [
        FieldPanel("slug"),
    ]

    edit_handler = TabbedInterface(
        [
            ObjectList(panels, heading="Details"),
            ObjectList(slug_panels, heading="Slug"),
        ]
    )

    @property
    def keeps_timeseries_store(self) -> bool:
        """Whether this collection keeps a Timeseries store: it is on the Full Zarr route (ADR 0058)."""
        return self.timeseries_route == self.TimeseriesRoute.FULL_ZARR

    @property
    def reads_variables_from_files(self) -> bool:
        """Whether this collection's Variables are read out of ingested files.

        Only such a Variable needs ``sources``, ``transform_type`` and
        ``source_unit`` — they tell the extractor which bands to read and how to
        convert them. Two kinds of collection are fed otherwise, and say so by a
        mark already on the row:

        - a harvested collection (``harvested_by``, ADR 0042 §7): each Variable
          is reached through the feed's Variable mapping, not a band;
        - a recipe's output (``derived_by_recipe``, ADR 0010 §2): its Variables
          are written by the recipe.

        Both are Provenance, set when the row is created — a new way of feeding a
        collection that is not file reading adds its mark here.
        """
        return self.harvested_by_id is None and not self.derived_by_recipe

    def store_mapping(self) -> dict | None:
        """The fields of its Upstream store that its harvest feed maps, each to
        its Variable, by field key — an array's path, with its Selection after
        it where it has one (#830) — for a collection harvested from a store;
        ``None`` for any other.

        A vector Variable of such a collection is computed from two of them
        (ADR 0048). Asked of the harvest app by model label: core is not built on it.
        """
        from django.apps import apps

        if self.harvested_by_id is None:
            return None
        try:
            feeds = apps.get_model("georivaharvest", "HarvestFeed")
        except LookupError:
            return None
        feed = feeds.objects.filter(pk=self.harvested_by_id).first()
        if feed is None or not feed.is_store:
            return None
        # By field key: an array mapped at two Selections is two fields (#830).
        return {row.field_key: row.variable for row in feed.variable_mappings.select_related("variable")}

    @property
    def spatial_extent(self) -> list | None:
        """
        Authoritative spatial extent for this collection.

        If the catalog has a boundary configured, use its bbox — it's
        always correct regardless of what's stored in self.bounds.

        Falls back to self.bounds for unclipped collections.
        """
        boundary = self.catalog.boundary
        if boundary and self.catalog.clip_mode != "none":
            extent = boundary.geom.extent  # (west, south, east, north) from GEOS
            return list(extent)
        return self.bounds

    @property
    def date_picker_type(self) -> str:
        """
        HTML input type for the date filter, based on time resolution.
        'number'  → year only   (annual)
        'month'   → year+month  (monthly, seasonal, climatology)
        'date'    → full date   (everything else)
        """
        if self.time_resolution == self.TimeResolution.ANNUAL:
            return "number"
        if self.time_resolution in (
            self.TimeResolution.MONTHLY,
            self.TimeResolution.SEASONAL,
            self.TimeResolution.CLIMATOLOGY,
        ):
            return "month"
        return "date"

    @property
    def date_picker_min(self) -> str:
        """Formatted time_start for use as the date input min attribute."""
        if not self.time_start:
            return ""
        if self.date_picker_type == "number":
            return str(self.time_start.year)
        if self.date_picker_type == "month":
            return self.time_start.strftime("%Y-%m")
        return self.time_start.strftime("%Y-%m-%d")

    @property
    def date_picker_max(self) -> str:
        """Formatted time_end for use as the date input max attribute."""
        if not self.time_end:
            return ""
        if self.date_picker_type == "number":
            return str(self.time_end.year)
        if self.date_picker_type == "month":
            return self.time_end.strftime("%Y-%m")
        return self.time_end.strftime("%Y-%m-%d")

    def source_variables_list(self):
        """Return a list of source variable names in this collection."""
        source_vars = []
        for variable in self.variables.all():
            variable_sources_params = variable.sources_param_list
            source_vars.extend(variable_sources_params)
        return source_vars

    def has_runs(self) -> bool:
        """Whether any item carries a ``reference_time`` — the data's own answer.

        The EDR document and the WMTS capabilities decide from this, not from
        ``is_forecast``, because reanalysis and hindcast collections have runs
        without being forecasts. Anything that tells a client whether it must
        name a run asks here, so the three cannot disagree.
        """
        return self.items.filter(reference_time__isnull=False).exists()

    def get_latest_item_date(self) -> datetime | None:
        """
        Latest valid_time in this collection (Item.time).
        """
        latest = self.items.order_by("-time").first()  # uses related_name='items'
        return latest.time if latest else None
