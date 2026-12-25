from datetime import datetime

from django.contrib.postgres.fields import ArrayField
from django.core.exceptions import ValidationError
from django.db import connections, models, router, transaction
from django.db.models.functions import Coalesce, Greatest, Least
from django.utils.translation import gettext_lazy as _
from django_extensions.db.models import TimeStampedModel
from modelcluster.models import ClusterableModel

from .base import AbstractCollection, HarvestProvenance
from .download_access import download_access_field

ADM_LEVEL_CHOICES = [
    (1, "Level 1"),
    (2, "Level 2"),
    (3, "Level 3"),
]


#: How long a recalculation of a collection's extent waits for the writers adding to it, in
#: milliseconds, before it gives up to be tried again.
EXTENT_LOCK_TIMEOUT_MS = 10_000


def default_adm_levels():
    return [1, 2]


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


def _held_key_share(collections, field: str):
    """Lock the one row of ``collections`` ``FOR KEY SHARE`` and return its ``field``. Django has no such lock.
    PostgreSQL works ``field`` out again on a row it had to wait for."""
    sql, params = collections.order_by().values_list(field, flat=True).query.sql_with_params()
    with connections[collections.db].cursor() as cursor:
        cursor.execute(f"{sql} FOR KEY SHARE", params)
        row = cursor.fetchone()
    return row and row[0]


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

    def readable_by_org(self, organisation):
        """The collections a derived product of ``organisation`` may read (ADR 0066 §16).

        Every collection of its own, whatever its visibility — an ``internal``
        intermediate is read by the products after it — and those any caller
        may be served from other organisations: :meth:`public`. A product reads
        with no request behind it, so this is its audience rule, as
        :meth:`visible_to` is a request's.
        """
        return self.filter(
            models.Q(catalog__organisation=organisation) | models.Q(pk__in=self.model.objects.public().values("pk"))
        )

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

    def with_item_count(self):
        """Each collection's ``item_count``: how many Items it holds now, counted in this query.

        No count is stored (ADR 0032 §7). For one collection in hand, ask ``collection.items.count()``.
        """
        from .item import Item

        counted = Item.objects.filter(collection=models.OuterRef("pk")).order_by().values("collection")
        counted = counted.annotate(n=models.Count("pk")).values("n")
        return self.annotate(item_count=Coalesce(models.Subquery(counted), 0))


class Collection(AbstractCollection, HarvestProvenance, TimeStampedModel, ClusterableModel):
    """
    Groups one or more Variables.

    Examples:
        - gfs-temperature-2m (single variable)
        - gfs-wind-10m (wind_speed + wind_direction)
        - sentinel-vegetation (ndvi + nir + red)
    """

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

    # Provenance (derivation): the engine type of the derived product whose output
    # this collection is (``product:<pk>``), set once, when the product creates the
    # row, and never rewritten — the derivation counterpart of ``harvested_by``.
    # Blank: no product made it.
    derived_by = models.CharField(
        max_length=100,
        blank=True,
        default="",
        editable=False,
        help_text="The engine type of the derived product writing this collection (product:<id>), if one does.",
    )

    # When area statistics are computed (ADR 0065): the first time someone
    # views them, for every COG as it is saved, or never. Off keeps the rows
    # already computed.
    class BoundaryStatsTiming(models.TextChoices):
        OFF = "off", "Off"
        ON_VIEW = "on_view", "When someone views it"
        ON_ARRIVAL = "on_arrival", "As data arrives"

    boundary_stats_timing = models.CharField(
        "When area statistics are computed",
        max_length=10,
        choices=BoundaryStatsTiming.choices,
        default=BoundaryStatsTiming.OFF,
        help_text=(
            "Off computes no area statistics and offers no area map. When someone views it computes them the first "
            "time a boundary level is picked on the map. As data arrives computes them for every file saved."
        ),
    )
    # When "as data arrives" was last switched to: what was written before then
    # is owed no statistics, only computed if viewed (ADR 0065 §4). Null: no
    # such moment is known, and nothing is held back.
    boundary_stats_on_arrival_since = models.DateTimeField(null=True, blank=True, editable=False)
    boundary_stats_levels = ArrayField(
        models.IntegerField(choices=ADM_LEVEL_CHOICES),
        blank=True,
        null=True,
        default=default_adm_levels,
        help_text=(
            "Administrative boundary levels for zonal statistics. "
            "1 = region, 2 = district, 3 = sub-district. "
            "Stats are computed for all selected levels."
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
        if self.offers_area_statistics and not self.boundary_stats_levels:
            raise ValidationError({"boundary_stats_levels": _("Tick at least one boundary level, or choose Off.")})

    @property
    def keeps_timeseries_store(self) -> bool:
        """Whether this collection keeps a Timeseries store: it is on the Full Zarr route (ADR 0058)."""
        return self.timeseries_route == self.TimeseriesRoute.FULL_ZARR

    @property
    def computes_area_statistics_on_arrival(self) -> bool:
        """Whether every COG saved here is to have its area statistics computed (ADR 0065)."""
        return self.boundary_stats_timing == self.BoundaryStatsTiming.ON_ARRIVAL

    @property
    def offers_area_statistics(self) -> bool:
        """Whether this collection's area statistics are computed and shown at all: it is not Off (ADR 0065)."""
        return self.boundary_stats_timing != self.BoundaryStatsTiming.OFF

    @property
    def reads_variables_from_files(self) -> bool:
        """Whether this collection's Variables are read out of ingested files.

        Only such a Variable needs ``sources``, ``transform_type`` and
        ``source_unit`` — they tell the extractor which bands to read and how to
        convert them. Two kinds of collection are fed otherwise, and say so by a
        mark already on the row:

        - a harvested collection (``harvested_by``, ADR 0042 §7): each Variable
          is reached through the feed's Variable mapping, not a band;
        - a derived product's output (``derived_by``, ADR 0066 §14): its
          Variables are written by the product.

        Both are Provenance, set when the row is created — a new way of feeding a
        collection that is not file reading adds its mark here.
        """
        return self.harvested_by_id is None and not self.derived_by

    def store_mapping(self) -> dict | None:
        """The fields of its Upstream store that its harvest feed maps, each to
        its Variable, by field key — an array's path, with its Selection after
        it where it has one (#830) — for a collection harvested from a store;
        ``None`` for any other.

        A vector Variable of such a collection is computed from two of them
        (ADR 0048).
        """
        return self.store_mappings([self]).get(self.pk)

    @staticmethod
    def store_mappings(collections) -> dict[int, dict]:
        """:meth:`store_mapping` of those of ``collections`` that have one, by
        collection pk, in two queries however many they are.

        Asked of the harvest app by model label: core is not built on it.
        """
        from django.apps import apps

        feed_of = {c.pk: c.harvested_by_id for c in collections if c.harvested_by_id is not None}
        if not feed_of:
            return {}
        try:
            feeds = apps.get_model("georivaharvest", "HarvestFeed")
        except LookupError:
            return {}
        rows = {feed.pk: {} for feed in feeds.objects.filter(pk__in=set(feed_of.values())) if feed.is_store}
        if not rows:
            return {}
        mappings = apps.get_model("georivaharvest", "VariableMapping")
        for row in mappings.objects.filter(feed__in=rows).select_related("variable"):
            # By field key: an array mapped at two Selections is two fields (#830).
            rows[row.feed_id][row.field_key] = row.variable
        return {pk: rows[feed_pk] for pk, feed_pk in feed_of.items() if feed_pk in rows}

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

    def widen_extent(self, start: datetime, end: datetime, bounds: list | tuple | None = None) -> None:
        """Widen the recorded extent to hold what was written: ``start`` to ``end`` and, given, ``bounds``
        (west, south, east, north in degrees).

        The one way a writer extends it, called after the Item is written. The database widens the row as
        it stands, so an instance read before another writer's update cannot move the extent back (#1074),
        and an extent narrowed or cleared in the meantime is not brought back either. This instance then
        says what the row does.

        A row that holds it already is not written, only locked as a foreign key check locks it
        (``FOR KEY SHARE``), to the end of the caller's transaction. Writers do not wait for each other
        there. It is for :meth:`recalculate_extent`, which must not narrow the row between this answer and
        the commit of the Item it was given for.
        """
        wider = {
            "time_start": Least(models.F("time_start"), models.Value(start)),
            "time_end": Greatest(models.F("time_end"), models.Value(end)),
        }
        short = models.Q(time_start__isnull=True) | models.Q(time_start__gt=start)
        short |= models.Q(time_end__isnull=True) | models.Q(time_end__lt=end)
        if bounds:
            west, south, east, north = (float(edge) for edge in bounds)
            # PostgreSQL's LEAST and GREATEST pass over a null, which an edge not recorded yet reads as.
            wider["bounds"] = models.Func(
                Least(models.F("bounds__0"), models.Value(west)),
                Least(models.F("bounds__1"), models.Value(south)),
                Greatest(models.F("bounds__2"), models.Value(east)),
                Greatest(models.F("bounds__3"), models.Value(north)),
                template="ARRAY[%(expressions)s]",
                output_field=ArrayField(models.FloatField()),
            )
            short |= models.Q(bounds__isnull=True) | models.Q(bounds__0__gt=west) | models.Q(bounds__1__gt=south)
            short |= models.Q(bounds__2__lt=east) | models.Q(bounds__3__lt=north)
        collections = type(self).objects.using(router.db_for_write(type(self), instance=self)).filter(pk=self.pk)
        short_now = models.ExpressionWrapper(short, models.BooleanField())
        if not _held_key_share(collections.annotate(short=short_now), "short"):
            return
        if collections.filter(short).update(**wider):
            self.refresh_from_db(fields=["time_start", "time_end", "bounds"])

    widen_extent.alters_data = True

    def reached_only_by(self, was: list | tuple, now: list | tuple | None) -> bool:
        """Whether an Item that covered ``was`` and now covers ``now`` was at an edge of the recorded area it
        has left: only then may the area have narrowed. Another Item may still be at that edge.

        The row is locked as :meth:`widen_extent` locks it. A recalculation under way has read the Item where
        it was and may be about to narrow the area to it: judged by the wider one, the Item is at no edge and
        nobody asks again. So this waits for it, and a later one waits for the caller's commit.
        """
        collections = type(self).objects.using(router.db_for_write(type(self), instance=self)).filter(pk=self.pk)
        recorded = _held_key_share(collections, "bounds")
        if not recorded:
            return False
        # Negated, the two upper edges are judged as the lower ones are: less is further out.
        signs = (1, 1, -1, -1)
        return any(
            sign * before <= sign * edge and (after is None or sign * after > sign * before)
            for sign, edge, before, after in zip(signs, recorded, was, now or (None,) * 4, strict=True)
        )

    def recalculate_extent(self, *, dry_run: bool = False) -> bool:
        """Set the recorded extent to that of the Items the collection holds; whether it changed.
        This instance then says what the row does or, with ``dry_run``, what it would.

        The one way an extent narrows (#1074). It is asked after Items were deleted or moved, once per
        transaction (``core/extent_recalculation.py``), never by a writer. A collection with no Items has
        no extent. An Item with no ``bounds`` says nothing of the area, as when it was added; when no Item
        left has any, the recorded area stays, for it may be the Upstream's own (ADR 0042 §6) and nothing
        here contradicts it.

        The row is locked before the Items are read. ``FOR UPDATE`` waits for each writer that found the
        extent wide enough (:meth:`widen_extent`) to commit, so its Item is read here, and makes the next
        one wait for the narrower extent, which it then widens. Most calls change nothing and take no
        lock. Raises ``OperationalError`` when writers hold the row for ``EXTENT_LOCK_TIMEOUT_MS``.
        """
        using = router.db_for_write(type(self), instance=self)
        collections = type(self).objects.using(using).filter(pk=self.pk).order_by()
        fields = ("time_start", "time_end", "bounds")
        recorded = collections.values(*fields).first()
        if recorded is None:
            return False
        extent = self._extent_of_items()
        if dry_run or extent == recorded:
            self._take(extent)
            return extent != recorded
        with transaction.atomic(using=using):
            with connections[using].cursor() as cursor:
                cursor.execute(f"SET LOCAL lock_timeout = {int(EXTENT_LOCK_TIMEOUT_MS)}")
            recorded = collections.select_for_update().values(*fields).first()
            if recorded is None:
                return False
            # A statement of its own, after the lock: it reads what was committed while the lock was awaited.
            extent = self._extent_of_items()
            changed = extent != recorded
            if changed:
                collections.update(**extent)
        self._take(extent)
        return changed

    recalculate_extent.alters_data = True

    def _take(self, extent: dict) -> None:
        for name, value in extent.items():
            setattr(self, name, value)

    def _extent_of_items(self) -> dict:
        """The extent of the Items committed now, the recorded area standing in for one no Item tells."""
        edges = {"west": models.Min, "south": models.Min, "east": models.Max, "north": models.Max}
        using = router.db_for_write(type(self), instance=self)
        found = self.items.using(using).aggregate(
            time_start=models.Min("time"),
            time_end=models.Max("time"),
            **{name: edge(f"bounds__{n}") for n, (name, edge) in enumerate(edges.items())},
        )
        bounds = [found.pop(name) for name in edges]
        if None in bounds:
            bounds = None
            if found["time_start"] is not None:
                bounds = type(self).objects.using(using).filter(pk=self.pk).values_list("bounds", flat=True).first()
        return {**found, "bounds": bounds}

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
