"""
The Harvest feed: a pull feed of the harvesting kind (ADR 0042 §2).

It is a `DataFeed` species, so it is still its catalog's one Feed (ADR 0034) and
its runs are `FetchRun`s on the shared run spine. What it does in a run is its
own: it copies an Upstream's index into Published rows and fetches no file.
What a feed keeps local — its materialization window — its runs send to the
ingestion queue, which fetches those files (ADR 0042 §8).
"""

from datetime import timedelta
from functools import partial
from urllib.parse import urlsplit

from django.contrib.postgres.fields import ArrayField
from django.core.exceptions import ValidationError
from django.core.validators import MaxValueValidator, MinValueValidator
from django.db import models, transaction
from django.db.models.signals import post_delete
from django.dispatch import receiver
from django.utils import timezone
from django.utils.text import slugify
from django.utils.translation import gettext_lazy as _
from modelcluster.fields import ParentalKey
from wagtail.admin.panels import FieldPanel, InlinePanel, MultiFieldPanel

from georiva.core.storage.asset_location import store_q
from georiva.sources.models import DataFeed, DataFeedCollectionLink

from .forms import HarvestFeedForm, fixed_field_problem

#: How many days of runs a forecast store's feed keeps unless told otherwise (ADR 0044 §7).
DEFAULT_ROLLING_WINDOW_DAYS = 3

#: The longest Rolling window a feed may be given: a year of runs.
MAX_ROLLING_WINDOW_DAYS = 366


class UpstreamShape(models.TextChoices):
    """The shape of Upstream collection a feed was created for. The values are
    the Upstream survey's own, for the two shapes it goes on from."""

    ITEMS = "one-cog-per-time", _("One image file per time step")
    STORE = "map-shaped-store", _("One data store, laid out a whole map per time step")


class HarvestFeed(DataFeed):
    """An Upstream collection, a time window, a cadence (`interval_minutes`), a
    Variable mapping (`variable_mappings`) and an Asset host allowlist.

    The collection is items of COGs, or an Upstream store (ADR 0044 §1): which,
    the feed records as `upstream_shape`, and it is fixed from then on, like
    the Upstream itself."""

    upstream_url = models.URLField(
        max_length=500,
        verbose_name=_("Upstream catalog"),
        help_text=_("Root of the upstream STAC API. It must be readable without credentials."),
    )
    upstream_collection_id = models.CharField(
        max_length=255,
        verbose_name=_("Upstream collection"),
        help_text=_("The id of the upstream collection this feed harvests."),
    )

    upstream_shape = models.CharField(
        max_length=40,
        choices=UpstreamShape.choices,
        default=UpstreamShape.ITEMS,
        verbose_name=_("How the upstream collection is published"),
        help_text=_("What the feed was set up for. Another shape is another feed."),
    )
    store_href = models.URLField(
        max_length=500,
        blank=True,
        verbose_name=_("Upstream store"),
        help_text=_(
            "For a feed over an upstream store: the store's https address, as the upstream published it when "
            "the feed was set up or last re-checked."
        ),
    )

    window_start = models.DateTimeField(
        null=True,
        blank=True,
        help_text=_("Only upstream items at or after this time are indexed. Blank: from the upstream's beginning."),
    )
    window_end = models.DateTimeField(
        null=True,
        blank=True,
        help_text=_("Only upstream items at or before this time are indexed. Blank: no end, the window stays open."),
    )

    materialize_start = models.DateTimeField(
        null=True,
        blank=True,
        verbose_name=_("Keep a local copy from"),
        help_text=_(
            "Items at or after this time have their files copied into our storage by the feed's runs, and are "
            "served from there. Blank, with no end either: nothing is copied, and every file is read upstream."
        ),
    )
    materialize_end = models.DateTimeField(
        null=True,
        blank=True,
        verbose_name=_("Keep a local copy until"),
        help_text=_("Items at or before this time are copied. Blank: no end, newer items are copied as they arrive."),
    )

    rolling_window_days = models.PositiveIntegerField(
        null=True,
        blank=True,
        validators=[MinValueValidator(1), MaxValueValidator(MAX_ROLLING_WINDOW_DAYS)],
        verbose_name=_("Keep runs from the last (days)"),
        help_text=_(
            "For a forecast store: only runs started in the last this many days are indexed, and older ones are "
            "dropped as time passes. A run inside the window keeps all its steps, however far ahead they reach, "
            "unless the collection's Forecast retention keeps less."
        ),
    )

    asset_hosts = ArrayField(
        models.CharField(max_length=255),
        default=list,
        blank=True,
        verbose_name=_("Additional asset hosts"),
        help_text=_(
            "Hosts asset links may name besides the upstream catalog's own. An asset on any other host is not indexed."
        ),
    )
    pinned_buckets = models.JSONField(
        default=dict,
        blank=True,
        verbose_name=_("Pinned buckets"),
        help_text=_(
            "For an upstream that names its files by s3://bucket/…: each bucket and the public https host its "
            'files are read at, as {"bucket": "bucket.s3.region.amazonaws.com"}. A file in any other '
            "bucket is not indexed."
        ),
    )
    pinned_chunk_locations = models.JSONField(
        default=dict,
        blank=True,
        verbose_name=_("Pinned chunk locations"),
        help_text=_(
            "For an upstream store whose data lives in its producer's files: each s3:// or gs:// place an "
            "operator confirmed, exactly as the store declares it, with its region where it has one, as "
            '{"s3://bucket/": "us-east-1", "gs://bucket/": ""}. Data anywhere else is not read.'
        ),
    )
    upstream_refusal = models.TextField(
        blank=True,
        verbose_name=_("Why the upstream cannot be used"),
        help_text=_(
            "Set by a re-check that found the upstream store no longer usable. While it is set, harvests of this "
            "feed stop with this reason and leave its rows as they are; a re-check that finds the store usable "
            "again, and is saved, clears it."
        ),
    )
    surveyed_assets = models.JSONField(
        default=list,
        blank=True,
        verbose_name=_("Surveyed assets"),
        help_text=_(
            "The raster asset keys the Upstream survey last saw — for an upstream store, the paths of the "
            'arrays it offered — each as {"key": …, "title": …}.'
        ),
    )
    last_read_from = models.JSONField(
        default=dict,
        db_default={},
        blank=True,
        editable=False,
        help_text=(
            "The field each unmapped Variable was last read from, by the Variable's id. Mapped again to another, "
            "it takes the vectors still computed from that field along (ADR 0048)."
        ),
    )
    allow_http = models.BooleanField(
        default=False,
        verbose_name=_("Allow plain http assets"),
        help_text=_("Index assets whose link is http rather than https."),
    )

    run_task_name = "georiva.harvest.tasks.run_harvest"

    # Created by the Harvest Feed Wizard and nowhere else (ADR 0042 §2).
    setup_url_name = "harvest_wizard_step1"

    # A harvest writes rows, not objects: its runs have no files to count or list.
    fetches_files = False
    # Closing a store's runs counts rows: another harvest's uncommitted ones must not be among them (#683).
    runs_one_at_a_time = True

    base_form_class = HarvestFeedForm

    panels = [
        *DataFeed.base_panels,
        MultiFieldPanel(
            # Fixed once the feed exists: another catalog, collection or shape is another feed.
            [
                FieldPanel("upstream_url", read_only=True),
                FieldPanel("upstream_collection_id", read_only=True),
                FieldPanel("upstream_shape", read_only=True),
            ],
            heading=_("Upstream"),
        ),
        MultiFieldPanel(
            # The form keeps the fixed window or the Rolling one, whichever the feed has.
            [FieldPanel("window_start"), FieldPanel("window_end"), FieldPanel("rolling_window_days")],
            heading=_("Time window"),
        ),
        MultiFieldPanel(
            # A copy, once made, is ours: moving the window later leaves it local (ADR 0042 §8).
            [FieldPanel("materialize_start"), FieldPanel("materialize_end")],
            heading=_("Local copy"),
            help_text=_(
                "Keep the files of a window of time in our own storage while the rest is read upstream. A file "
                "copied stays copied, even when the window moves or the upstream removes it."
            ),
        ),
        InlinePanel(
            "variable_mappings",
            heading=_("Variable mapping"),
            label=_("Mapped asset key"),
            help_text=_(
                "Only mapped asset keys — for an upstream store, mapped arrays — are indexed. Variables are "
                "curated in the feed's collection."
            ),
            panels=[
                FieldPanel("asset_key"),
                FieldPanel("selection"),
                FieldPanel("variable"),
                FieldPanel("fixed_field"),
            ],
        ),
        # Where its files are read from is not edited here: it is confirmed, on
        # the feed's page, from what a re-check of the Upstream proposes.
    ]

    class Meta:
        verbose_name = _("Harvest feed")
        verbose_name_plural = _("Harvest feeds")

    # ── Configuration, as a harvest reads it ────────────────────────────────

    @property
    def is_store(self) -> bool:
        """Whether this feed points at an Upstream store rather than at items of COGs."""
        return self.upstream_shape == UpstreamShape.STORE

    @property
    def web_places(self) -> tuple[str, ...]:
        """The web places among this store feed's Pinned locations: each is
        judged, and a file of it asked about, at every harvest (#828)."""
        from .asset_hosts import web_places

        return web_places(self.pinned_chunk_locations) if self.is_store else ()

    @property
    def harvests_a_forecast(self) -> bool:
        """Whether its collection is a forecast: the Upstream is a store with a
        run axis. A forecast store's window rolls and an analysis store's does
        not (ADR 0044 §7), so the Rolling window is the feed's record of the
        run axis: the wizard sets one exactly when the survey finds runs, and
        the edit form can neither empty it nor add one to a fixed window. Such
        a collection is still pruned only by this harvest (ADR 0042 §14)."""
        return self.is_store and bool(self.rolling_window_days)

    def mark_collection(self, collection=None) -> None:
        """Make its collection a forecast exactly when it harvests one. Only a
        store feed knows: an items feed's collection is left as it stands.
        Called as the feed is saved — even with no field to write — and as its
        collection is created, the two moments either can change. One made a
        forecast keeps its past forecasts until somebody says otherwise (#817)."""
        collection = collection or self.collection
        if collection is None or not self.is_store or collection.is_forecast == self.harvests_a_forecast:
            return
        collection.is_forecast = self.harvests_a_forecast
        changed = ["is_forecast"]
        if collection.is_forecast:
            collection.retain_past_forecasts = True
            changed.append("retain_past_forecasts")
        collection.save(update_fields=changed)

    def save(self, *args, **kwargs):
        super().save(*args, **kwargs)
        self.mark_collection()

    @property
    def window(self):
        """The fixed window, or — for a forecast store — the Rolling window as
        it stands now: runs started in the last `rolling_window_days` days."""
        if self.rolling_window_days:
            return (timezone.now() - timedelta(days=self.rolling_window_days), None)
        return (self.window_start, self.window_end)

    @property
    def materializes(self) -> bool:
        """Whether the feed keeps a window local (ADR 0042 §8): one is set, and
        its assets are files. A Store asset is a slice of a store, not a file."""
        return not self.is_store and (self.materialize_start is not None or self.materialize_end is not None)

    @property
    def materialization_window(self):
        """The window whose Remote assets this feed's runs copy into our storage."""
        return (self.materialize_start, self.materialize_end)

    def materializes_at(self, when) -> bool:
        """Whether an asset at valid time `when` belongs in the local window."""
        from .upstream import in_window

        return self.materializes and when is not None and in_window(when, self.materialization_window)

    @property
    def materialization_refusals(self):
        """What in the materialization window the allowlist refused to fetch,
        counted by reason (`materialize.Refusal`), most first (#724)."""
        from .materialize import refusals

        return refusals(self, self.collection)

    @property
    def allowed_asset_hosts(self) -> set[str]:
        """The Asset host allowlist: the upstream catalog's own host, those the
        operator added, and those its pinned buckets are read at."""
        own = urlsplit(self.upstream_url).hostname
        return {host.lower() for host in [own, *self.asset_hosts, *self.pinned_buckets.values()] if host}

    def upstream_client(self):
        from .upstream import StacApiClient

        return StacApiClient(self.upstream_url)

    def survey_client(self):
        """The client an Upstream survey reads through: it looks at one small page of a listing."""
        from .survey import SAMPLE_ITEMS
        from .upstream import StacApiClient

        # Each read short, so step 1 — still read in the request — stays well inside a worker's timeout (#667).
        return StacApiClient(self.upstream_url, page_size=SAMPLE_ITEMS, timeout=10, listing_timeout=15)

    @property
    def surveyed_selectable(self) -> dict[str, list[dict]]:
        """Each extra axis of each array the Upstream survey last offered, with its values, by path (#830)."""
        found = {}
        for asset in self.surveyed_assets or []:
            if isinstance(asset, dict) and asset.get("key") and isinstance(asset.get("selectable"), list):
                found[str(asset["key"])] = asset["selectable"]
        return found

    @property
    def surveyed_asset_keys(self) -> list[tuple[str, str]]:
        """`(key, label)` for each raster asset key the Upstream survey last saw."""
        found = []
        for asset in self.surveyed_assets or []:
            key = str(asset.get("key") or "") if isinstance(asset, dict) else ""
            if key:
                title = str(asset.get("title") or "")
                found.append((key, f"{key} — {title}" if title and title != key else key))
        return found

    @property
    def recheck_url(self):
        from django.urls import reverse

        return reverse("harvest_recheck_upstream", kwargs={"pk": self.pk}) if self.pk else None

    @property
    def collection(self):
        """The Collection this feed harvests into, or None before it has one."""
        link = self.collection_links.select_related("collection").first()
        return link.collection if link else None

    @property
    def sorted_asset_hosts(self) -> list[str]:
        return sorted(self.allowed_asset_hosts)

    @property
    def mapping_rows(self):
        """The Variable mapping's rows with their Variables, for display."""
        return list(self.variable_mappings.select_related("variable"))

    @property
    def collection_slug(self) -> str:
        """The slug of the collection this feed harvests into when it has none yet:
        one already in its catalog under this slug is taken, else one is created."""
        return slugify(self.upstream_collection_id)[:100] or "harvest"

    def ensure_collection(self):
        """The Collection this feed harvests into, created in the feed's catalog —
        with the feed's Provenance — if it has none yet.

        Named after the upstream collection id until a harvest has read the
        Upstream's own title and description for it.
        """
        from georiva.core.models import Collection

        collection = self.collection
        if collection is not None:
            return collection
        if self.catalog_id is None:
            raise ValueError(f"Harvest feed {self.pk} has no catalog to harvest into.")

        collection, _created = Collection.objects.get_or_create(
            catalog_id=self.catalog_id,
            slug=self.collection_slug,
            defaults={"name": self.upstream_collection_id[:200], "harvested_by": self},
        )
        DataFeedCollectionLink.objects.get_or_create(data_feed=self, collection=collection)
        self.mark_collection(collection)
        if collection.is_forecast and not collection.retain_past_forecasts:
            # A forecast that was there before this feed: harvested from now on, it starts as any other (#817).
            collection.retain_past_forecasts = True
            collection.save(update_fields=["retain_past_forecasts"])
        return collection

    def fixed_fields(self) -> frozenset[str]:
        """The field keys of the mapping declared Fixed fields (#782): each its
        asset key, with its Selection after it where it has one (#830)."""
        return frozenset(mapping.field_key for mapping in self.variable_mappings.filter(fixed_field=True))

    def mapped_variables(self, collection) -> dict:
        """The Variable mapping as field key → Variable, for `collection`: the
        upstream asset key, with its Selection after it where it has one (#830).

        A mapping to a Variable of some other collection maps nothing: an asset
        cannot sit on one collection's item and carry another's Variable.
        """
        mappings = self.variable_mappings.select_related("variable")
        return {m.field_key: m.variable for m in mappings if m.variable.collection_id == collection.pk}

    def read_from(self) -> dict[int, dict]:
        """What each mapped Variable is read from as the mapping is saved now, by the Variable's id."""
        return {row.variable_id: row.read_from for row in VariableMapping.objects.filter(feed=self)}

    def harvest_if_remapped(self, before: dict[int, dict]) -> None:
        """Harvest once this is committed if a Variable is read otherwise than it was ``before``
        (`read_from`), so what was harvested follows (#1077). One only unmapped keeps its rows as they are;
        a vector, computed from its two parts again, does not. Where no harvest can start, another running,
        the change stays due (`VariableMapping.recheck_due`)."""
        from georiva.core.models import Variable

        now = self.read_from()
        unmapped = Variable.objects.filter(pk__in=before.keys() - now.keys())
        if any(before.get(pk) != said for pk, said in now.items()) or any(v.is_vector for v in unmapped):
            transaction.on_commit(self.run_now)

    # ── Runs ────────────────────────────────────────────────────────────────

    def run_now(self, collection=None, *, user=None, async_run: bool = True):
        """Harvest now. A harvest is not a LoaderJob: there are no files to show
        progress for, and it does not belong on the ingestion queue (ADR 0042 §11)."""
        if async_run:
            from .tasks import run_harvest

            return run_harvest.delay(self.pk, scheduled=False)

        from .harvester import harvest

        # An operator's own run re-checks the whole window, closed runs too (ADR 0044 §6).
        return [harvest(self, recheck=True)]

    def enqueue_retry(self, run):
        from .tasks import run_harvest

        run_harvest.delay(self.pk, resume_of_run_id=run.pk)


def vectors_over(collection, field: str) -> list:
    """The vector Variables of `collection` computed from `field`, a field key (ADR 0048)."""
    from georiva.core.models.variable import VECTOR_TRANSFORMS

    vectors = collection.variables.filter(transform_type__in=VECTOR_TRANSFORMS)
    return [vector for vector in vectors if vector.vector_components and field in vector.vector_components.arrays]


class VariableMapping(models.Model):
    """One row of a Harvest feed's Variable mapping: an upstream asset key and
    the curated Variable its assets are indexed under. An upstream key with no
    row is not indexed (ADR 0042 §3)."""

    ORGANISATION_LOOKUP = "feed__catalog__organisation"

    feed = ParentalKey(HarvestFeed, on_delete=models.CASCADE, related_name="variable_mappings")
    asset_key = models.CharField(
        max_length=255,
        verbose_name=_("Upstream asset key"),
        help_text=_(
            "The key of the asset in the upstream's items, exactly as the upstream spells it. For an upstream "
            "store: the array's full path in the store."
        ),
    )
    variable = models.ForeignKey(
        "georivacore.Variable",
        on_delete=models.CASCADE,
        related_name="+",
        help_text=_("The Variable this asset is indexed under. It must belong to the feed's collection."),
    )
    selection = models.JSONField(
        default=dict,
        blank=True,
        verbose_name=_("Selection"),
        help_text=_(
            "For an upstream store's array with extra axes — ensemble members, statistics, levels: the value of "
            'each its Variable is read at, by the axis\'s name, such as {"statistic": "mean"}. One array may '
            "be mapped more than once, at different values."
        ),
    )
    fixed_field = models.BooleanField(
        default=False,
        verbose_name=_("Fixed field"),
        help_text=_(
            "The upstream store publishes this array at each run's first step only — a field that does not change "
            "with lead time, such as orography or a land–sea mask. A run is then complete without its later steps."
        ),
    )
    store_declared = models.JSONField(
        default=dict,
        blank=True,
        editable=False,
        help_text=(
            "What the upstream store last declared of this array's time statistic, as "
            '{"statistic": …, "window": …}; empty while it has said nothing. Kept to show where it disagrees '
            "with the Variable's own, which decides (ADR 0051, ADR 0062)."
        ),
    )
    harvested_as = models.JSONField(
        default=dict,
        db_default={},
        blank=True,
        editable=False,
        help_text=(
            "What this row said (`read_from`) when a harvest that looked at the feed's whole window last completed. "
            "While it says otherwise now, the rows harvested before are due a re-check (ADR 0042 §6)."
        ),
    )

    class Meta:
        ordering = ["id"]
        constraints = [
            # One array may be mapped once per Selection (#830). Over expressions, not
            # fields: an admin form's own check cannot compare a Selection, so the
            # form says so by field key instead (`HarvestFeedForm._check_mapping`).
            models.UniqueConstraint(
                models.F("feed"),
                models.F("asset_key"),
                models.F("selection"),
                name="unique_asset_key_and_selection_per_harvest_feed",
            ),
            # An item holds one asset per Variable, so two keys cannot share one.
            models.UniqueConstraint(fields=["feed", "variable"], name="unique_variable_per_harvest_feed"),
        ]

    def __str__(self):
        return f"{self.field_key} → {self.variable_id}"

    @property
    def declared_by_store(self):
        """What the store last declared of the array, as a `Declared`, or `None`."""
        from georiva.core.time_statistic import Declared

        if not self.store_declared.get("statistic"):
            return None
        return Declared(self.store_declared["statistic"], self.store_declared.get("window", ""))

    @property
    def store_disagrees(self) -> bool:
        """Whether the store declares the array otherwise than its Variable does."""
        return not self.variable.declared.agrees_with(self.declared_by_store)

    @property
    def fixed_statistic(self) -> bool:
        """Whether it is mapped as a Fixed field though its Variable is a statistic,
        which `fixed_field_problem` refuses: no run of it is ever complete (#969)."""
        return self.fixed_field and fixed_field_problem(self.variable.time_statistic) is not None

    @property
    def field_key(self) -> str:
        """What its field is known by in a harvest: the asset key, with its Selection after it (#830)."""
        from georiva.core.selection import field_key, selection_of

        return field_key(self.asset_key, selection_of(self.selection))

    @property
    def read_from(self) -> dict:
        """All of this row that decides what its Variable's assets are, as `harvested_as` keeps it."""
        return {"field": self.field_key, "fixed": self.fixed_field}

    @property
    def recheck_due(self) -> bool:
        """Whether the feed's window has yet to be harvested whole as this row now stands. Kept as what was
        last harvested, not as a flag to set, so a change made while a harvest runs, or by any other way
        than the form, stays due (#1077)."""
        return self.harvested_as != self.read_from

    def save(self, *args, **kwargs):
        # A form's empty field is no Selection, not a missing one.
        if self.selection is None:
            self.selection = {}
        was = type(self).objects.filter(pk=self.pk).first() if self.pk else None
        if was is None:
            with transaction.atomic():
                super().save(*args, **kwargs)
                self._take_up_vectors()
            return
        if was.field_key == self.field_key:
            super().save(*args, **kwargs)
            return
        # Said of the array it was read from, not of this one.
        self.store_declared = {}
        with transaction.atomic():
            super().save(*args, **kwargs)
            self._move_vectors(was.field_key)

    def _take_up_vectors(self) -> None:
        """A Variable mapped again takes along what is still computed from the field it was read from
        before it was unmapped, unless another Variable reads that field now (#1077)."""
        feed = HarvestFeed.objects.select_for_update(of=("self",)).filter(pk=self.feed_id).first()
        if feed is None or (was := feed.last_read_from.pop(str(self.variable_id), None)) is None:
            return
        HarvestFeed.objects.filter(pk=feed.pk).update(last_read_from=feed.last_read_from)
        if was not in {row.field_key for row in VariableMapping.objects.filter(feed=feed)}:
            self._move_vectors(was)

    def _move_vectors(self, was: str) -> None:
        """Have each vector Variable computed from the field `was` computed from this row's field instead
        (ADR 0048): its part is the same quantity, read from another array."""
        from georiva.core.machine_plane.data_versions import publish_data_versions
        from georiva.core.models import Asset

        for vector in vectors_over(self.variable.collection, was):
            sources = vector.sources.get_prep_value()
            for source in sources:
                if source["value"]["source_name"] == was:
                    source["value"]["source_name"] = self.field_key
            vector.sources = sources
            vector.save(update_fields=["sources"])
            # Its rows name no array, so no harvest rewrites them: whatever was computed
            # of one before now, such as its area statistics, is out of date.
            Asset.objects.filter(store_q(), variable=vector).update(modified=timezone.now())
            # So is the picture of one: an update sends no signal, and the save above came before it (#1080).
            transaction.on_commit(partial(publish_data_versions, vector), robust=True)

    def clean(self):
        from georiva.core.selection import SelectionInvalid, selection_of

        if self.selection is None:
            self.selection = {}
        try:
            selection_of(self.selection)
        except SelectionInvalid as invalid:
            raise ValidationError({"selection": str(invalid)}) from invalid
        super().clean()
        if not self.feed_id or not self.variable_id:
            return
        collection = self.feed.collection
        if collection is not None and self.variable.collection_id != collection.pk:
            raise ValidationError({"variable": _("This Variable does not belong to the feed's collection.")})


class HarvestDrop(models.Model):
    """What a feed's harvest dropped of one model run because of its collection's forecast settings or its
    Rolling window, and nothing holds again (#817). It outlives its feed, for what was made of the run does.
    Written and read by :mod:`georiva.harvest.drops`, which says what it is for."""

    ORGANISATION_LOOKUP = "collection__catalog__organisation"

    #: Null once the feed is deleted. One run may then have several: every reader reads them all.
    feed = models.ForeignKey(HarvestFeed, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    collection = models.ForeignKey("georivacore.Collection", on_delete=models.CASCADE, related_name="+")
    reference_time = models.DateTimeField()
    #: The lead times dropped, in seconds, by Variable pk: ``{"12": [0, 10800]}``.
    steps = models.JSONField(default=dict, blank=True)
    #: The run it was dropped for, if one replaced it; else its steps went for their age.
    replaced_by = models.DateTimeField(null=True, blank=True)
    #: The valid time of its last step in the store, once that is past while past forecasts are not kept.
    ends = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["feed", "collection", "reference_time"], name="unique_drop_per_feed_and_run"
            ),
        ]

    def __str__(self):
        return f"{self.feed_id} @ {self.reference_time:%Y-%m-%dT%H:%MZ}"


@receiver(post_delete, sender=VariableMapping)
def remember_what_it_was_read_from(sender, instance, **kwargs):
    """Keep what an unmapped Variable was read from, however its row was removed, for `_take_up_vectors`."""
    with transaction.atomic():
        feed = HarvestFeed.objects.select_for_update(of=("self",)).filter(pk=instance.feed_id).first()
        if feed is not None:
            said = {**feed.last_read_from, str(instance.variable_id): instance.field_key}
            HarvestFeed.objects.filter(pk=feed.pk).update(last_read_from=said)
