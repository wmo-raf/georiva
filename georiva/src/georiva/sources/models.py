import logging
from datetime import timedelta
from typing import TYPE_CHECKING

from django.core.exceptions import ValidationError
from django.core.validators import MinValueValidator
from django.db import models
from django.urls import reverse
from django.utils import timezone
from django.utils.functional import cached_property
from django.utils.translation import gettext_lazy as _
from django_extensions.db.models import TimeStampedModel
from modelcluster.fields import ParentalKey
from modelcluster.models import ClusterableModel
from polymorphic.models import PolymorphicModel
from wagtail.admin.forms import WagtailAdminModelForm
from wagtail.admin.panels import FieldPanel

from georiva.events.models import DomainEvent
from georiva.events.recording import record

from .fetch.base import FailureScope
from .health import DataFeedManager
from .source import BaseDataSource

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from georiva.core.derived_products import DerivedProductDefinition
    from georiva.sources.collection_definitions import CollectionDefinition


class DataFeedForm(WagtailAdminModelForm):
    """Requires a catalog, which the database still allows to be null.

    The column stays nullable because the wizard creates the catalog and the feed
    in one transaction and older rows predate the link. On the raw admin form,
    though, saving a feed without one produces something invisible: its
    organisation is its catalog's, so a catalog-less feed belongs to nobody.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        if "catalog" in self.fields:
            self.fields["catalog"].required = True


class DataFeed(PolymorphicModel, TimeStampedModel, ClusterableModel):
    """
    A configured data source: what to fetch, how often, and with what settings.

    Each subclass pairs with one BaseDataSource implementation and holds the
    operator-supplied configuration (schedule, credentials, variable selection).
    """

    # A feed's organisation is its catalog's. The FK is nullable, so a feed
    # created without one belongs to nobody and is visible on no host —
    # fail-closed by construction rather than a fallback to some default org.
    ORGANISATION_LOOKUP = "catalog__organisation"

    #: The URL name of the wizard that creates this kind of feed, for a kind
    #: that is never created through its admin form. `None`: the form creates it.
    setup_url_name = None

    catalog = models.OneToOneField(
        "georivacore.Catalog",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="data_feed",
        verbose_name=_("Catalog"),
    )

    name = models.CharField(
        max_length=255,
        verbose_name=_("Name"),
    )

    is_active = models.BooleanField(
        default=True,
        verbose_name=_("Active"),
    )

    interval_minutes = models.PositiveIntegerField(
        default=360,  # 6 hours
        validators=[MinValueValidator(5)],
        verbose_name=_("Run Interval"),
        help_text=_("Minutes between runs (global default for all collections)"),
    )

    # Run tracking
    last_run_at = models.DateTimeField(null=True, blank=True)
    last_run_status = models.CharField(
        max_length=20,
        blank=True,
        choices=[
            ("success", _("Success")),
            ("partial", _("Partial")),
            ("failed", _("Failed")),
            ("queued", _("Queued")),
            ("running", _("Running")),
            ("empty", _("No Data")),
        ],
    )
    last_run_message = models.TextField(blank=True)
    last_success_at = models.DateTimeField(null=True, blank=True)

    # Statistics
    total_runs = models.PositiveIntegerField(default=0)
    total_files_fetched = models.PositiveIntegerField(default=0)
    total_bytes_transferred = models.BigIntegerField(default=0)

    objects = DataFeedManager()

    base_panels = [
        FieldPanel("name"),
        # On the form because a feed with no catalog has no organisation, and so
        # is served on no host and reachable from no admin. The chooser only ever
        # offers this organisation's catalogs (organisations/scoping.py).
        FieldPanel("catalog"),
        FieldPanel("is_active"),
        FieldPanel("interval_minutes"),
    ]

    panels = base_panels

    base_form_class = DataFeedForm

    class Meta:
        verbose_name = _("Pull feed")
        verbose_name_plural = _("Pull feeds")
        ordering = ["name"]

    def __str__(self):
        return f"{self.name} - {self.get_real_instance_class().__name__}"

    def get_loader_config(self) -> dict:
        """Get loader configuration dictionary."""
        return {}

    @property
    def data_source_cls(self):
        return None

    #: The Celery task the feed's schedule fires, with the feed's pk. A feed
    #: whose loop is not the Loader's (a harvest, ADR 0042 §4) names its own —
    #: and with it its own queue (ADR 0025).
    run_task_name = "georiva.sources.tasks.run_data_feed_loader"

    #: Whether a run of this feed fetches files. One that fetches none (a
    #: harvest, ADR 0042 §4) has no `FetchedFile` rows, and the dashboard and run
    #: pages show its own counts where they would show file counts.
    fetches_files = True
    # Whether a run of the feed waits for none of its others to be running (#683).
    runs_one_at_a_time = False

    #: The dashboard panel showing what this feed is set up to bring in. A feed
    #: whose collections are not definition-driven names its own template, which
    #: is rendered with `feed` (the real instance) in place of the Collections card.
    setup_panel_template = None

    def enqueue_retry(self, run):
        """Enqueue the retry of `run`, one of this feed's ended runs: a system
        LoaderJob scoped to the run's collection."""
        from task_ferry.handler import JobHandler

        JobHandler.create_and_start(
            None,  # system job: exempt from the per-user max_count quota
            "data_source_load",
            data_feed_id=self.pk,
            collection_id=run.collection_id,
            resume_of_run_id=run.pk,
        )

    @classmethod
    def get_wizard_defaults(cls) -> dict:
        """
        Field values applied when the setup wizard creates a new instance.

        Override in subclasses to supply required fields or sensible starting
        values. Only needs to cover fields that have no model-level default.
        """
        return {}

    @classmethod
    def get_catalog_defaults(cls) -> dict:
        """
        Suggested Catalog field values pre-filled on the wizard catalog step.

        Keys correspond to Catalog model fields: file_format, description, etc.
        Override in subclasses so the wizard pre-selects the right format and
        provides a meaningful description without the operator having to know it.
        """
        return {}

    @classmethod
    def get_collection_definitions(cls) -> list["CollectionDefinition"]:
        """
        Return the finite list of collections this plugin can create.

        Override in subclasses to declare every CollectionDefinition the plugin
        supports. The wizard presents these as a checklist in step 3; the setup
        service provisions Collection + Variable + DataFeedCollectionLink for each
        selected definition.
        """
        return []

    def selected_definition_keys(self) -> list[str]:
        """The collection-definition keys this feed is bound to.

        Read from collection_links once the feed is saved, else from the
        wizard's transient stash (``_wizard_selected_keys``, set by
        ``_transient_feed_for_products`` at step 4 before any link exists). An
        instance ``get_derived_products()`` calls this so it declares the same
        per-resolution products at the wizard step and at provisioning (ADR-0008).
        """
        if self.pk:
            return [link.definition_key for link in self.collection_links.all() if link.definition_key]
        return list(getattr(self, "_wizard_selected_keys", []))

    def get_derived_products(self) -> list["DerivedProductDefinition"]:
        """
        Return the derived products this feed offers (ADR-0008).

        An instance method (unlike get_collection_definitions): a product's
        declared inputs/outputs bind to this feed's actual collections, which is
        instance state. Override in subclasses to declare every
        DerivedProductDefinition the plugin produces. The wizard's "Derived
        Products" step presents these; invocation, tracking, and the chain UI
        all read from the same declarations.
        """
        return []

    # =========================================================================
    # Collection link helpers
    # =========================================================================

    @classmethod
    def get_collection_link_model(cls):
        """Return the DataFeedCollectionLink subclass for this feed type. Default: base class."""
        return DataFeedCollectionLink

    @classmethod
    def get_link_config_for_definition(cls, definition) -> dict:
        """
        Return extra link model fields derived from the definition (not user-configurable).

        Override in subclasses to supply per-link fields that are baked into the
        definition rather than collected from the operator.  For example, CHIRPS
        overrides this to set `period` from the definition key so operators never
        see it as an editable field.
        """
        return {}

    # =========================================================================
    # Factory Methods
    # =========================================================================

    def get_data_source(self, collection=None):
        """Instantiate configured data source, merging per-collection link config."""
        source_class = self.data_source_cls
        if not source_class:
            raise ValueError("No data source class defined for this data feed.")

        if not issubclass(source_class, BaseDataSource):
            raise ValueError(f"Data source class {source_class} must inherit from BaseDataSource.")

        config = {**self.get_loader_config()}
        if collection is not None:
            try:
                link = self.collection_links.get(collection=collection).get_real_instance()
                config.update(link.config)
            except DataFeedCollectionLink.DoesNotExist:
                pass
        return source_class(config)

    def get_loader(self, collection=None):
        """Create fully configured Loader instance."""
        from .loader import Loader

        return Loader(
            data_source=self.get_data_source(collection=collection),
            collection=collection,
            data_feed=self,
        )

    # =========================================================================
    # Run Management
    # =========================================================================

    def _update_run_stats(self, result, collection, started_at=None):
        """Update feed-level and collection-link scheduling stats after a run.

        The link's `last_run_at` is the run's start, so a slow failing run does
        not push back its own next scheduled run (#480)."""
        from django.utils import timezone

        now = timezone.now()
        self.collection_links.filter(collection=collection).update(last_run_at=started_at or now)

        self.last_run_at = now
        self.last_run_status = result.status
        self.last_run_message = "; ".join(result.errors[:3]) if result.errors else ""
        self.total_runs += 1
        # A loop that fetches no files (a harvest, ADR 0042) reports neither.
        counters = result.counters()
        self.total_files_fetched += counters.get("files_fetched", 0)
        self.total_bytes_transferred += counters.get("bytes_transferred", 0)

        if result.success:
            self.last_success_at = self.last_run_at

        self.save(
            update_fields=[
                "last_run_at",
                "last_run_status",
                "last_run_message",
                "last_success_at",
                "total_runs",
                "total_files_fetched",
                "total_bytes_transferred",
            ]
        )

    def is_due(self) -> bool:
        """Check if data feed is due to run."""
        if not self.is_active:
            return False

        if not self.last_run_at:
            return True

        from datetime import timedelta

        from django.utils import timezone

        next_run = self.last_run_at + timedelta(minutes=self.interval_minutes)
        return timezone.now() >= next_run

    def check_new_files(self):
        """
        Synchronous "check for new files" dry run (PRD #217): ask the source
        what it would fetch for each linked collection, classified against
        storage. Purely informational — persists nothing and touches no feed
        stats; fetching stays run_now's job.

        Returns one dict per collection link:
        {"collection", "candidates" (list of CandidateFile), "error"}.
        """
        results = []
        for link in self.collection_links.select_related("collection"):
            entry = {"collection": link.collection, "candidates": [], "error": None}
            try:
                loader = self.get_loader(link.collection)
                entry["candidates"] = loader.check_new_files()
            except Exception as exc:
                entry["error"] = str(exc)
            results.append(entry)
        return results

    def run_now(self, collection=None, *, user=None, async_run: bool = True):
        """
        Dispatch a loader run.

        collection — if given, run only for that collection; if None, run for
                     all collections linked to this feed.

        async_run=True  (default) — creates a LoaderJob with real-time
                         progress tracking.  Returns the Job instance.

        async_run=False — runs synchronously; useful for management commands
                          and tests.  Returns a list of LoaderRunResults.
        """
        if async_run:
            from task_ferry.handler import JobHandler

            return JobHandler.create_and_start(
                user=user,
                job_type_name="data_source_load",
                data_feed_id=self.pk,
                collection_id=collection.pk if collection else None,
            )

        collections = (
            [collection]
            if collection
            else [link.collection for link in self.collection_links.select_related("collection")]
        )
        results = []
        for coll in collections:
            loader = self.get_loader(coll)
            result = loader.run()
            results.append(result)
        return results

    @cached_property
    def viewset(self):
        from .registry import data_feed_viewset_registry

        model_name = self.get_real_instance_class().__name__.lower()
        return data_feed_viewset_registry.get(model_name)

    @property
    def edit_url(self):
        if self.viewset:
            return reverse(self.viewset.get_url_name("edit"), kwargs={"pk": self.pk})
        return None

    @property
    def delete_url(self):
        # The cascade-aware confirmation page (issue #243), not the per-subclass
        # viewset DeleteView — its GET redirects here too.
        return reverse("data_feed_delete", kwargs={"pk": self.pk})

    def delete(self, *args, **kwargs):
        """Delete this feed and its linked Catalog (which cascades to Collections/Variables/Items)."""
        catalog_id = self.catalog_id
        result = super().delete(*args, **kwargs)
        if catalog_id:
            from georiva.core.models import Catalog

            Catalog.objects.filter(pk=catalog_id).delete()
        return result

    def clean(self):
        super().clean()
        self.refuse_push_fed_catalog()

    def refuse_push_fed_catalog(self):
        """A catalog has one route in (ADR 0034): not a pull feed beside a push feed."""
        if not self.catalog_id:
            return
        from georiva.ingestion.models import PushFeed

        push_feed = PushFeed.objects.filter(catalog_id=self.catalog_id).first()
        if push_feed:
            raise ValidationError(
                {
                    "catalog": _(
                        "This catalog already has a push feed, \u201c%(name)s\u201d. A catalog has at most one feed."
                    )
                    % {"name": push_feed.name}
                }
            )

    def save(self, *args, **kwargs):
        self.refuse_push_fed_catalog()
        super().save(*args, **kwargs)

        from georiva.sources.tasks import update_collection_data_feed_periodic_task

        update_collection_data_feed_periodic_task(sender=self.__class__, instance=self, created=False)


class DataFeedCollectionLink(PolymorphicModel):
    """
    Through model for the DataFeed ↔ Collection M2M.

    Subclasses (e.g. CHIRPSDataFeedCollectionLink) add plugin-specific fields
    (e.g. period) that the Loader merges into the DataSource config at runtime
    via the `config` property.

    Scheduling:
      - interval_minutes: per-collection override; null means use DataFeed.interval_minutes
      - last_run_at: updated after each successful collection run for is_due() checks
    """

    ORGANISATION_LOOKUP = "data_feed__catalog__organisation"

    data_feed = ParentalKey(DataFeed, on_delete=models.CASCADE, related_name="collection_links")
    collection = models.ForeignKey("georivacore.Collection", on_delete=models.CASCADE, related_name="feed_links")

    definition_key = models.CharField(
        max_length=100,
        blank=True,
        help_text="The CollectionDefinition.key used to provision this link.",
    )

    # Per-collection scheduling (overrides DataFeed.interval_minutes when set)
    interval_minutes = models.PositiveIntegerField(
        null=True,
        blank=True,
        validators=[MinValueValidator(5)],
        verbose_name=_("Collection Run Interval"),
        help_text=_("Minutes between runs for this collection. Leave blank to use the feed's global interval."),
    )
    last_run_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        unique_together = ["data_feed", "collection"]
        ordering = ["id"]

    @property
    def effective_interval(self) -> int:
        """Per-collection interval if set, else the feed's global interval."""
        return self.interval_minutes or self.data_feed.interval_minutes

    def is_due(self) -> bool:
        """Return True if this collection is due to run."""
        if not self.data_feed.is_active:
            return False
        if not self.last_run_at:
            return True
        from django.utils import timezone

        next_run = self.last_run_at + timedelta(minutes=self.effective_interval)
        return timezone.now() >= next_run

    @property
    def config(self) -> dict:
        """Per-collection config dict merged into the DataSource config at runtime."""
        return {}

    def __str__(self):
        return f"{self.data_feed_id} → {self.collection_id}"

    # -------------------------------------------------------------------------
    # UI / form discovery
    # -------------------------------------------------------------------------

    @classmethod
    def get_panels(cls) -> list:
        """
        Wagtail panels for the per-collection config fields of this link type.
        Override in subclasses to expose typed fields in the admin form.
        """
        return []

    def has_configurable_fields(self) -> bool:
        """Return True if there are any operator-editable config fields on this link."""
        return bool(self.get_panels())

    @classmethod
    def get_form_class(cls):
        """
        Return a ModelForm for editing this link's configurable fields.

        Always includes interval_minutes (the per-collection schedule override) plus
        any subclass-specific fields declared in get_panels().
        Returns None only when get_panels() is empty (no plugin-specific config).
        """
        from django.forms import modelform_factory
        from wagtail.admin.panels import FieldPanel

        panel_fields = [p.field_name for p in cls.get_panels() if isinstance(p, FieldPanel)]

        if not panel_fields:
            return None

        base_form_class = getattr(cls, "base_form_class", WagtailAdminModelForm)

        all_fields = panel_fields + ["interval_minutes"]
        return modelform_factory(cls, form=base_form_class, fields=all_fields)


class DerivedProduct(models.Model):
    """
    An operator's persisted configuration for one derived product a feed
    produces (ADR-0008). The blueprint is the plugin-declared
    DerivedProductDefinition; this is the saved config the wizard writes and the
    engine reads on every run.

    A child of DataFeed (mirrors DataFeedCollectionLink), so it is inline on the
    feed and revisitable/editable. It is NOT a Collection — one product may emit
    several output Collections; in the chain DAG products are edges, collections
    are nodes.
    """

    ORGANISATION_LOOKUP = "data_feed__catalog__organisation"

    data_feed = ParentalKey(DataFeed, on_delete=models.CASCADE, related_name="derived_products")

    definition_key = models.CharField(
        max_length=100,
        help_text=_("The DerivedProductDefinition.key this config was provisioned from."),
    )
    recipe_type = models.CharField(
        max_length=100,
        help_text=_("The registered recipe this product runs."),
    )
    config = models.JSONField(
        default=dict,
        blank=True,
        help_text=_("Operator options, validated against the definition's config_schema."),
    )
    # Semantic overrides — blank falls back to the plugin's declared label /
    # description, so un-overridden text refreshes on plugin upgrades.
    title = models.CharField(
        max_length=255,
        blank=True,
        help_text=_("Optional display name. Leave blank to use the declared label."),
    )
    description = models.TextField(
        blank=True,
        help_text=_("Optional display description. Leave blank to use the declared one."),
    )
    is_enabled = models.BooleanField(
        default=True,
        help_text=_("Disable to pause this product without deleting its configuration."),
    )
    # Scheduled-trigger param: cadence for products whose trigger_mode is 'scheduled'.
    interval_minutes = models.PositiveIntegerField(
        null=True,
        blank=True,
        validators=[MinValueValidator(5)],
        verbose_name=_("Run Interval"),
        help_text=_("Minutes between runs for a scheduled product. Ignored for event/manual products."),
    )
    # Updated by the scheduled-product beat after each dispatch, for is_due() checks.
    last_run_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        unique_together = ["data_feed", "definition_key"]
        ordering = ["id"]

    @property
    def definition(self):
        """The plugin-declared DerivedProductDefinition this row was provisioned
        from, or None if the declaration is gone (an orphaned row)."""
        from georiva.sources.derivation_invocation import definition_for

        return definition_for(self)

    @property
    def display_label(self) -> str:
        """The name to show on every surface: the operator's title override, else
        the declared label, else the definition key (for an orphan)."""
        if self.title:
            return self.title
        definition = self.definition
        return definition.label if definition else self.definition_key

    @property
    def display_description(self) -> str:
        """The description to show: the operator's override, else the declared
        one (blank if neither)."""
        if self.description:
            return self.description
        definition = self.definition
        return definition.description if definition else ""

    @property
    def effective_interval(self) -> int:
        """Per-product interval if set, else the feed's global interval."""
        return self.interval_minutes or self.data_feed.interval_minutes

    def is_due(self) -> bool:
        """Whether a scheduled product is due to fire (mirrors the feed
        scheduler): never-run products are due; otherwise once the interval has
        elapsed since the last dispatch."""
        if not self.is_enabled:
            return False
        if not self.last_run_at:
            return True
        from django.utils import timezone

        return timezone.now() >= self.last_run_at + timedelta(minutes=self.effective_interval)

    def __str__(self):
        return f"{self.data_feed_id} → {self.definition_key} ({self.recipe_type})"


class DerivedProductInput(models.Model):
    """One declared input of a `DerivedProduct`, resolved to the catalog
    `Collection` it consumes and pinned (ADR-0010 §2).

    The declaration's `InputRef` names a *key* (a raw `CollectionDefinition` key
    or a sibling product's output key); this row is that key resolved once — at
    enable/provision time — to the actual `Collection`, so every runtime joint
    (tier routing, dispatch, input resolution) matches by FK rather than
    re-matching a slug on each event. `source_key` keeps the declared key for
    re-resolution across upgrades and for diagnostics. Deleting the bound
    `Collection` cascades this row away (surfaced as an *unbound* product in a
    later slice)."""

    ORGANISATION_LOOKUP = "product__data_feed__catalog__organisation"

    product = models.ForeignKey(DerivedProduct, on_delete=models.CASCADE, related_name="input_bindings")
    role = models.CharField(max_length=100)
    tier = models.CharField(max_length=20)
    required = models.BooleanField(default=True)
    source_key = models.CharField(
        max_length=100,
        help_text=_("The declared collection key this binding resolved from."),
    )
    collection = models.ForeignKey(
        "georivacore.Collection",
        on_delete=models.CASCADE,
        related_name="derived_product_inputs",
    )

    class Meta:
        unique_together = ["product", "role"]
        ordering = ["id"]

    def __str__(self):
        return f"{self.product_id}:{self.role} ← {self.collection_id} ({self.tier})"


class DerivedProductOutput(models.Model):
    """One declared output of a `DerivedProduct`, resolved to the catalog
    `Collection` it materialises into and pinned (ADR-0010 §2).

    Written from the `Collection`s `materialise_output_collections` get-or-creates
    when the product is enabled, so the chain panel and downstream resolution read
    a product's served/internal collections by FK instead of a catalog+slug query.
    `output_key` keeps the declared key for re-resolution and diagnostics."""

    ORGANISATION_LOOKUP = "product__data_feed__catalog__organisation"

    product = models.ForeignKey(DerivedProduct, on_delete=models.CASCADE, related_name="output_bindings")
    role = models.CharField(max_length=100)
    output_key = models.CharField(
        max_length=100,
        help_text=_("The declared output collection key this binding resolved from."),
    )
    collection = models.ForeignKey(
        "georivacore.Collection",
        on_delete=models.CASCADE,
        related_name="derived_product_outputs",
    )

    class Meta:
        unique_together = ["product", "role"]
        ordering = ["id"]

    def __str__(self):
        return f"{self.product_id}:{self.role} → {self.collection_id}"


# ---------------------------------------------------------------------------
# Acquisition tracking models
# ---------------------------------------------------------------------------


class FetchRun(models.Model):
    """Tracks one fetch run of a DataFeed — the acquisition phase before ingestion."""

    class Status(models.TextChoices):
        RUNNING = "running", "Running"
        COMPLETED = "completed", "Completed"
        FAILED = "failed", "Failed"
        CANCELLED = "cancelled", "Cancelled"
        # A worker died mid-run (power loss, OOM, forced restart) and the
        # stale-run sweep declared it dead. Distinct from FAILED because the
        # source never rejected us — interrupted runs are safe to retry.
        INTERRUPTED = "interrupted", "Interrupted"

    ORGANISATION_LOOKUP = "data_feed__catalog__organisation"

    #: Leads `error_message` of a run the Loader stopped before the end of its plan.
    STOPPED_PREFIX = "Stopped: "

    data_feed = models.ForeignKey(
        DataFeed,
        on_delete=models.CASCADE,
        related_name="fetch_runs",
    )
    resumed_from = models.ForeignKey(
        "self",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="resumes",
        help_text="The run this run retries. Chain depth bounds the retry lineage cap.",
    )
    collection = models.ForeignKey(
        "georivacore.Collection",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="+",
        help_text="The collection this run fetched; a retry is scoped to it. Null on runs that predate the field.",
    )
    retry_due_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text="When the recovery sweep dispatches this run's retry. Null: none due, or the run is parked.",
    )
    parked = models.BooleanField(
        default=False,
        help_text="Ended with failures but the retry lineage is at its cap, so nothing retries it.",
    )
    status = models.CharField(max_length=20, choices=Status.choices, default=Status.RUNNING)
    started_at = models.DateTimeField(auto_now_add=True)
    finished_at = models.DateTimeField(null=True, blank=True)
    phases = models.JSONField(
        default=list,
        blank=True,
        db_default=[],
        help_text="The stages the run's loop named, in order, each with its status, progress and duration "
        "(georiva.core.phases); saved while it runs (ADR 0031 §10).",
    )
    heartbeat_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text="Last re-stamped by the worker running it. A running run whose stamp has gone quiet "
        "is dead (ADR 0031 §9). Null on runs that predate the field: only their age says they are dead.",
    )
    correlation_id = models.UUIDField(
        null=True,
        blank=True,
        db_index=True,
        help_text="The chain this fetch started. The fetch → ingestion hop crosses object storage, so "
        "the Bucket-notification consumer adopts it by looking up the stored file's run (ADR 0030).",
    )

    files_requested = models.IntegerField(default=0)
    files_fetched = models.IntegerField(default=0)
    files_skipped = models.IntegerField(default=0)
    files_failed = models.IntegerField(default=0)
    bytes_transferred = models.BigIntegerField(default=0)
    error_message = models.TextField(blank=True)

    # A harvest run's own counts, in assets (ADR 0042 §4). It has no files, so
    # the file counters above stay zero for it and these stay zero for a fetch.
    # The database holds the default too: a worker still on the previous release
    # keeps writing runs while this column arrives.
    harvest_indexed = models.IntegerField(default=0, db_default=0, help_text="Remote assets this harvest created.")
    harvest_updated = models.IntegerField(default=0, db_default=0, help_text="Remote assets this harvest re-synced.")
    harvest_removed = models.IntegerField(
        default=0, db_default=0, help_text="Remote assets this harvest removed as gone upstream."
    )
    harvest_rejected = models.IntegerField(
        default=0,
        db_default=0,
        help_text="Upstream assets skipped because their href failed the asset host allowlist.",
    )

    class Meta:
        ordering = ["-started_at"]

    def save(self, *args, **kwargs):
        if self._state.adding and self.correlation_id is None:
            self.correlation_id = self._starting_correlation()
        super().save(*args, **kwargs)

    def _starting_correlation(self):
        """A resumed run stays in its interrupted run's chain; otherwise the active chain, or a new one."""
        from georiva.events.context import starting_correlation

        continuing = self.resumed_from.correlation_id if self.resumed_from_id else None
        return starting_correlation(continuing=continuing)

    @classmethod
    def begin(cls, *, data_feed, **fields) -> "FetchRun":
        """Create a running run and record ``FetchRunStarted`` with it, atomically (#498).

        The start is what a file landing mid-fetch points at: until the run finishes
        there is no other event in its chain to name as the cause.
        """
        from django.db import transaction

        from georiva.events.context import current_context, use_context

        active = current_context()
        with transaction.atomic():
            run = cls.objects.create(
                data_feed=data_feed, status=cls.Status.RUNNING, heartbeat_at=timezone.now(), **fields
            )
            continued = active.caused_by if active and active.correlation_id == run.correlation_id else None
            with use_context(run._own_context(caused_by=run._retried_run_end() or continued)):
                record(
                    FetchRunStarted,
                    fetch_run=run,
                    data_feed=data_feed,
                    feed_name=data_feed.name,
                    catalog_slug=data_feed.catalog.slug,
                    collection_slug=run.collection.slug if run.collection_id else "",
                    retry_number=run.resume_generation(),
                )
        return run

    def _own_context(self, *, caused_by):
        """This run's own chain, whoever is acting on it — a sweep finishing a dead
        run speaks in the run's story, not its own."""
        from georiva.events.context import current_context, new_context

        active = current_context()
        return new_context(
            actor=active.actor if active else "celery",
            organisation_id=self.data_feed.catalog.organisation_id,
            correlation_id=self.correlation_id,
            caused_by=caused_by,
        )

    def _retried_run_end(self):
        """The event that ended the run this one retries, if it is a retry: its cause."""
        if not self.resumed_from_id:
            return None
        ended = FetchRunFinished.objects.filter(fetch_run_id=self.resumed_from_id).order_by("-occurred_at")
        return ended.values_list("pk", flat=True).first()

    def file_cause(self):
        """The event a file this run stored hangs from: its start (#498).

        The run is usually still going when its files land, so its finish does not
        exist yet; pointing every file at the start keeps them siblings however
        they race the finish. A run from before starts were recorded falls back to
        its finish, and to nothing while it is still running.
        """
        for model in (FetchRunStarted, FetchRunFinished):
            events = model.objects.filter(fetch_run=self).order_by("-occurred_at")
            cause = events.values_list("pk", flat=True).first()
            if cause is not None:
                return cause
        return None

    #: Terminal statuses that are a Domain event, and the outcome each records.
    #: Cancelled is deliberate and leaves no event; an interrupted run is a failure
    #: from the operator's point of view.
    _EVENT_OUTCOMES = {
        Status.COMPLETED: "completed",
        Status.FAILED: "failed",
        Status.INTERRUPTED: "failed",
    }

    def _finish(self, status, *, retry_after=None, **update_fields) -> bool:
        """End a running run as `status`; return whether it did.

        Only a running run ends. One the sweep has already declared dead, whose
        loop went on and returns now, stays as the sweep left it: its retry is
        due or under way, and owns what the run comes to (ADR 0031 §9)."""
        from django.db import transaction

        with transaction.atomic():
            still_running = (
                type(self)
                .objects.select_for_update()
                .filter(pk=self.pk, status=self.Status.RUNNING)
                .values_list("pk", flat=True)
                .first()
            )
            if still_running is None:
                self.status = type(self).objects.filter(pk=self.pk).values_list("status", flat=True).first()
                logger.warning(
                    "FetchRun %s: finished as %s after it ended %s — left as it is",
                    self.pk,
                    status,
                    self.status,
                )
                return False
            self._end(status, retry_after=retry_after, **update_fields)
        return True

    def _end(self, status, *, retry_after=None, **update_fields):
        from django.db import transaction
        from django.utils import timezone

        from georiva.events.context import use_context

        self.status = status
        self.finished_at = timezone.now()
        for k, v in update_fields.items():
            setattr(self, k, v)
        self._schedule_retry(retry_after)
        fields = ["status", "finished_at", "retry_due_at", "parked"] + list(update_fields.keys())

        outcome = self._EVENT_OUTCOMES.get(status)
        if outcome is None:
            self.save(update_fields=fields)
            return

        # Caused by the run's start; a run never started (one not attempted) by the
        # end of the run it retries, if any.
        started = FetchRunStarted.objects.filter(fetch_run=self).values_list("pk", flat=True).first()
        context = self._own_context(caused_by=started or self._retried_run_end())
        # A run that fetched no files says what it counted instead (ADR 0042 §4).
        harvest_counts = {}
        if not self.data_feed.get_real_instance().fetches_files:
            harvest_counts = {name: getattr(self, name) for name in FetchRunFinished.HARVEST_COUNTS}
        with use_context(context), transaction.atomic():
            self.save(update_fields=fields)
            record(
                FetchRunFinished,
                fetch_run=self,
                data_feed=self.data_feed,
                feed_name=self.data_feed.name,
                catalog_slug=self.data_feed.catalog.slug,
                outcome=outcome,
                files_requested=self.files_requested,
                files_fetched=self.files_fetched,
                files_skipped=self.files_skipped,
                files_failed=self.files_failed,
                error=self.error_message,
                **harvest_counts,
            )

    @property
    def needs_retry(self):
        """Ended in a way a retry can mend: failed, interrupted, or completed with failed rows."""
        if self.status == self.Status.COMPLETED:
            return self.files_failed > 0
        return self.status in (self.Status.FAILED, self.Status.INTERRUPTED)

    def _schedule_retry(self, retry_after=None):
        """Due a retry per the backoff, or park the run once its lineage is at the cap (#480)."""
        from georiva.sources.retry_policy import retry_delay

        self.retry_due_at = None
        self.parked = False
        if not self.needs_retry:
            return
        delay = retry_delay(self.resume_generation(), retry_after)
        if delay is None:
            self.parked = True
        else:
            self.retry_due_at = self.finished_at + delay

    def park(self):
        """Stop retrying this run: no retry is due, and its feed shows a gap."""
        self.retry_due_at = None
        self.parked = True
        type(self).objects.filter(pk=self.pk).update(retry_due_at=None, parked=True)

    def superseded(self) -> bool:
        """Whether a run of this feed begun after this one has completed: what
        a retry that repeats the whole run, as a harvest's does, would redo (#683)."""
        return (
            type(self)
            .objects.filter(
                data_feed_id=self.data_feed_id,
                started_at__gt=self.started_at,
                status=self.Status.COMPLETED,
            )
            .exists()
        )

    def drop_retry(self):
        """No retry is due any more: a later run has done its work. Not parked —
        the run left no gap (#683)."""
        self.retry_due_at = None
        type(self).objects.filter(pk=self.pk).update(retry_due_at=None)

    @property
    def retry_number(self):
        """Which retry the next one would be: 1 for a first run's retry."""
        return self.resume_generation() + 1

    @property
    def retried_as(self):
        """The run that retried this one, if any."""
        return self.resumes.order_by("pk").first()

    def mark_completed(self, retry_after=None, **counters):
        """Complete the run. `counters` are the counter fields its loop owns: the
        file counters for a fetch, the `harvest_*` counts for a harvest."""
        return self._finish(self.Status.COMPLETED, retry_after=retry_after, **counters)

    def mark_failed(self, error="", retry_after=None, **counters):
        """Fail the run; `counters` as for mark_completed, for a run that got part way."""
        return self._finish(self.Status.FAILED, error_message=error, retry_after=retry_after, **counters)

    @property
    def stopped_early(self):
        """Why the run stopped before walking its plan, for a FAILED run, or None (#478)."""
        if self.status != self.Status.FAILED:
            return None
        return self.error_message.removeprefix(self.STOPPED_PREFIX) or None

    def mark_cancelled(self):
        return self._finish(self.Status.CANCELLED)

    def mark_interrupted(self, error="", **fields):
        return self._finish(self.Status.INTERRUPTED, error_message=error, **fields)

    def write_phases(self, phases: list[dict]) -> None:
        """Save the stages of this run while it runs, committed now whatever its
        loop holds open; a run that has ended keeps the stages it ended with."""
        from georiva.core.phases import write_now

        rows = type(self).objects.filter(pk=self.pk, status=self.Status.RUNNING)
        write_now(lambda: rows.update(phases=phases), using=rows.db)

    def resume_generation(self):
        """How many retries deep this run's lineage is: 0 for an original
        run, 1 for its retry, and so on. Walked via resumed_from links."""
        depth = 0
        run = self
        while run.resumed_from_id is not None:
            depth += 1
            run = run.resumed_from
        return depth

    def derive_counters(self):
        """Aggregate fetched/skipped/failed/bytes from this run's FetchedFiles
        without saving — the live truth while a run is still in flight."""
        from django.db.models import Count, Q, Sum

        agg = self.fetched_files.aggregate(
            fetched=Count("id", filter=Q(status=FetchedFile.Status.STORED)),
            skipped=Count("id", filter=Q(status=FetchedFile.Status.SKIPPED)),
            failed=Count("id", filter=Q(status=FetchedFile.Status.FAILED)),
            bytes=Sum("bytes_transferred"),
        )
        return {
            "files_fetched": agg["fetched"],
            "files_skipped": agg["skipped"],
            "files_failed": agg["failed"],
            "bytes_transferred": agg["bytes"] or 0,
        }

    def recompute_counters(self):
        """Re-derive fetched/skipped/failed/bytes from this run's FetchedFiles —
        called after a per-file retry so the run reflects current truth."""
        for field, value in self.derive_counters().items():
            setattr(self, field, value)
        # A parked run whose files were all re-fetched by hand has no gap left.
        if self.parked and self.files_failed == 0 and self.fetched_files.exists():
            self.parked = False
        self.save(
            update_fields=[
                "files_fetched",
                "files_skipped",
                "files_failed",
                "bytes_transferred",
                "parked",
            ]
        )


class FetchedFile(models.Model):
    """Per-file record within a FetchRun."""

    class Status(models.TextChoices):
        # Planned, not yet reached. "Waiting", not "Queued": queued is the
        # loader's remote-provider state.
        PENDING = "pending", "Waiting"
        FETCHING = "fetching", "Fetching"
        STORED = "stored", "Stored"
        SKIPPED = "skipped", "Skipped"
        FAILED = "failed", "Failed"

    ORGANISATION_LOOKUP = "fetch_run__data_feed__catalog__organisation"

    fetch_run = models.ForeignKey(
        FetchRun,
        on_delete=models.CASCADE,
        related_name="fetched_files",
    )
    file_path = models.CharField(max_length=500)
    status = models.CharField(max_length=20, choices=Status.choices, default=Status.PENDING)
    request_payload = models.JSONField(
        null=True,
        blank=True,
        help_text="Serialized FileRequest that produced this file, enabling "
        "per-file re-fetch. Null on records that predate the feature.",
    )
    skip_reason = models.CharField(max_length=255, blank=True)
    error = models.TextField(blank=True)
    # What the failure means for the rest of the run (#477); null unless failed.
    failure_scope = models.CharField(
        max_length=20,
        choices=[(scope.value, scope.label) for scope in FailureScope],
        null=True,
        blank=True,
    )
    bytes_transferred = models.BigIntegerField(default=0)
    started_at = models.DateTimeField(null=True, blank=True)
    completed_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ["id"]
        constraints = [
            # One row per file per run: the plan is created up front and every
            # later step walks that row (#474). The same path across runs is history.
            models.UniqueConstraint(fields=["fetch_run", "file_path"], name="unique_fetched_file_per_run"),
        ]

    def mark_fetching(self):
        from django.utils import timezone

        self.status = self.Status.FETCHING
        self.started_at = timezone.now()
        self.save(update_fields=["status", "started_at"])

    def mark_stored(self, bytes_transferred=0):
        from django.utils import timezone

        self.status = self.Status.STORED
        self.bytes_transferred = bytes_transferred
        self.completed_at = timezone.now()
        self.save(update_fields=["status", "bytes_transferred", "completed_at"])

    def mark_skipped(self, reason=""):
        self.status = self.Status.SKIPPED
        self.skip_reason = reason
        self.save(update_fields=["status", "skip_reason"])

    def mark_failed(self, error="", scope=None):
        """A failure nobody classified is TRANSIENT (#477)."""
        from django.utils import timezone

        self.status = self.Status.FAILED
        self.error = error
        self.failure_scope = scope or FailureScope.TRANSIENT
        self.completed_at = timezone.now()
        self.save(update_fields=["status", "error", "failure_scope", "completed_at"])


# ---------------------------------------------------------------------------
# Task-ferry Job model
# ---------------------------------------------------------------------------


class FetchRunStarted(DomainEvent):
    """A fetch run began (#498).

    Recorded so the files a run stores have an event to name as their cause while
    the run is still going — ``FetchRunFinished`` does not exist until it ends.
    """

    label = "Fetch started"

    fetch_run = models.ForeignKey(FetchRun, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    data_feed = models.ForeignKey(DataFeed, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    feed_name = models.CharField(max_length=255)
    catalog_slug = models.CharField(max_length=255)
    collection_slug = models.CharField(max_length=255, blank=True, default="")
    retry_number = models.IntegerField(default=0, help_text="0 for a first run; n for its n-th retry.")

    class Meta(DomainEvent.Meta):
        indexes = [models.Index(fields=["fetch_run", "-occurred_at"], name="idx_fetchstart_run")]

    def subject_url(self):
        if self.fetch_run_id is None or self.data_feed_id is None:
            return None
        from django.urls import reverse

        return reverse("data_feed_fetch_run_detail", kwargs={"feed_pk": self.data_feed_id, "run_pk": self.fetch_run_id})

    def summary(self):
        subject = f"{self.feed_name} / {self.collection_slug}" if self.collection_slug else self.feed_name
        return f"{subject}: retry {self.retry_number} started" if self.retry_number else f"{subject}: started"


class FetchRunFinished(DomainEvent):
    """A fetch run reached a terminal state (ADR 0030).

    Terminal transitions only: there are no per-file fetch events, because
    ``FetchedFile`` already is that record.
    """

    label = "Fetch finished"

    class Outcome(models.TextChoices):
        COMPLETED = "completed", "Completed"
        FAILED = "failed", "Failed"

    fetch_run = models.ForeignKey(FetchRun, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    data_feed = models.ForeignKey(DataFeed, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    feed_name = models.CharField(max_length=255)
    catalog_slug = models.CharField(max_length=255)
    outcome = models.CharField(max_length=10, choices=Outcome.choices)
    files_requested = models.IntegerField(default=0)
    files_fetched = models.IntegerField(default=0)
    files_skipped = models.IntegerField(default=0)
    files_failed = models.IntegerField(default=0)
    # A harvest run's own counts, in assets (ADR 0042 §4). Null on the event of a
    # run that fetched files: it is these being set that says the run was a harvest.
    harvest_indexed = models.IntegerField(null=True, blank=True)
    harvest_updated = models.IntegerField(null=True, blank=True)
    harvest_removed = models.IntegerField(null=True, blank=True)
    harvest_rejected = models.IntegerField(null=True, blank=True)
    error = models.TextField(blank=True, default="")

    HARVEST_COUNTS = ("harvest_indexed", "harvest_updated", "harvest_removed", "harvest_rejected")

    class Meta(DomainEvent.Meta):
        indexes = [models.Index(fields=["fetch_run", "-occurred_at"], name="idx_fetchfin_run")]

    def subject_url(self):
        if self.fetch_run_id is None or self.data_feed_id is None:
            return None
        from django.urls import reverse

        return reverse("data_feed_fetch_run_detail", kwargs={"feed_pk": self.data_feed_id, "run_pk": self.fetch_run_id})

    def failure_group_key(self):
        # The name stands in once the feed is gone, so its last failures still group together.
        return f"feed:{self.data_feed_id}" if self.data_feed_id else f"feed-name:{self.feed_name}"

    def failure_group(self):
        from django.urls import reverse

        from georiva.events.models import FailureGroup

        url = reverse("data_feed_detail", args=[self.data_feed_id]) if self.data_feed_id else None
        return FailureGroup(key=self.failure_group_key(), label=self.feed_name, url=url)

    @property
    def outcome_class(self):
        return "ok" if self.outcome == self.Outcome.COMPLETED else "failed"

    def snapshot_items(self):
        """A harvest fetched no files, so its event does not list four zeros for them."""
        items = super().snapshot_items()
        if self.harvest_indexed is None:
            return items
        files = {
            self._meta.get_field(name).verbose_name.capitalize()
            for name in ("files_requested", "files_fetched", "files_skipped", "files_failed")
        }
        return [(label, value) for label, value in items if label not in files]

    def summary(self):
        if self.harvest_indexed is not None:
            text = (
                f"{self.feed_name}: {self.harvest_indexed} indexed, {self.harvest_updated} updated, "
                f"{self.harvest_removed} removed, {self.harvest_rejected} rejected"
            )
        else:
            text = (
                f"{self.feed_name}: {self.files_fetched} fetched, "
                f"{self.files_skipped} skipped, {self.files_failed} failed"
            )
        return f"{text} — {self.error.splitlines()[0]}" if self.error else text
