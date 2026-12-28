"""
DerivationRun — per-Production-Unit execution record for the engine.

The write-side analogue of FileIngestion. Serves three roles:
  1. distributed lock (prevents two workers computing the same unit),
  2. state machine (the only record of a failed/in-progress unit, since those
     produce no Published item),
  3. monitoring surface.

Lives in the processing (engine) app — engine bookkeeping, not catalog data.
See docs/adr/0005-generic-derivation-engine.md.
"""

from datetime import timedelta

from django.db import models, transaction
from django.utils import timezone as dj_timezone
from django.utils.translation import gettext_lazy as _
from django_extensions.db.models import TimeStampedModel

from georiva.events.context import ensure_context
from georiva.events.models import DomainEvent
from georiva.events.recording import record
from georiva.organisations.lookups import NOT_ORM_SCOPABLE
from georiva.processing.constants import (
    DERIVATION_LOCK_TIMEOUT_SECONDS,
    FAILED_UNIT_RETRY_AFTER_SECONDS,
    MAX_WORKERS_LOST,
    UNIT_QUEUED_FOR_SECONDS,
)
from georiva.processing.units import unit_hash

#: Long enough for a product's digest (a sha256 in hex), which is a product's engine version (ADR 0066 §11).
VERSION_LENGTH = 64


class DerivationRun(TimeStampedModel):
    # Its only link to the data tree is ``produced_item``, which is null until a
    # run succeeds — so scoping on it would hide every pending run from its own
    # organisation. Runs are reached through an already-scoped product instead
    # (see access.get_via_scoped_parent_or_404).
    ORGANISATION_LOOKUP = NOT_ORM_SCOPABLE

    # Aligned with the run_unit_task hard time limit (see processing/constants):
    # the lock only becomes stealable strictly after Celery would have killed a
    # runaway task, so a live task's lock is never stolen, and a dead worker's
    # unit recovers in ~20 min rather than the old fixed 2h.
    LOCK_TIMEOUT = timedelta(seconds=DERIVATION_LOCK_TIMEOUT_SECONDS)

    #: How long a queued unit is taken to be waiting for a worker (see processing/constants).
    QUEUED_FOR = timedelta(seconds=UNIT_QUEUED_FOR_SECONDS)

    class Status(models.TextChoices):
        PENDING = "pending", "Pending"
        RUNNING = "running", "Running"
        COMPLETED = "completed", "Completed"
        FAILED = "failed", "Failed"
        SKIPPED = "skipped", "Skipped (idempotent no-op)"
        NOT_READY = "not_ready", "Not ready"

    #: The statuses of a unit whose output is as it last left it: what the sweep looks for changed inputs of.
    ENDED_WITH_OUTPUT = (Status.COMPLETED, Status.SKIPPED)
    #: The statuses of a unit no worker has to do with, whatever came of it.
    ENDED = (*ENDED_WITH_OUTPUT, Status.FAILED, Status.NOT_READY)

    class RetryReason(models.TextChoices):
        # Why the most recent RUNNING transition fired. Recorded so an operator
        # can tell a code failure (celery_retry) from an infrastructure reclaim
        # (stale_running_reclaim) from a legitimate freshness recompute
        # (input_stale) from a hand-triggered rerun (manual_rerun).
        # CELERY_RETRY is of rows of before #1078 only: the sweep retries a failed unit.
        INITIAL = "initial", "Initial run"
        CELERY_RETRY = "celery_retry", "Celery auto-retry"
        STALE_RUNNING_RECLAIM = "stale_running_reclaim", "Stale RUNNING reclaimed"
        INPUT_STALE = "input_stale", "Input changed (recompute)"
        MANUAL_RERUN = "manual_rerun", "Manual re-run"
        NOT_READY_SWEEP = "not_ready_sweep", "Inputs ready (sweep revival)"
        INPUT_ARRIVED = "input_arrived", "Required input arrived"
        INPUT_DELETED = "input_deleted", "Input deleted"
        ITEM_DELETED = "item_deleted", "Item deleted (recompute)"
        FAILED_RETRY = "failed_retry", "Failed (sweep retry)"
        MISSED = "missed", "Never queued, or lost while paused"

    engine_type = models.CharField(max_length=100, db_index=True)
    digest = models.CharField(max_length=VERSION_LENGTH)

    # Opaque ProductionUnit: the canonical JSON plus a stable hash used as the
    # lock/identity key (JSON itself is awkward to unique-index).
    unit_key = models.JSONField(default=dict)
    unit_hash = models.CharField(max_length=64, db_index=True)

    input_hash = models.CharField(max_length=64, blank=True)

    # Opaque, engine-uninterpreted grouping key (ADR-0008). The invocation layer
    # stamps it with the product/trigger identity; the tracking UI joins
    # product -> runs by it. NULL means "no product origin" (engine-internal or
    # manual run). The engine never reads or imports the feed layer to set this,
    # preserving the ADR-0005 layering.
    origin = models.CharField(max_length=255, null=True, blank=True, db_index=True)

    status = models.CharField(
        max_length=20,
        choices=Status.choices,
        default=Status.PENDING,
        db_index=True,
    )

    # When the unit was last put on the queue; null once a worker took the message up, whatever came of it.
    queued_at = models.DateTimeField(null=True, blank=True)
    locked_at = models.DateTimeField(null=True, blank=True)
    locked_by = models.CharField(max_length=255, blank=True)

    started_at = models.DateTimeField(null=True, blank=True)
    completed_at = models.DateTimeField(null=True, blank=True)
    error = models.TextField(blank=True)

    # Retry story (#209). `attempts` counts every RUNNING transition (bumped in
    # acquire's atomic claim, so a refused lock never increments); the reason
    # records why the latest attempt fired. No per-attempt history is kept — only
    # the count and the most recent trigger.
    attempts = models.PositiveIntegerField(default=0)
    # How many attempts in a row, before the latest, never ended: their worker died with the
    # lock held. Any attempt that ends starts the count again (ADR 0071).
    workers_lost = models.PositiveSmallIntegerField(default=0, db_default=0)
    # How many attempts in a row failed on the inputs ``failed_inputs`` is the hash of (blank: they were
    # never resolved). An attempt that ends otherwise clears both.
    failures = models.PositiveIntegerField(default=0, db_default=0)
    failed_inputs = models.CharField(max_length=64, blank=True, default="", db_default="")
    last_retry_reason = models.CharField(
        max_length=32,
        choices=RetryReason.choices,
        default=RetryReason.INITIAL,
    )
    last_retry_at = models.DateTimeField(null=True, blank=True)

    produced_item = models.ForeignKey(
        "georivacore.Item",
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="derivation_runs",
    )

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["engine_type", "unit_hash"],
                name="unique_run_per_product_unit",
            ),
        ]
        indexes = [
            models.Index(fields=["engine_type", "status"], name="derivationrun_type_status_idx"),
            models.Index(fields=["status", "locked_at"]),
        ]

    def __str__(self):
        return f"{self.engine_type}[{self.unit_hash[:8]}] {self.status}"

    @property
    def is_stale(self) -> bool:
        if self.status != self.Status.RUNNING or not self.locked_at:
            return False
        return dj_timezone.now() - self.locked_at > self.LOCK_TIMEOUT

    @property
    def lost_too_often(self) -> bool:
        """Whether a unit whose lock has gone stale has now lost its worker ``MAX_WORKERS_LOST`` times in a row."""
        return self.workers_lost + 1 >= MAX_WORKERS_LOST

    @property
    def retry_due(self) -> bool:
        """Whether a failed unit is to be run again though nothing changed: a while after each failure in a
        row, and after the last of ``FAILED_UNIT_RETRY_AFTER_SECONDS`` no more."""
        if self.failures > len(FAILED_UNIT_RETRY_AFTER_SECONDS):
            return False
        if self.completed_at is None:
            return True
        wait = FAILED_UNIT_RETRY_AFTER_SECONDS[max(self.failures, 1) - 1]
        return dj_timezone.now() - self.completed_at >= timedelta(seconds=wait)

    # -- waiting for a worker --------------------------------------------------

    @classmethod
    def waiting_q(cls) -> models.Q:
        """The units whose message is on the queue: queuing one again adds nothing."""
        return models.Q(queued_at__gt=dj_timezone.now() - cls.QUEUED_FOR)

    @classmethod
    def note_queued(cls, engine_type: str, units: list, *, digest: str, origin=None) -> None:
        """Say ``units`` are about to be put on the queue. One never run gets its row here, ``pending``: a unit
        without one was never queued. Called before the message is sent, or a worker could take it up first."""
        now = dj_timezone.now()
        rows = {}
        for unit in units:
            uhash = unit_hash(unit)
            rows[uhash] = cls(
                engine_type=engine_type,
                unit_hash=uhash,
                unit_key=unit,
                digest=digest,
                origin=origin,
                queued_at=now,
            )
        cls.objects.bulk_create(
            rows.values(),
            update_conflicts=True,
            update_fields=["queued_at"],
            unique_fields=["engine_type", "unit_hash"],
            batch_size=1000,
        )

    @classmethod
    def note_not_queued(cls, engine_type: str, units: list) -> None:
        """Say no message of ``units`` is on the queue: it could not be sent, or was taken up."""
        cls.objects.filter(engine_type=engine_type, unit_hash__in=[unit_hash(unit) for unit in units]).update(
            queued_at=None
        )

    @classmethod
    def acquire(
        cls, *, engine_type, digest, unit_key, unit_hash, worker_id="", origin=None, reason=RetryReason.INITIAL
    ) -> "DerivationRun | None":
        """
        Atomically take the lock for (engine_type, unit_hash).

        Returns the locked, RUNNING DerivationRun on success, or None if another
        worker already holds a live lock on this unit.

        ``origin`` is an opaque grouping key (ADR-0008) supplied by the
        invocation layer. It is set when the run is first created and, on a
        re-acquire, updated only when a non-None ``origin`` is given — so an
        engine-internal re-run (origin=None) never clobbers a product's stamp.
        """
        now = dj_timezone.now()
        run, _ = cls.objects.get_or_create(
            engine_type=engine_type,
            unit_hash=unit_hash,
            defaults={
                "digest": digest,
                "unit_key": unit_key,
                "status": cls.Status.PENDING,
                "origin": origin,
            },
        )

        stale_cutoff = now - cls.LOCK_TIMEOUT

        # Lockable when pending/failed/idempotent-noop/not-ready, or a stale run.
        # The attempts bump and retry-reason stamp ride this same conditional
        # UPDATE, so they land iff the claim wins — a refused lock never counts.
        claim_values = dict(
            status=cls.Status.RUNNING,
            digest=digest,
            unit_key=unit_key,
            queued_at=None,
            locked_at=now,
            locked_by=worker_id,
            started_at=now,
            error="",
            attempts=models.F("attempts") + 1,
            # Taken over from a worker that died holding it, or released by one that ended its attempt.
            workers_lost=models.Case(
                models.When(status=cls.Status.RUNNING, then=models.F("workers_lost") + 1), default=models.Value(0)
            ),
            last_retry_reason=reason,
            last_retry_at=now,
        )
        # Only (re)stamp origin when the caller supplies one — an engine-internal
        # re-run (origin=None) must not erase the product origin set originally.
        if origin is not None:
            claim_values["origin"] = origin

        claimed = (
            cls.objects.filter(
                pk=run.pk,
            )
            .filter(
                models.Q(
                    status__in=[
                        cls.Status.PENDING,
                        cls.Status.FAILED,
                        cls.Status.SKIPPED,
                        cls.Status.NOT_READY,
                        cls.Status.COMPLETED,
                    ]
                )
                | models.Q(status=cls.Status.RUNNING, locked_at__lt=stale_cutoff)
            )
            .update(**claim_values)
        )

        if not claimed:
            # Its message is spent: were the unit still said to wait, no sweep would queue it for its inputs.
            cls.objects.filter(pk=run.pk).update(queued_at=None)
            return None

        run.refresh_from_db()
        return run

    # -- transitions ---------------------------------------------------------
    #
    # Each ending is one atomic block: the row update and the attempt event commit
    # together or not at all. Only the worker holding the lock reaches these, which
    # is what makes it the winner — a worker refused the lock in ``acquire`` never
    # gets here, so it writes nothing. The context is whatever the dispatcher
    # carried; the engine never resolves an organisation of its own.

    def _finish_attempt(self, outcome, update_fields, *, produced_item_id=None):
        if outcome != DerivationAttemptFinished.Outcome.FAILED:
            self.failures, self.failed_inputs = 0, ""
        with ensure_context(actor="system:engine"):
            with transaction.atomic():
                self.save(update_fields=[*update_fields, "failures", "failed_inputs", "modified"])
                self.last_event = record(
                    DerivationAttemptFinished,
                    derivation_run=self,
                    outcome=outcome,
                    engine_type=self.engine_type,
                    digest=self.digest,
                    unit_hash=self.unit_hash,
                    unit_key=self.unit_key,
                    attempt_number=self.attempts,
                    retry_reason=self.last_retry_reason,
                    input_hash=self.input_hash,
                    origin=self.origin or "",
                    produced_item_id=produced_item_id if produced_item_id is not None else self.produced_item_id,
                    error=self.error,
                )
        return self.last_event

    def mark_completed(self, *, produced_item=None, input_hash=""):
        self.status = self.Status.COMPLETED
        self.produced_item = produced_item
        self.input_hash = input_hash
        self.completed_at = dj_timezone.now()
        self.locked_at = None
        self.locked_by = ""
        return self._finish_attempt(
            DerivationAttemptFinished.Outcome.COMPLETED,
            ["status", "produced_item", "input_hash", "completed_at", "locked_at", "locked_by"],
        )

    def mark_skipped(self, *, input_hash=""):
        self.status = self.Status.SKIPPED
        self.input_hash = input_hash
        self.completed_at = dj_timezone.now()
        self.locked_at = None
        self.locked_by = ""
        return self._finish_attempt(
            DerivationAttemptFinished.Outcome.SKIPPED,
            ["status", "input_hash", "completed_at", "locked_at", "locked_by"],
        )

    def mark_not_ready(self):
        self.status = self.Status.NOT_READY
        self.locked_at = None
        self.locked_by = ""
        return self._finish_attempt(
            DerivationAttemptFinished.Outcome.NOT_READY,
            ["status", "locked_at", "locked_by"],
        )

    def mark_retracted(self):
        """The unit is no longer ready and the item it produced has been deleted
        (ADR 0041). Parks as ``not_ready``, so the unit is revived like any other
        when its inputs come back; the event names the item that was withdrawn."""
        retracted_item_id = self.produced_item_id
        self.status = self.Status.NOT_READY
        self.produced_item = None
        self.locked_at = None
        self.locked_by = ""
        return self._finish_attempt(
            DerivationAttemptFinished.Outcome.RETRACTED,
            ["status", "produced_item", "locked_at", "locked_by"],
            produced_item_id=retracted_item_id,
        )

    @classmethod
    def fail_lost(cls, pk, *, input_hash="") -> "DerivationRun | None":
        """Fail a unit whose worker was lost ``MAX_WORKERS_LOST`` times in a row, with the inputs of
        ``input_hash``; None if this one was not, or if another worker has taken it up meanwhile.
        It has had its tries: it is not run again on those inputs."""
        with transaction.atomic():
            run = cls.objects.select_for_update().filter(pk=pk).first()
            if run is None or not run.is_stale or not run.lost_too_often:
                return None
            run.mark_failed(
                f"Its worker was lost {run.workers_lost + 1} times in a row while computing it, most likely "
                "killed for using too much memory. It is run again when its inputs change, or by the "
                "run_product command.",
                input_hash=input_hash,
                for_good=True,
            )
        return run

    def mark_failed(self, error: str, *, input_hash="", for_good=False):
        """End the attempt as failed. ``input_hash`` is of the inputs it had, where it got as far as resolving
        them: the sweep runs the unit again at once when they change, and otherwise a few times
        (:attr:`retry_due`), or not at all when it failed ``for_good``."""
        same = not (input_hash and self.failed_inputs) or input_hash == self.failed_inputs
        self.failures = self.failures + 1 if same else 1
        if for_good:
            self.failures = len(FAILED_UNIT_RETRY_AFTER_SECONDS) + 1
        self.failed_inputs = input_hash or self.failed_inputs
        self.status = self.Status.FAILED
        self.error = error or ""
        self.completed_at = dj_timezone.now()
        self.locked_at = None
        self.locked_by = ""
        return self._finish_attempt(
            DerivationAttemptFinished.Outcome.FAILED,
            ["status", "error", "completed_at", "locked_at", "locked_by"],
        )


class DerivationAttemptFinished(DomainEvent):
    """One attempt at a Derivation unit ended (ADR 0030).

    ``DerivationRun`` keeps an attempt count and the latest retry reason and
    nothing about the attempts before it; this is the record of each. The unit's
    identity is snapshotted, so the event stays true after the next attempt has
    overwritten the row. ``produced_item_id`` is a plain column: the event
    outlives the Item, which retention may remove (ADR 0047).
    """

    label = "Derivation attempt"

    class Outcome(models.TextChoices):
        COMPLETED = "completed", "Completed"
        FAILED = "failed", "Failed"
        SKIPPED = "skipped", "Skipped"
        NOT_READY = "not_ready", "Not ready"
        RETRACTED = "retracted", "Retracted"

    derivation_run = models.ForeignKey(
        DerivationRun, null=True, blank=True, on_delete=models.SET_NULL, related_name="+"
    )
    outcome = models.CharField(max_length=10, choices=Outcome.choices)
    engine_type = models.CharField(max_length=100)
    digest = models.CharField(max_length=VERSION_LENGTH)
    unit_hash = models.CharField(max_length=64)
    unit_key = models.JSONField(default=dict)
    attempt_number = models.PositiveIntegerField()
    retry_reason = models.CharField(max_length=32)
    input_hash = models.CharField(max_length=64, blank=True)
    origin = models.CharField(max_length=255, blank=True)
    produced_item_id = models.BigIntegerField(null=True, blank=True)
    error = models.TextField(blank=True, default="")

    class Meta(DomainEvent.Meta):
        indexes = [
            models.Index(fields=["derivation_run", "-occurred_at"], name="idx_derivatt_run"),
            models.Index(fields=["origin", "-occurred_at"], name="idx_derivatt_origin"),
        ]

    def _product(self):
        return DerivedProduct.for_origin(self.origin or self.engine_type)

    def _subject(self) -> str:
        """What was attempted, in words: the product and its unit ("Rain normal · Dekad 1 (Jan 1)"); the
        engine type and digest where no product says it."""
        product = self._product()
        if product is None:
            return f"{self.engine_type} v{self.digest}"
        from .products import unit_title

        try:
            unit = unit_title(product, dict(self.unit_key or {}))
        except Exception:  # noqa: BLE001 — a unit no longer readable is named by the product alone
            unit = ""
        return f"{product.name} · {unit}" if unit else product.name

    def subject_url(self):
        """The product's runs, when this attempt came from a product that still exists."""
        product = self._product()
        if product is None:
            return None
        from django.urls import reverse

        return reverse("products_runs", args=[product.pk])

    def failure_group_key(self):
        return self.origin or self.engine_type

    def failure_group(self):
        from georiva.events.models import FailureGroup

        product = self._product()
        label = product.name if product else self.engine_type
        return FailureGroup(key=self.failure_group_key(), label=label, url=self.subject_url() if product else None)

    def extra_links(self):
        """The lineage of inputs that went into the product — which did not trigger the attempt."""
        if self.produced_item_id is None:
            return []
        from django.urls import reverse

        return [("See inputs", reverse("derivation_attempt_inputs", args=[self.pk]))]

    @property
    def outcome_class(self):
        return "failed" if self.outcome == self.Outcome.FAILED else "ok"

    def summary(self):
        text = f"{self._subject()} — attempt {self.attempt_number}: {self.get_outcome_display()}"
        if self.error:
            text += f" — {self.error.splitlines()[0][:150]}"
        return text


class DerivationLink(models.Model):
    """
    Lineage edge: an Item was derived from one input Item.

    One row per (output, input) edge, tagged with the product's engine type and digest and the
    input hash that produced the output. Item-level granularity. Written by the
    engine; a derived Item follows its inputs out through it (ADR 0041).
    """

    ORGANISATION_LOOKUP = "derived_item__collection__catalog__organisation"

    derived_item = models.ForeignKey(
        "georivacore.Item",
        on_delete=models.CASCADE,
        related_name="derivation_links",
        help_text=_("The item this lineage edge describes"),
    )
    source_item = models.ForeignKey(
        "georivacore.Item",
        on_delete=models.CASCADE,
        related_name="derived_into",
        help_text=_("The input item it was derived from"),
    )

    engine_type = models.CharField(max_length=100)
    digest = models.CharField(max_length=VERSION_LENGTH)
    input_hash = models.CharField(max_length=64)

    created = models.DateTimeField(auto_now_add=True)

    class Meta:
        indexes = [
            models.Index(fields=["derived_item"], name="derivationlink_derived_idx"),
            models.Index(fields=["source_item"], name="derivationlink_source_idx"),
        ]

    def __str__(self):
        return f"{self.derived_item} ⟵ {self.source_item} ({self.engine_type}@{self.digest})"


class DerivedProduct(TimeStampedModel):
    """A workflow an organisation runs to make data from its data (ADR 0066 §1, §7).

    An openEO process graph — the product's own copy, so changing one product never
    changes another — with its fixed arguments, a run mode, a state and the
    collection it writes. It belongs to its organisation, not to a feed or a
    catalog, and may read any collection its organisation can see.

    ``published_digest`` is the digest (``workflows.run.digest``) of what was
    published: the engine runs a live product at that digest, and every output
    records it, so a changed digest rebuilds them.
    """

    ORGANISATION_LOOKUP = "organisation"
    #: A product's units run in the engine as this, followed by its pk: its engine type and its runs' origin.
    ORIGIN_PREFIX = "product:"

    class RunMode(models.TextChoices):
        FIXED = "fixed", _("Once over a fixed range")
        PER_ARRIVAL = "per_arrival", _("For each period that arrives")
        PER_RUN = "per_run", _("For every closed forecast run")

    class State(models.TextChoices):
        DRAFT = "draft", _("Draft")
        LIVE = "live", _("Live")
        PAUSED = "paused", _("Paused")

    organisation = models.ForeignKey(
        "organisations.Organisation", on_delete=models.CASCADE, related_name="derived_products"
    )
    name = models.CharField(max_length=255)
    slug = models.SlugField(max_length=100)
    description = models.TextField(blank=True, default="")
    graph = models.JSONField(help_text=_("The openEO process graph, the product's own copy."))
    arguments = models.JSONField(
        default=dict,
        blank=True,
        help_text=_("Values of the graph's parameters. A fixed product's range is its 'range': [start, end)."),
    )
    variants = models.JSONField(
        default=dict,
        blank=True,
        help_text=_(
            "The list-valued arguments that multiply its units, and what each becomes: 'items' in its one "
            "output collection (a calendar slot), or separate 'collections'."
        ),
    )
    run_mode = models.CharField(max_length=20, choices=RunMode.choices, default=RunMode.FIXED)
    state = models.CharField(max_length=10, choices=State.choices, default=State.DRAFT, db_index=True)
    published_digest = models.CharField(max_length=VERSION_LENGTH, blank=True, default="")
    published_at = models.DateTimeField(null=True, blank=True)
    published_versions = models.JSONField(
        default=dict,
        blank=True,
        help_text=_(
            "The version of each process its graph called when it was published: a later one changes its "
            "digest, and it rebuilds by itself (ADR 0066 §11)."
        ),
    )
    draft = models.JSONField(
        null=True,
        blank=True,
        help_text=_(
            "A published product's edits, waiting to be published: {'graph': …, 'arguments': …, 'variants': …}. "
            "The live version runs as it is until then (ADR 0066 §12)."
        ),
    )
    level_styles = models.JSONField(
        default=dict,
        blank=True,
        help_text=_(
            "How each level of its areas is shown: {'50': {'color': '#f97316', 'name': 'Heavy rain'}}. Not in its "
            "digest and never in its draft: a change shows at once and makes nothing again."
        ),
    )

    output_catalog = models.ForeignKey(
        "georivacore.Catalog",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="+",
        help_text=_("Where the output collection is created; blank for the first input's, if it is this one's."),
    )
    output_collection = models.OneToOneField(
        "georivacore.Collection",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="producing_product",
        help_text=_("The collection this product writes, created when it first runs. No other product writes it."),
    )
    output_variable = models.SlugField(max_length=100, help_text=_("The slug of the Variable the output is in."))
    template = models.CharField(
        max_length=200,
        blank=True,
        default="",
        help_text=_("The id of the template it was made from, if any. Only said: the product is a copy."),
    )

    class Meta:
        # Wagtail model permissions (ADR 0066 §26): view, add and change are Django's own.
        permissions = [
            ("publish_derivedproduct", "Can publish, pause and resume a derived product"),
            ("view_json_derivedproduct", "Can see a derived product's workflow as JSON"),
        ]
        constraints = [
            models.UniqueConstraint(fields=["organisation", "slug"], name="unique_derived_product_slug_per_org"),
        ]
        ordering = ["name"]

    def __str__(self):
        return self.name

    @property
    def engine_type(self) -> str:
        return f"{self.ORIGIN_PREFIX}{self.pk}"

    @classmethod
    def for_origin(cls, origin: str):
        """The product an engine type or origin (``product:<pk>``) names, or ``None``."""
        pk = (origin or "").removeprefix(cls.ORIGIN_PREFIX)
        if not origin or not origin.startswith(cls.ORIGIN_PREFIX) or not pk.isdigit():
            return None
        return cls.objects.filter(pk=int(pk)).first()

    def digest(self, versions: dict | None = None) -> str:
        """The digest of the product as it stands (ADR 0066 §11), with the processes it calls at
        ``versions`` (their registered versions by default).

        A variant's values are not in it: changing them adds and retracts units, and
        rebuilds no other (§12). Which arguments are variants is.
        """
        from georiva.processing.workflows.run import digest

        return digest(self.graph, self.fixed_arguments(), variants=self.variants, versions=versions)

    def fixed_arguments(self) -> dict:
        """Its arguments but its variants' values, which each unit has one of."""
        return {name: value for name, value in (self.arguments or {}).items() if name not in (self.variants or {})}


class _ProductOutputEvent(DomainEvent):
    """What a product output event snapshots: the product, its unit, the Item and its summary."""

    product = models.ForeignKey(DerivedProduct, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    product_slug = models.CharField(max_length=100)
    product_name = models.CharField(max_length=255)
    unit_hash = models.CharField(max_length=64)
    unit_key = models.JSONField(default=dict)
    collection = models.ForeignKey(
        "georivacore.Collection", null=True, blank=True, on_delete=models.SET_NULL, related_name="+"
    )
    collection_slug = models.CharField(max_length=255)
    catalog_slug = models.CharField(max_length=255)
    produced_item_id = models.BigIntegerField(null=True, blank=True)
    item_time = models.DateTimeField(null=True, blank=True)
    #: A calendar normal's baseline years ``[first, last]`` (ADR 0066 §17); ``None`` for any other Item.
    item_baseline = models.JSONField(null=True, blank=True)
    #: Not ``summary``, which is every event's one line for the History panel.
    output_summary = models.JSONField(
        default=dict,
        blank=True,
        help_text=_("Computed from the output. A raster: min, max, mean and valid_cells."),
    )

    class Meta(DomainEvent.Meta):
        abstract = True

    @property
    def item_time_label(self) -> str:
        """What the Item is for, in words: its calendar slot over its baseline for a normal ("December,
        1991–2020"), whose time is a storage key only (ADR 0066 §17); else its date."""
        from georiva.geoprocessing import slots

        slot = next((value for value in (self.unit_key or {}).values() if slots.is_slot(value)), None)
        if slot is not None:
            return slots.label(slot, self.item_baseline)
        return self.item_time.strftime("%Y-%m-%d") if self.item_time else ""

    def subject_url(self):
        if self.collection_id is None:
            return None
        from django.urls import reverse

        return reverse("collection_items_list", args=[self.collection_id])

    def failure_group_key(self):
        return f"{DerivedProduct.ORIGIN_PREFIX}{self.product_id}" if self.product_id else ""

    #: What happened to the outputs, for a fold of several: "published", "retracted".
    done = ""

    @classmethod
    def fold_heading(cls, events):
        """Several together are one act of their product: ``"36 outputs of Dekadal normal published"``."""
        names = list(dict.fromkeys(event.product_name for event in events))
        noun = "output" if len(events) == 1 else "outputs"
        of = names[0] if len(names) == 1 else f"{len(names)} products"
        return f"{len(events)} {noun} of {of} {cls.done}"


class ProductOutputPublished(_ProductOutputEvent):
    """A product's unit wrote its output Item (ADR 0066 §15).

    Its summary lets a later step act on the output without reading it again.
    ``DerivationAttemptFinished`` is the record of the build; this is the record of
    what the build published.
    """

    label = "Product output published"
    done = "published"

    class Meta(_ProductOutputEvent.Meta):
        indexes = [models.Index(fields=["product", "-occurred_at"], name="idx_prodout_pub_product")]

    def summary(self):
        where = f"{self.catalog_slug}/{self.collection_slug}"
        return f"{self.product_name}: item {self.produced_item_id} published to {where}"


class ProductOutputRetracted(_ProductOutputEvent):
    """A product's output Item was withdrawn (ADR 0066 §15, ADR 0041).

    The summary is the one it was published with: what was withdrawn, not read again.
    """

    label = "Product output retracted"
    done = "retracted"

    class Meta(_ProductOutputEvent.Meta):
        indexes = [models.Index(fields=["product", "-occurred_at"], name="idx_prodout_ret_product")]

    def summary(self):
        where = f"{self.catalog_slug}/{self.collection_slug}"
        return f"{self.product_name}: item {self.produced_item_id} retracted from {where}"
