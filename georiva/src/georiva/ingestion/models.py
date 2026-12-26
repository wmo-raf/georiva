"""
GeoRiva Ingestion Log

Tracks every file that enters the system through any bucket.
Provides atomic locking to prevent duplicate processing and
handles crash recovery through stale lock detection.

Lifecycle:
    pending → processing (locked) → completed
                                  → failed → processing (retry) → ...

Only a file ingested whole is completed. One of which a timestep, a variable or a collection
was lost is failed like any other — its source kept, retried up to MAX_RETRIES — and told
apart by the items it did write (``is_partial``).

Crash recovery:
    processing (stale lock) → reclaimed by sweep/retry → processing → ...
    A lock is stale once its worker has not beaten for LOCK_TIMEOUT, however long it has run.

Max retries exceeded:
    failed (retry_count >= max_retries) → manual intervention required
"""

import logging
import os
from bisect import bisect_left, bisect_right
from datetime import timedelta
from functools import partial

from django.contrib.postgres.fields import ArrayField
from django.core.exceptions import ValidationError
from django.core.validators import MinValueValidator
from django.db import models, transaction
from django.db.models import Max, Q
from django.utils import timezone as dj_timezone
from django.utils.translation import gettext
from django.utils.translation import gettext_lazy as _

from georiva.core.utils import utc_label
from georiva.events.context import ensure_context, update_context, use_context
from georiva.events.models import DomainEvent
from georiva.events.recording import record
from georiva.ingestion.live_updates import publish_file_status
from georiva.organisations.lookups import NOT_ORM_SCOPABLE

logger = logging.getLogger(__name__)


def record_sweep_intervention(sweep: str, reason: str, file_ingestion_id, bucket: str, file_path: str) -> None:
    """Write ``SweepIntervened`` for one file, under the chain the file already belongs to."""
    from georiva.events.context import use_context
    from georiva.ingestion.chains import context_for_revival

    with use_context(context_for_revival(bucket, file_path, sweep)):
        write_sweep_intervention(sweep, reason, file_ingestion_id, bucket, file_path)


def write_sweep_intervention(sweep: str, reason: str, file_ingestion_id, bucket: str, file_path: str) -> DomainEvent:
    """The write itself, under whatever context is active — for a sweep that also dispatches inside it.

    Returns the event, so the sweep can name it as the cause of what it re-dispatches.
    """
    from georiva.events.models import SweepIntervened

    return record(
        SweepIntervened,
        sweep_name=sweep,
        reason=reason,
        target_kind="file_ingestion",
        target_id=file_ingestion_id,
        target_label=f"{bucket}:{file_path}",
    )


def organisation_id_for_key(file_path: str):
    """The organisation a storage key belongs to: its first segment is the slug.

    ``None`` when the slug names no organisation — a misaddressed delivery, which
    is recorded as an unattributed event rather than guessed into someone's.
    """
    from georiva.organisations.models import Organisation

    slug = file_path.split("/", 1)[0]
    return Organisation.objects.filter(slug=slug).values_list("pk", flat=True).first()


class FileIngestionQuerySet(models.QuerySet):
    #: A worker saying it is still at a file changes nothing about the file.
    NOT_A_CHANGE = frozenset({"heartbeat_at"})

    def update(self, **fields):
        """An UPDATE that moves ``updated_at``, which ``auto_now`` does only for ``save()``.

        Every transition of a file is one of these, and readers of ``updated_at`` go by when it
        last changed: how long it has been waiting, how long it has been done with, which
        file was active last. A caller that names ``updated_at`` itself has its way.
        """
        if fields.keys() - self.NOT_A_CHANGE:
            fields.setdefault("updated_at", dj_timezone.now())
        return super().update(**fields)

    update.alters_data = True


class FileIngestion(models.Model):
    """Per-file record of processing a single file from MinIO into STAC items and assets."""

    # Written before its collections are known, so there is no FK chain to an
    # organisation to follow. Its owner is the first segment of ``file_path`` —
    # the org slug, by the storage grammar — and the one listing that shows these
    # (the ingestion SSE snapshot) filters on that prefix directly. That is why it
    # is not a snippet: it is read on the ingestion pages, never on generic ones.
    ORGANISATION_LOOKUP = NOT_ORM_SCOPABLE

    objects = FileIngestionQuerySet.as_manager()

    class Status(models.TextChoices):
        PENDING = "pending", "Pending"
        PROCESSING = "processing", "Processing"
        COMPLETED = "completed", "Completed"
        FAILED = "failed", "Failed"

    # =========================================================================
    # Identity — unique per file
    # =========================================================================

    bucket = models.CharField(
        max_length=50,
        help_text="Origin bucket type: 'incoming' or 'sources'",
    )
    file_path = models.CharField(
        max_length=500,
        help_text="Path relative to bucket root: {org}/{catalog}/{collection}/{filename}",
    )

    # =========================================================================
    # State
    # =========================================================================

    status = models.CharField(
        max_length=20,
        choices=Status.choices,
        default=Status.PENDING,
        db_index=True,
    )

    # Lock management
    locked_at = models.DateTimeField(null=True, blank=True)
    locked_by = models.CharField(
        max_length=100,
        blank=True,
        default="",
        help_text="Worker ID that holds the lock",
    )
    heartbeat_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text="When the worker holding the lock last said it was still at it.",
    )
    retry_count = models.IntegerField(default=0)

    # =========================================================================
    # Result
    # =========================================================================

    completed_at = models.DateTimeField(null=True, blank=True)
    archive_path = models.CharField(max_length=500, blank=True, default="")
    items_created = models.IntegerField(default=0)
    assets_created = models.IntegerField(default=0)
    error = models.TextField(blank=True, default="")
    read_version = models.CharField(
        max_length=200,
        blank=True,
        default="",
        help_text=(
            "Which write of the key the last ingestion read (Bucket.version_of), or 'none' when it found nothing "
            "there. A file still stored under the key as another write is one it never read."
        ),
    )
    read_digest = models.CharField(
        max_length=64,
        blank=True,
        default="",
        help_text=(
            "SHA-256 of the file the last completed ingestion read from sources: what tells a file fetched again "
            "unchanged from a corrected one."
        ),
    )
    source_unsettled = models.BooleanField(
        default=False,
        help_text=(
            "Completed, but its source file is not yet archived (where the catalog asks for it) and deleted. "
            "The Sweep finishes that."
        ),
    )

    not_held = models.TextField(
        blank=True,
        default="",
        help_text=(
            "What the last ingestion found the file not to hold of the variables its collections ask for, "
            "one line each. Not a failure."
        ),
    )

    # =========================================================================
    # Collections M2M — populated after _resolve_collections() succeeds,
    # before per-collection processing begins. Authoritative record of which
    # collections a file touched or attempted to touch.
    # =========================================================================

    collections = models.ManyToManyField(
        "georivacore.Collection",
        blank=True,
        related_name="file_ingestions",
    )

    # =========================================================================
    # Metadata
    # =========================================================================

    reference_time = models.DateTimeField(null=True, blank=True)
    file_size = models.BigIntegerField(null=True, blank=True)

    # =========================================================================
    # Timestamps
    # =========================================================================

    created_at = models.DateTimeField(auto_now_add=True)
    #: When its state last changed: every ``update()`` moves it, a heartbeat apart.
    updated_at = models.DateTimeField(auto_now=True)

    force_reingest = models.BooleanField(default=False)

    # Processing summary — populated after ingestion completes
    variables_discovered = models.IntegerField(null=True)
    valid_time_start = models.DateTimeField(null=True)
    valid_time_end = models.DateTimeField(null=True)
    timestep_count = models.IntegerField(null=True)

    # =========================================================================
    # Configuration
    # =========================================================================

    MAX_RETRIES = 3

    #: ``read_version`` of an attempt that found nothing stored under its key: any write is one it never read.
    NO_WRITE = "none"

    #: The error of a file an operator cancelled, which is how it is told from one that broke.
    CANCELLED = "Cancelled by operator"
    RETRIES_EXHAUSTED = "Gave up after {max} attempts without finishing"
    LOCK_TIMEOUT = timedelta(minutes=30)
    #: How long a fetched file that failed for good is left before its source is asked for it again.
    REFETCH_WAIT = timedelta(days=1)
    #: A feed that ticks once a day does so a little early as often as late.
    REFETCH_SLACK = timedelta(hours=1)
    # A pending row older than this has lost its dispatched task (#401).
    PENDING_TIMEOUT = timedelta(minutes=45)

    class Meta:
        unique_together = ["bucket", "file_path"]
        indexes = [
            models.Index(
                fields=["status", "created_at"],
                name="idx_ingestion_status_created",
            ),
            models.Index(
                fields=["status", "locked_at"],
                name="idx_ingestion_status_locked",
            ),
            models.Index(
                fields=["bucket", "status"],
                name="idx_ingestion_bucket_status",
            ),
        ]
        ordering = ["-created_at"]

    def __str__(self):
        return f"{self.bucket}:{self.file_path} [{self.status}]"

    # =========================================================================
    # Properties
    # =========================================================================

    @property
    def is_stale(self) -> bool:
        """A lock is stale once its worker has not been heard from for LOCK_TIMEOUT."""
        if self.status != self.Status.PROCESSING:
            return False
        heard = max((m for m in (self.locked_at, self.heartbeat_at) if m), default=None)
        return heard is None or dj_timezone.now() - heard > self.LOCK_TIMEOUT

    @classmethod
    def _stale_locks(cls) -> Q:
        """The rows ``is_stale`` holds for, as a filter. One with no lock time is left out."""
        cutoff = dj_timezone.now() - cls.LOCK_TIMEOUT
        quiet = Q(heartbeat_at__isnull=True) | Q(heartbeat_at__lt=cutoff)
        return Q(status=cls.Status.PROCESSING, locked_at__lt=cutoff) & quiet

    @property
    def is_partial(self) -> bool:
        """Whether it is failed with some of its data in the catalog: the rest was lost, by this
        attempt or an earlier one. A file an operator cancelled is that, whatever it had written."""
        return self.status == self.Status.FAILED and self.items_created > 0 and not self.was_cancelled

    @property
    def status_label(self) -> str:
        """Its status in words, telling a partly ingested file from one that gave nothing."""
        return gettext("Partly ingested") if self.is_partial else self.get_status_display()

    @property
    def can_retry(self) -> bool:
        """Check if file hasn't exceeded max retries."""
        return self.retry_count < self.MAX_RETRIES

    @property
    def duration_seconds(self) -> float | None:
        """Processing duration if completed."""
        if self.completed_at and self.locked_at:
            return (self.completed_at - self.locked_at).total_seconds()
        return None

    # =========================================================================
    # Lock acquisition
    # =========================================================================

    @classmethod
    def register(cls, bucket: str, file_path: str, **kwargs) -> tuple["FileIngestion", bool]:
        """
        Register a file in the log. Returns (log, created).

        If the file is already registered, returns the existing record.
        Extra kwargs are passed to defaults (reference_time, etc).
        """
        defaults = {
            "status": cls.Status.PENDING,
        }
        defaults.update(kwargs)

        return cls.objects.get_or_create(
            bucket=bucket,
            file_path=file_path,
            defaults=defaults,
        )

    @classmethod
    def acquire(cls, bucket: str, file_path: str, worker_id: str = None) -> bool:
        """
        Atomically acquire a processing lock.

        Returns True if lock was acquired, False if file is already
        being processed or has completed.

        Handles:
            1. Pending files → lock
            2. Failed files under retry limit → lock and retry
            3. Stale processing locks → reclaim
        """
        if worker_id is None:
            worker_id = f"worker-{os.getpid()}"

        now = dj_timezone.now()

        # Case 1 & 2: pending or retryable failed
        updated = cls.objects.filter(
            bucket=bucket,
            file_path=file_path,
            status__in=[cls.Status.PENDING, cls.Status.FAILED],
            retry_count__lt=cls.MAX_RETRIES,
        ).update(
            status=cls.Status.PROCESSING,
            locked_at=now,
            locked_by=worker_id,
            heartbeat_at=None,
            retry_count=models.F("retry_count") + 1,
        )

        if updated:
            publish_file_status(bucket, file_path)
            return True

        # Case 3: stale lock — worker probably crashed
        updated = cls.objects.filter(
            cls._stale_locks(),
            bucket=bucket,
            file_path=file_path,
            retry_count__lt=cls.MAX_RETRIES,
        ).update(
            locked_at=now,
            locked_by=worker_id,
            heartbeat_at=None,
            retry_count=models.F("retry_count") + 1,
        )

        if updated:
            publish_file_status(bucket, file_path)
        return updated > 0

    @classmethod
    def beat(cls, bucket: str, file_path: str, worker_id: str) -> bool:
        """Say ``worker_id`` is still at the file. False when the file is no longer its own."""
        return bool(
            cls.objects.filter(cls._held_by(worker_id), bucket=bucket, file_path=file_path).update(
                heartbeat_at=dj_timezone.now()
            )
        )

    @classmethod
    def _held_by(cls, worker_id: str) -> Q:
        return Q(status=cls.Status.PROCESSING, locked_by=worker_id)

    # =========================================================================
    # State transitions
    # =========================================================================

    @classmethod
    def mark_completed(
        cls,
        bucket: str,
        file_path: str,
        archive_path: str = "",
        items_created: int = 0,
        assets_created: int = 0,
        variables_discovered: int = None,
        valid_time_start=None,
        valid_time_end=None,
        timestep_count: int = None,
        read_version: str = "",
        read_digest: str = "",
        locked_by: str = None,
        source_unsettled: bool = False,
    ) -> bool:
        """Mark a file as successfully processed: all of it. Returns whether it was marked.

        With ``locked_by``, only while that worker holds the file's lock: one that lost it
        must not write over the ending another worker recorded. ``source_unsettled`` says
        its source file is still to be archived and deleted (``record_settled``).

        The sole writer of COMPLETED, which is why the model-run hook hangs here
        rather than off a ``post_save`` receiver: this is a bulk ``update()`` and
        emits no ``post_save`` at all.
        """
        completed_at = dj_timezone.now()
        with ensure_context(actor="system:ingestion", organisation_id=organisation_id_for_key(file_path)):
            with transaction.atomic():
                held = cls._held_by(locked_by) if locked_by else Q()
                updated = cls.objects.filter(held, bucket=bucket, file_path=file_path).update(
                    status=cls.Status.COMPLETED,
                    completed_at=completed_at,
                    archive_path=archive_path,
                    items_created=items_created,
                    assets_created=assets_created,
                    error="",
                    variables_discovered=variables_discovered,
                    valid_time_start=valid_time_start,
                    valid_time_end=valid_time_end,
                    timestep_count=timestep_count,
                    read_version=read_version or "",
                    read_digest=read_digest or "",
                    source_unsettled=source_unsettled,
                )
                if updated:
                    cls._record_finished(bucket, file_path, FileIngestionFinished.Outcome.COMPLETED)
            if updated:
                cls._record_run_arrival(bucket, file_path, completed_at)
        return bool(updated)

    @classmethod
    def _record_run_arrival(cls, bucket: str, file_path: str, completed_at, *, whole: bool = True, only=None):
        """Open (or reopen) the ``RunIngestion`` this file belongs to (ADR 0026).

        Runs after the row is COMPLETED so ``RunIngestion.file_count``, which
        counts completed files, already includes this one.

        A file only partly ingested (``whole=False``) has put data into the run, so the
        run exists and is open; but the file has not arrived, so it is not counted and no
        closer is asked about its evidence. Should it never be ingested whole, the run
        closes on quiet, the weakest claim there is.

        Only forecast collections have run boundaries, and the collections M2M is
        written during ingestion — before this point, and only once resolution
        succeeded. A file that failed resolution has no collections and opens
        nothing. ``only`` narrows it to some of them. Never allowed to fail the ingestion it is bookkeeping for.
        """
        try:
            log = (
                cls.objects.filter(bucket=bucket, file_path=file_path)
                .prefetch_related("collections")
                .only("id", "reference_time")
                .first()
            )
            if log is None or log.reference_time is None:
                return
            from georiva.ingestion.run_closers import (
                close_if_declared_set_complete,
                close_if_files_per_run_reached,
                close_if_upload_batches_complete,
            )

            for collection in log.collections.all():
                if not collection.is_forecast or (only is not None and collection.pk not in only):
                    continue
                run, _reopened = RunIngestion.record_file(collection, log.reference_time, completed_at)
                if run is None or not whole:
                    continue
                # The evidence-based closers are checked on arrival, not on a
                # timer: the last file to arrive is when their conditions become
                # true, and each is a stronger claim than the quiet period that
                # would otherwise close the run 20 minutes later. (An upload batch
                # can also settle last; ``UploadSession`` asks then.) Neither fires
                # when its route did not produce this run — both return False on
                # no evidence.
                if not close_if_declared_set_complete(run) and not close_if_files_per_run_reached(run):
                    close_if_upload_batches_complete(run)
        except Exception:
            logger.exception("RunIngestion bookkeeping failed for %s:%s", bucket, file_path)

    def record_missed_arrival(self) -> None:
        """Record this completed file's arrival in its model run, unless the run has heard of it.

        For a worker killed right after recording the file as completed, and before this. A run
        whose last file completed no earlier has counted this one too. Safe to repeat: a run
        that knows of the file is left closed.
        """
        if self.reference_time is None:
            return
        heard = RunIngestion.objects.filter(
            collection=models.OuterRef("pk"),
            reference_time=self.reference_time,
            last_file_at__gte=self.completed_at,
        )
        missed = set(self.collections.filter(~models.Exists(heard), is_forecast=True).values_list("pk", flat=True))
        if missed:
            logger.warning("Its model run never heard of %s:%s, telling it", self.bucket, self.file_path)
            self._record_run_arrival(self.bucket, self.file_path, self.completed_at, only=missed)

    @classmethod
    def mark_failed(
        cls,
        bucket: str,
        file_path: str,
        error: str,
        *,
        outcome=None,
        unattributed=False,
        locked_by=None,
        only_if=None,
        **fields,
    ) -> bool:
        """Mark a file as failed. Releases the lock for future retry.

        ``outcome`` is the event's ending: ``failed`` by default, ``refused`` for a
        file turned away rather than one that broke. ``unattributed`` records the
        event under no organisation at all — for a key whose organisation or
        catalog cannot be trusted to exist, so it is nobody's to show. ``fields``
        are written in the same UPDATE. With ``locked_by``, only while that worker holds the
        file's lock; with ``only_if``, a ``Q``, only while its row meets it. Returns whether
        it was marked.
        """
        held = (only_if or Q()) & (cls._held_by(locked_by) if locked_by else Q())
        with ensure_context(actor="system:ingestion", organisation_id=organisation_id_for_key(file_path)):
            if unattributed:
                update_context(organisation_id=None)
            return cls._fail(held, bucket, file_path, error, outcome=outcome, **fields)

    @classmethod
    def mark_partial(
        cls,
        bucket: str,
        file_path: str,
        error: str,
        *,
        items_created: int,
        assets_created: int,
        read_version: str = "",
        **fields,
    ) -> bool:
        """Fail a file of which some was written and some was lost; ``error`` says what.

        An ordinary failure for the Sweep: the source is kept and ingested again whole while
        attempts remain. What sets it apart is what it wrote, which its row counts, its event
        names (``partial``) and its model run is opened by. Returns whether it was marked.
        """
        marked = cls.mark_failed(
            bucket,
            file_path,
            error,
            outcome=FileIngestionFinished.Outcome.PARTIAL,
            items_created=items_created,
            assets_created=assets_created,
            read_version=read_version or "",
            **fields,
        )
        if marked:
            with ensure_context(actor="system:ingestion", organisation_id=organisation_id_for_key(file_path)):
                cls._record_run_arrival(bucket, file_path, dj_timezone.now(), whole=False)
        return marked

    @classmethod
    def _fail(cls, condition, bucket: str, file_path: str, error: str, *, outcome=None, **fields) -> bool:
        """Fail a file and release its lock, if its row still meets ``condition``; returns whether it did.

        The condition is part of the UPDATE, so of those who would end the file only one
        does, and only it writes the event. ``fields`` are written with it.
        """
        with transaction.atomic():
            updated = cls.objects.filter(condition, bucket=bucket, file_path=file_path).update(
                status=cls.Status.FAILED,
                locked_at=None,
                locked_by="",
                heartbeat_at=None,
                error=error[:2000],
                **fields,
            )
            if updated:
                cls._record_finished(bucket, file_path, outcome or FileIngestionFinished.Outcome.FAILED)
        return bool(updated)

    @classmethod
    def mark_refused(cls, bucket: str, file_path: str, error: str, *, read_version: str = "", locked_by=None) -> bool:
        """Refuse a file the pipeline read and turned away (ADR 0056).

        Recorded as ``refused`` with its retries used up, in the same UPDATE, so the
        Sweep never retries it: the same write under the same feed settings would be
        refused again. The file stays where it is. A new write to its key ingests
        again (the consumer, or the Sweep by ``read_version``); so does an
        operator's Retry (``reset_for_reingest``). A run time an earlier write gave
        the row is cleared: this write has none.
        """
        return cls.mark_failed(
            bucket,
            file_path,
            error,
            locked_by=locked_by,
            outcome=FileIngestionFinished.Outcome.REFUSED,
            retry_count=cls.MAX_RETRIES,
            read_version=read_version or "",
            reference_time=None,
        )

    @property
    def was_cancelled(self) -> bool:
        """Whether it is failed because an operator cancelled it, rather than because it broke."""
        return self.status == self.Status.FAILED and self.error == self.CANCELLED

    def refused_at(self):
        """When its last attempt was refused, or None when it was not (ADR 0056)."""
        if self.status != self.Status.FAILED:
            return None
        last = self._last_finished()
        if last is None or last.outcome != FileIngestionFinished.Outcome.REFUSED:
            return None
        return last.occurred_at

    def last_ended_at(self):
        """When its last attempt ended, however it did, or None when none is recorded."""
        last = self._last_finished()
        return last.occurred_at if last is not None else None

    def _last_finished(self):
        return FileIngestionFinished.objects.filter(file_ingestion=self).order_by("-occurred_at").first()

    @classmethod
    def fail_if_held_by(cls, bucket: str, file_path: str, locked_by: str, error: str) -> bool:
        """Fail a file still locked by ``locked_by`` — the job crashed holding it."""
        held = cls._held_by(locked_by)
        with ensure_context(actor="system:ingestion", organisation_id=organisation_id_for_key(file_path)):
            return cls._fail(held, bucket, file_path, error)

    @classmethod
    def mark_cancelled(cls, bucket: str, file_path: str, worker_id: str, *, waiting: bool = False) -> bool:
        """End a file whose job an operator cancelled: one held by ``worker_id`` or, with ``waiting``, one
        no job has taken yet.

        Its retries are used up in the same UPDATE, so neither the Sweep nor another job
        queued for it takes it up again; an operator's Retry or a new write does
        (``reset_for_reingest``). A file another job holds, or one that has ended, is left.
        """
        cancelled = cls._held_by(worker_id)
        if waiting:
            cancelled |= Q(status=cls.Status.PENDING)
        with ensure_context(actor="system:ingestion", organisation_id=organisation_id_for_key(file_path)):
            return cls._fail(cancelled, bucket, file_path, cls.CANCELLED, retry_count=cls.MAX_RETRIES)

    @classmethod
    def _record_finished(cls, bucket: str, file_path: str, outcome: str):
        """Write ``FileIngestionFinished`` from the row as the winning UPDATE left it, and publish its status."""
        publish_file_status(bucket, file_path)
        log = cls.objects.filter(bucket=bucket, file_path=file_path).first()
        if log is None:
            return None
        touched = [
            f"{catalog}/{collection}" for catalog, collection in log.collections.values_list("catalog__slug", "slug")
        ]
        return record(
            FileIngestionFinished,
            file_ingestion=log,
            outcome=outcome,
            bucket=bucket,
            file_path=file_path,
            collections_touched=sorted(touched),
            items_created=log.items_created,
            assets_created=log.assets_created,
            retry_count=log.retry_count,
            error=log.error,
        )

    # =========================================================================
    # The source file of a completed ingestion
    # =========================================================================

    def _while_unsettled(self):
        """This row, only as long as the ingestion it was read from is still the one waiting."""
        return type(self).objects.filter(
            pk=self.pk, status=self.Status.COMPLETED, completed_at=self.completed_at, source_unsettled=True
        )

    def awaits_settling(self) -> bool:
        return self._while_unsettled().exists()

    def record_archived(self, archive_path: str) -> None:
        self._while_unsettled().update(archive_path=archive_path)
        self.archive_path = archive_path

    def record_settled(self) -> None:
        """Its source is archived where asked and gone: nothing is left to do or to say."""
        if self._while_unsettled().update(source_unsettled=False, error="") and self.error:
            publish_file_status(self.bucket, self.file_path)

    def record_unchanged_copy(self, version: str) -> bool:
        """The write ``version`` of this completed file holds what it was ingested from; whether to delete it.

        Not when its archive is still waiting for a copy: this write is then the one to
        archive. ``updated_at`` moves, so a file its source keeps offering is remembered
        for as long as it does (``prune_old_records``). Nor when a Reingest was asked for
        meanwhile, which needs the file.
        """
        if self._while_unsettled().update(read_version=version):
            return False
        as_it_was = type(self).objects.filter(
            pk=self.pk, status=self.Status.COMPLETED, completed_at=self.completed_at, force_reingest=False
        )
        return bool(as_it_was.update(updated_at=dj_timezone.now()))

    def record_unsettled(self, reason: str) -> None:
        """Its source is kept for ``reason``. ``updated_at`` moves, so the Sweep tries others first."""
        if self._while_unsettled().update(error=reason[:2000]):
            publish_file_status(self.bucket, self.file_path)

    @classmethod
    def get_unsettled(cls, limit: int = 50):
        """Completed files whose source is still to be archived and deleted, once whoever
        ingested them has had LOCK_TIMEOUT to do it."""
        return cls.objects.filter(
            status=cls.Status.COMPLETED,
            source_unsettled=True,
            force_reingest=False,
            completed_at__lt=dj_timezone.now() - cls.LOCK_TIMEOUT,
        ).order_by("updated_at")[:limit]

    # =========================================================================
    # Queries
    # =========================================================================

    @classmethod
    def is_known(cls, bucket: str, file_path: str) -> bool:
        """Check if a file is already registered (any status)."""
        return cls.objects.filter(bucket=bucket, file_path=file_path).exists()

    @classmethod
    def is_done(cls, bucket: str, file_path: str) -> bool:
        """Check if a file has been successfully processed."""
        return cls.objects.filter(
            bucket=bucket,
            file_path=file_path,
            status=cls.Status.COMPLETED,
        ).exists()

    @classmethod
    def given_up(cls, bucket: str, file_path: str) -> "FileIngestion | None":
        """The record of a file that broke, or was refused, with no attempts left: what is stored under
        its key is of no use. One an operator cancelled is not that; nothing says it is broken."""
        log = cls.objects.filter(
            bucket=bucket, file_path=file_path, status=cls.Status.FAILED, retry_count__gte=cls.MAX_RETRIES
        ).first()
        return None if log is None or log.was_cancelled else log

    def may_be_fetched_again(self) -> bool:
        """Whether to ask the source again for this file that was given up.

        It may have been cut short on the way, or its provider may have corrected it since. Asked a
        day after it failed, and then after as long as it has been failing, so after 1, 2, 4, 8
        days and so on: one that never gets better costs a handful of downloads, not one a tick.
        """
        endings = FileIngestionFinished.objects.filter(file_ingestion=self).order_by("-occurred_at")
        last = first = None
        for outcome, occurred_at in endings.values_list("outcome", "occurred_at").iterator():
            if outcome == FileIngestionFinished.Outcome.COMPLETED:
                break
            last, first = last or occurred_at, occurred_at
        last = last or self.updated_at
        wait = max(self.REFETCH_WAIT, last - (first or last))
        return dj_timezone.now() - last >= wait - self.REFETCH_SLACK

    @classmethod
    def reset_stale_locks(cls, sweep=None) -> int:
        """
        Reset locks whose worker has not been heard from for LOCK_TIMEOUT.

        A file whose retries are spent is failed instead: ``acquire`` will not lock it
        again, so putting it back to pending would leave it there for good.

        Returns the number of locks reset or failed.
        """
        stale = cls.objects.filter(cls._stale_locks())
        retryable = stale.filter(retry_count__lt=cls.MAX_RETRIES)
        # Each reset file is a recorded intervention, inside the file's own chain.
        # Read before the update: afterwards nothing says which rows it touched.
        # The reset and its events commit together or not at all.
        with transaction.atomic():
            targets = list(retryable.values_list("pk", "bucket", "file_path"))
            # Not a change of the file's own: ``updated_at`` stays where its worker left it, so
            # that the file reads as overdue (``get_stale_pending``) to the Sweep that reset it.
            updated = retryable.update(
                status=cls.Status.PENDING,
                locked_at=None,
                locked_by="",
                heartbeat_at=None,
                updated_at=models.F("updated_at"),
            )
            for pk, bucket, file_path in targets:
                if sweep:
                    record_sweep_intervention(sweep, "stale_lock_reclaimed", pk, bucket, file_path)
                publish_file_status(bucket, file_path)
            failed = cls._give_up(stale.filter(retry_count__gte=cls.MAX_RETRIES), sweep)
        return updated + failed

    @classmethod
    def fail_exhausted_pending(cls, sweep=None) -> int:
        """
        Fail pending files that have no retries left.

        ``acquire`` only locks a file with retries to spare, so such a file can never be
        picked up: re-dispatching it, which the sweep does for any stale pending file,
        only makes a job that finds the lock refused. Rows left this way before
        ``reset_stale_locks`` learned to fail them are cleared here.

        Returns the number of files failed.
        """
        return cls._give_up(cls.objects.filter(status=cls.Status.PENDING, retry_count__gte=cls.MAX_RETRIES), sweep)

    @classmethod
    def _give_up(cls, candidates, sweep=None) -> int:
        """Fail each of ``candidates``, a queryset of files with no retries left.

        Each is updated again under the queryset's own conditions, so a file a worker
        finished or released since it was listed is left as that worker left it. The
        failure joins the file's own chain, as the sweep when there is one.
        """
        failed = 0
        for pk, bucket, file_path in list(candidates.values_list("pk", "bucket", "file_path")):
            if sweep:
                from georiva.ingestion.chains import context_for_revival

                context = use_context(context_for_revival(bucket, file_path, sweep))
            else:
                context = ensure_context(actor="system:ingestion", organisation_id=organisation_id_for_key(file_path))
            with context, transaction.atomic():
                updated = candidates.filter(pk=pk).update(
                    status=cls.Status.FAILED,
                    locked_at=None,
                    locked_by="",
                    heartbeat_at=None,
                    error=cls.RETRIES_EXHAUSTED.format(max=cls.MAX_RETRIES),
                )
                if updated:
                    cls._record_finished(bucket, file_path, FileIngestionFinished.Outcome.FAILED)
                    failed += 1
        return failed

    @classmethod
    def is_stale_pending(cls, bucket, file_path) -> bool:
        """True when the file is pending and its dispatched task was lost (``get_stale_pending``)."""
        return cls.get_stale_pending().filter(bucket=bucket, file_path=file_path).exists()

    @classmethod
    def get_stale_pending(cls):
        """Files pending whose dispatched task was lost: past PENDING_TIMEOUT, or taken back from a
        worker that died with it, and not dispatched since.

        A file taken back is told by the attempt it has used: one put back to be ingested
        anew has none. It last changed when that worker locked it, LOCK_TIMEOUT ago or more.
        """
        now = dj_timezone.now()
        waited = Q(updated_at__lt=now - cls.PENDING_TIMEOUT)
        taken_back = Q(retry_count__gt=0, updated_at__lt=now - cls.LOCK_TIMEOUT)
        return cls.objects.filter(waited | taken_back, status=cls.Status.PENDING)

    @classmethod
    def record_dispatched(cls, bucket: str, file_path: str) -> None:
        """A pending file was dispatched again: its wait starts over, so the next Sweep does not send another."""
        cls.objects.filter(bucket=bucket, file_path=file_path, status=cls.Status.PENDING).update(
            updated_at=dj_timezone.now()
        )

    def fail_without_source(self) -> bool:
        """Fail this pending file whose source is gone: nothing can ever ingest it from here.

        Its attempts are used up in the same UPDATE. What it did write before is counted, so
        one with live data is partial — whether all of it was written, nobody recorded.
        """
        from georiva.core.models import Asset

        items = self.live_items()
        written = items.count()
        error = f"Its source file is no longer in {self.bucket}, and no ingestion of it was recorded as finished."
        row = {
            "bucket": self.bucket,
            "file_path": self.file_path,
            "retry_count": self.MAX_RETRIES,
            "read_version": self.NO_WRITE,
        }
        waiting = Q(status=self.Status.PENDING)
        if not written:
            return self.mark_failed(**row, error=error, only_if=waiting)
        return self.mark_partial(
            **row,
            error=f"{error} {written} item(s) from it are in the catalog; some may be missing.",
            items_created=written,
            assets_created=Asset.objects.filter(item__in=items).count(),
            only_if=waiting,
        )

    @classmethod
    def get_retryable(cls, limit: int = 50):
        """Get failed files that can be retried."""
        return cls.objects.filter(
            status=cls.Status.FAILED,
            retry_count__lt=cls.MAX_RETRIES,
        ).order_by("created_at")[:limit]

    @classmethod
    def get_permanently_failed(cls):
        """Get files that have exceeded max retries."""
        return cls.objects.filter(
            status=cls.Status.FAILED,
            retry_count__gte=cls.MAX_RETRIES,
        ).order_by("created_at")

    @classmethod
    def give_attempts_back(cls, prefix: str, error: str) -> int:
        """Let the Sweep try again the files under ``prefix`` it had given up for ``error``, now settled; how many."""
        given_up = cls.get_permanently_failed().order_by().filter(file_path__startswith=prefix, error=error[:2000])
        return given_up.update(retry_count=0)

    @classmethod
    def prune_old_records(cls, max_age_days: int = 30) -> dict:
        """Delete the records of files long done with.

        One whose file is still stored stays: found with no record, the file would be
        ingested as if new. So does one whose source offered it again since the cutoff.
        """
        cutoff = dj_timezone.now() - timedelta(days=max_age_days)

        completed = cls._without_a_file(
            cls.objects.filter(
                status=cls.Status.COMPLETED,
                completed_at__lt=cutoff,
                updated_at__lt=cutoff,
                archive_path="",  # archive already cleaned up
                source_unsettled=False,
            )
        ).delete()

        permanently_failed = cls._without_a_file(
            cls.objects.filter(
                status=cls.Status.FAILED,
                retry_count__gte=cls.MAX_RETRIES,
                updated_at__lt=cutoff,
            )
        ).delete()

        return {
            "completed_pruned": completed[0],
            "failed_pruned": permanently_failed[0],
        }

    @classmethod
    def _without_a_file(cls, candidates):
        """Those of ``candidates`` whose file storage says is gone; one it cannot be asked about is left out."""
        from georiva.core.storage import storage

        gone = []
        for pk, bucket, file_path in candidates.values_list("pk", "bucket", "file_path"):
            try:
                if not storage.bucket(bucket).exists(file_path):
                    gone.append(pk)
            except Exception:
                logger.warning("Could not look for %s/%s, keeping its record", bucket, file_path, exc_info=True)
        return candidates.filter(pk__in=gone)

    def record_written(self, times: dict, *, whole: bool) -> None:
        """Record what an ingestion of the file wrote: ``{Variable pk: the valid times}``.

        One of the whole file is the last word on what the file holds. One that lost some of
        it, or was stopped, adds to what is recorded: what an earlier one wrote is still there.
        """
        from georiva.core.models import Variable

        with transaction.atomic():
            # Held, so that two workers never record at once; a record deleted meanwhile has nothing to say.
            if not FileIngestion.objects.select_for_update().filter(pk=self.pk).exists():
                return
            replaced = self.written.all() if whole else self.written.filter(variable__in=times)
            ranges = set()
            if not whole:
                for pk, held, first, last in replaced.values_list("variable_id", "times", "first_time", "last_time"):
                    # One from before the times were recorded says a range, and goes on saying one.
                    times = {**times, pk: {*times[pk], *(held if held is not None else (first, last))}}
                    if held is None:
                        ranges.add(pk)
            replaced.delete()
            # One deleted while it was written cannot be named, and must not fail the file.
            still_there = Variable.objects.filter(pk__in=times).values_list("pk", flat=True)
            WrittenVariable.objects.bulk_create(
                WrittenVariable(
                    ingestion=self,
                    variable_id=pk,
                    times=None if pk in ranges else sorted(times[pk]),
                    first_time=min(times[pk]),
                    last_time=max(times[pk]),
                )
                for pk in still_there
            )

    def live_items(self):
        """The Items that hold data of this file: an asset of a Variable it wrote, in its run,
        at a time it wrote that Variable at (``WrittenVariable``).

        ``Item.source_file`` cannot say it: files that fill one Item together each overwrite
        it, so it names the last of them. Nor does it matter which file wrote an asset last:
        a sibling's newer write of the same field at the same time is data that is there.

        A file with nothing recorded, ingested before that was or never to the end, is judged by
        less: the Items that name it, or any in its collections, run and valid times. One not
        completed may have written more than is recorded, so the Items that name it count too.
        """
        from georiva.core.models import Item

        of_run = Q(reference_time=self.reference_time) if self.reference_time else Q(reference_time__isnull=True)
        named = Q(source_file=f"{self.bucket}:{self.file_path}")
        written = list(self.written.all())
        if written:
            held = WrittenVariable.objects.filter(
                WrittenVariable.holds(models.OuterRef("time")),
                ingestion=self,
                variable__assets__item=models.OuterRef("pk"),
            )
            recorded = of_run & Q(
                models.Exists(held),
                collection__in={wrote.variable.collection_id for wrote in written},
                time__gte=min(wrote.first_time for wrote in written),
                time__lte=max(wrote.last_time for wrote in written),
            )
            return Item.objects.filter(recorded if self.status == self.Status.COMPLETED else recorded | named)
        if self.valid_time_start is not None and self.valid_time_end is not None:
            named |= of_run & Q(
                time__gte=self.valid_time_start,
                time__lte=self.valid_time_end,
                collection__in=[collection.pk for collection in self.collections.all()],
            )
        return Item.objects.filter(named)

    @property
    def has_live_data(self) -> bool:
        """Whether any of the data this file gave is in the catalog."""
        return self.live_items().exists()

    @property
    def lost_its_data(self) -> bool:
        """Whether a completed file's data has gone, so that it is to be ingested again.

        The one answer, asked of a file the Sweep finds stored, of one notified and of one fetched
        again. Not lost: a file that wrote nothing because there was nothing to write (a
        running total's step 0), and data forecast retention removed, which ingested again
        would only be handed to the next prune (#499). A file that lost some of its data and not
        all is not found here: whoever deletes part of it says so (``force_reingest``, ADR 0053).

        Ingesting it again always ends it: that writes data where this looks for it, or nothing.
        """
        if self.status != self.Status.COMPLETED or not self.items_created or self.has_live_data:
            return False
        from django.utils import timezone

        from georiva.core import retention

        # Each collection by the last time it was given. One it was offered to and gave nothing has no
        # say in what retention removed.
        last_times = {}
        for wrote in self.written.select_related("variable__collection"):
            collection = wrote.variable.collection
            last_times[collection] = max(wrote.last_time, last_times.get(collection, wrote.last_time))
        last_times = last_times or dict.fromkeys(self.collections.all(), self.valid_time_end)
        now = timezone.now()
        return not last_times or not all(
            retention.retires(collection, valid_time_end=last_time, reference_time=self.reference_time, now=now)
            for collection, last_time in last_times.items()
        )

    @classmethod
    def that_filled(cls, collection, moments) -> set[int]:
        """The pks of the completed files that wrote data at any of ``moments``, the
        ``(reference_time, time)`` pairs of ``collection``'s Items.

        A file ingested before its times were recorded is counted when its valid times only reach
        around a moment: whoever asks wants none left out.
        """
        recorded = WrittenVariable.objects.filter(ingestion=models.OuterRef("pk"), times__isnull=False)
        times = {}
        for reference_time, time in moments:
            times.setdefault(reference_time, []).append(time)
        found = set()
        for reference_time, of_run in times.items():
            of_run.sort()
            run = {"reference_time": reference_time} if reference_time else {"reference_time__isnull": True}
            wrote_then = recorded.filter(variable__collection=collection, times__overlap=of_run)
            files = cls.objects.filter(
                ~models.Exists(recorded) | models.Exists(wrote_then),
                **run,
                collections=collection,
                status=cls.Status.COMPLETED,
                items_created__gt=0,
                valid_time_start__lte=of_run[-1],
                valid_time_end__gte=of_run[0],
            )
            for pk, start, end in files.values_list("pk", "valid_time_start", "valid_time_end"):
                if bisect_left(of_run, start) < bisect_right(of_run, end):
                    found.add(pk)
        return found

    @classmethod
    def reset_for_reingest(cls, bucket: str, file_path: str, *, only_if: Q | None = None) -> bool:
        """Put a file that has ended back to pending, with all its attempts, to be ingested anew.

        With ``only_if``, only while its row meets it. Returns whether it was put back.
        """
        updated = cls.objects.filter(
            only_if or Q(),
            bucket=bucket,
            file_path=file_path,
            status__in=[cls.Status.COMPLETED, cls.Status.FAILED],
        ).update(
            status=cls.Status.PENDING,
            retry_count=0,
            locked_at=None,
            locked_by="",
            error="",
            completed_at=None,
            archive_path="",
            items_created=0,
            assets_created=0,
            source_unsettled=False,
            force_reingest=False,
            read_version="",
            read_digest="",
        )
        if updated:
            publish_file_status(bucket, file_path)
        return updated > 0


# ---------------------------------------------------------------------------
# Model-run tracking
# ---------------------------------------------------------------------------


class WrittenVariableManager(models.Manager):
    """Leaves ``times`` in the database: a file may hold thousands, and only a query reads them."""

    def get_queryset(self):
        return super().get_queryset().defer("times").select_related("variable")


class WrittenVariable(models.Model):
    """The valid times at which a file wrote one Variable, by which its data is known from another file's.

    A row per Variable, its times in an array: a file of 40 Variables at 1,000 times is 40 rows
    of some 7 kB rather than 40,000 rows.
    """

    ORGANISATION_LOOKUP = "variable__collection__catalog__organisation"

    # Machine data, written on every ingestion (see core/tests/test_reference_index_exclusion.py).
    wagtail_reference_index_ignore = True

    ingestion = models.ForeignKey(FileIngestion, on_delete=models.CASCADE, related_name="written", db_index=False)
    variable = models.ForeignKey("georivacore.Variable", on_delete=models.CASCADE, related_name="+")
    times = ArrayField(
        models.DateTimeField(),
        null=True,
        help_text=(
            "Every valid time it was written at, in order. Null for a file ingested before they were recorded: "
            "any time from the first to the last may be one."
        ),
    )
    first_time = models.DateTimeField()
    last_time = models.DateTimeField()

    objects = WrittenVariableManager()

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["ingestion", "variable"], name="unique_variable_written_per_file"),
        ]

    def __str__(self):
        return f"{self.variable} by file {self.ingestion_id}"

    @staticmethod
    def holds(time) -> Q:
        """Whether a row may have been written at ``time``, an expression."""
        return Q(times__contains=[time]) | Q(times__isnull=True, first_time__lte=time, last_time__gte=time)


class RunIngestion(models.Model):
    """One model run arriving into one collection.

    The sibling of ``FileIngestion``: that is one *file* arriving, this is one
    *model run* arriving — a single ``(collection, reference_time)`` pair, the
    unit operators and downstream consumers actually reason about ("has the
    00Z run landed for ecmwf-ifs-surface?").

    Only forecast collections have run boundaries, so a row exists only where
    ``reference_time`` is non-null.

    Lifecycle::

        open ──(closer fires)──> closed ──(a later file arrives)──> open
                                              revision += 1

    It is **reopenable on purpose.** Of the three arrival routes only the
    DataFeed one can name the run's full expected set up front; the other two
    close on evidence that a *batch* finished, which is not the same claim. So
    every closer closes optimistically and any later arrival reopens the row and
    bumps ``revision`` — which makes a consumer's "has it closed" an
    optimisation rather than a correctness guarantee, and gives a republishing
    consumer a monotonically increasing number to key on.
    """

    ORGANISATION_LOOKUP = "collection__catalog__organisation"

    class Status(models.TextChoices):
        OPEN = "open", "Open"
        CLOSED = "closed", "Closed"

    class Closer(models.TextChoices):
        """Which signal closed the run — recorded because the three differ in
        how much they actually prove, and an operator reading a closed row
        should be able to tell which claim they are looking at."""

        DECLARED_SET = "declared_set", "Declared expected set"
        UPLOAD_SESSION = "upload_session", "Upload session completed"
        QUIET_PERIOD = "quiet_period", "Quiet period"
        MANUAL = "manual", "Closed by an operator"
        #: A harvested Upstream store holds every step it expects of the run,
        #: for every mapped Variable (ADR 0044 §6).
        STORE_HELD = "store_held", "Store holds every expected step"

    # =========================================================================
    # Identity
    # =========================================================================

    collection = models.ForeignKey(
        "georivacore.Collection",
        on_delete=models.CASCADE,
        related_name="run_ingestions",
    )
    reference_time = models.DateTimeField(
        help_text="The model run this row tracks. Never null: a collection without "
        "reference times has no run boundary to track.",
    )

    # =========================================================================
    # State
    # =========================================================================

    status = models.CharField(
        max_length=20,
        choices=Status.choices,
        default=Status.OPEN,
        db_index=True,
    )
    revision = models.PositiveIntegerField(
        default=0,
        help_text="Bumped every time a closed run reopens. Monotonic per row.",
    )
    closed_by = models.CharField(
        max_length=20,
        choices=Closer.choices,
        blank=True,
        default="",
    )

    # =========================================================================
    # Evidence
    # =========================================================================

    file_count = models.IntegerField(
        default=0,
        help_text="Distinct files that have completed into this collection for this reference time.",
    )
    expected_file_count = models.IntegerField(
        null=True,
        blank=True,
        help_text="Size of the declared expected set, when the arrival route declares one. Null on routes that cannot.",
    )
    expected_steps_by_variable = models.JSONField(
        default=dict,
        blank=True,
        help_text=(
            "For a harvested Upstream store: the lead times, in seconds, of this run each mapped Variable's array "
            "is expected at, by Variable pk — the run's expected steps, without the first for a Variable whose "
            "time statistic is not instant (ADR 0051). A Variable not here is not held whole."
        ),
    )
    shortfall = models.JSONField(
        default=dict,
        blank=True,
        help_text=(
            "Why the run is not whole (ADR 0062): for each Variable that is short, by pk, the lead times in seconds "
            "it is expected at and has no row for. An empty list means the store holds none of its array whole. "
            "Empty when the run is whole, and on routes that do not record it."
        ),
    )
    last_file_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text="When the most recent file completed into this run. The clock the quiet-period closer reads.",
    )

    # =========================================================================
    # Timestamps
    # =========================================================================

    opened_at = models.DateTimeField(auto_now_add=True)
    closed_at = models.DateTimeField(null=True, blank=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = ["collection", "reference_time"]
        indexes = [
            models.Index(
                fields=["status", "last_file_at"],
                name="idx_runingestion_status_last",
            ),
            models.Index(
                fields=["collection", "-reference_time"],
                name="idx_runingestion_col_reftime",
            ),
        ]
        ordering = ["-reference_time"]
        verbose_name = "Run ingestion"

    def __str__(self):
        stamp = self.reference_time.strftime("%Y-%m-%dT%H:%MZ")
        return f"{self.collection.slug} @ {stamp} [{self.status}]"

    # =========================================================================
    # Properties
    # =========================================================================

    @property
    def is_open(self) -> bool:
        return self.status == self.Status.OPEN

    #: A run is complete when it is closed. The one place that says so (ADR 0026).
    COMPLETE_STATUS = Status.CLOSED

    @property
    def is_complete(self) -> bool:
        return self.status == self.COMPLETE_STATUS

    @classmethod
    def stuck_q(cls) -> models.Q:
        """The runs that are **Stuck** (ADR 0062): open and short, with a newer
        run of their collection already begun — upstream has moved on, so
        waiting will not close one."""
        newer = cls.objects.filter(
            collection=models.OuterRef("collection"), reference_time__gt=models.OuterRef("reference_time")
        )
        return models.Q(status=cls.Status.OPEN) & ~models.Q(shortfall={}) & models.Q(models.Exists(newer))

    @property
    def is_stuck(self) -> bool:
        return bool(
            self.is_open
            and self.shortfall
            and type(self)
            .objects.filter(collection_id=self.collection_id, reference_time__gt=self.reference_time)
            .exists()
        )

    def shortfall_by_variable(self) -> dict[int, list[timedelta]]:
        """``shortfall`` as read: Variable pk → the lead times it is short of, in order."""
        return {
            int(pk): [timedelta(seconds=seconds) for seconds in leads]
            for pk, leads in (self.shortfall or {}).items()
            if isinstance(leads, list)
        }

    @property
    def version(self) -> int:
        """``ref_epoch_seconds * 100 + revision`` — a single sortable integer that
        orders runs by model time first and republishes of the same run second.

        Consumers that reload only on a strictly greater version need both
        halves: without the revision a corrected republish of the same run reuses
        the same number and is ignored; with the revision leading, a backfilled
        older run would outrank a newer one.
        """
        return int(self.reference_time.timestamp()) * 100 + self.revision

    # =========================================================================
    # Transitions
    # =========================================================================

    @classmethod
    def record_file(cls, collection, reference_time, completed_at=None):
        """Register that one file completed into ``(collection, reference_time)``.

        Opens the row if it is the first, reopens it (bumping ``revision``) if it
        arrives after a close. Returns ``(run, reopened)``.

        ``file_count`` is recomputed from ``FileIngestion`` rather than
        incremented, so a re-ingest of a file already counted does not inflate it.
        """
        if reference_time is None:
            return None, False

        completed_at = completed_at or dj_timezone.now()

        with ensure_context(actor="system:ingestion", organisation_id=collection.catalog.organisation_id):
            with transaction.atomic():
                run, created = cls.objects.select_for_update().get_or_create(
                    collection=collection,
                    reference_time=reference_time,
                    defaults={"last_file_at": completed_at},
                )
                reopened = not created and run._reopen()

                run.file_count = cls._completed_file_count(collection, reference_time)
                if run.last_file_at is None or completed_at > run.last_file_at:
                    run.last_file_at = completed_at
                run.save(
                    update_fields=[
                        "status",
                        "revision",
                        "closed_at",
                        "closed_by",
                        "file_count",
                        "last_file_at",
                        "updated_at",
                    ]
                )
                if reopened:
                    run._record_reopened()
        return run, reopened

    @classmethod
    def record_held_steps(
        cls,
        collection,
        reference_time,
        *,
        held: int,
        expected: int | None,
        complete: bool,
        expected_by_variable: dict[int, frozenset[timedelta]] | None = None,
        shortfall: dict[int, frozenset[timedelta]] | None = None,
    ):
        """Register what a harvested Upstream store holds of one run (ADR 0044 §6).

        A harvest writes no file, so this is its ``record_file``: ``held`` is how
        many steps of the run have a row, ``expected`` how many the store
        expects of it, ``expected_by_variable`` the lead times it expects of
        each mapped Variable's array, by Variable pk, and ``complete`` whether
        every one of them is held for every mapped Variable, ``shortfall`` which
        lead times each short Variable lacks (ADR 0062). Opens the row on
        its first Held step; closes it, as ``store_held``, once complete;
        reopens it, bumping ``revision``, when a closed run is found no longer
        complete. Returns the row, or ``None``
        when nothing of the run is held and it has none.

        ``last_file_at`` stays empty: no file arrives, and a run with holes
        upstream is not closed by quiet — the quiet-period closer reads that clock.
        """
        with ensure_context(actor="system:harvest", organisation_id=collection.catalog.organisation_id):
            with transaction.atomic():
                runs = cls.objects.select_for_update()
                if held:
                    run, _created = runs.get_or_create(collection=collection, reference_time=reference_time)
                else:
                    run = runs.filter(collection=collection, reference_time=reference_time).first()
                    if run is None:
                        return None
                reopened = not complete and run._reopen()
                run.file_count = held
                if expected is not None:
                    run.expected_file_count = expected
                if expected_by_variable is not None:
                    run.expected_steps_by_variable = cls.encode_expected_by_variable(expected_by_variable)
                run.shortfall = {} if complete else cls.encode_expected_by_variable(shortfall or {})
                run.save(
                    update_fields=[
                        "status",
                        "revision",
                        "closed_at",
                        "closed_by",
                        "file_count",
                        "expected_file_count",
                        "expected_steps_by_variable",
                        "shortfall",
                        "updated_at",
                    ]
                )
                if reopened:
                    run._record_reopened()
        if complete and run.is_open:
            run.close(cls.Closer.STORE_HELD)
        return run

    @staticmethod
    def encode_expected_by_variable(by_variable: dict[int, frozenset[timedelta]]) -> dict[str, list[int]]:
        """``expected_steps_by_variable`` as stored: JSON keys are strings, and
        each Variable's lead times whole seconds, in order."""
        return {str(pk): sorted(int(lead.total_seconds()) for lead in leads) for pk, leads in by_variable.items()}

    @staticmethod
    def decode_expected_by_variable(stored: dict | None) -> dict[int, frozenset[timedelta]]:
        """``expected_steps_by_variable`` as read: Variable pk → lead times. A
        count recorded before the steps themselves were (#672) says not which
        steps, so it is left out, and its Variable is not judged whole until
        the store is asked again."""
        return {
            int(pk): frozenset(timedelta(seconds=seconds) for seconds in leads)
            for pk, leads in (stored or {}).items()
            if isinstance(leads, list)
        }

    def _reopen(self) -> bool:
        """Reopen a closed row in hand, at the next revision. Returns whether it was closed."""
        if self.status != self.Status.CLOSED:
            return False
        self.status = self.Status.OPEN
        self.revision += 1
        self.closed_at = None
        self.closed_by = ""
        return True

    def _record_reopened(self) -> None:
        event = record(
            RunIngestionReopened,
            run=self,
            collection_slug=self.collection.slug,
            catalog_slug=self.collection.catalog.slug,
            reference_time=self.reference_time,
            revision=self.revision,
        )
        transaction.on_commit(partial(_emit_run_reopened, self, event))

    @classmethod
    def items_deleted(cls, collection, reference_times) -> tuple[list, list]:
        """Bring the runs an admin delete reached up to date with the items left (ADR 0053 §6).

        Call it in the deleting transaction, after the items are gone. A run
        with no item left loses its row: the re-ingest or harvest that brings
        its data back opens it again. A run with items left is incomplete: a
        closed one reopens at the next revision. Its quiet-period clock restarts
        too, so the Sweep has one settle window to start ingesting again before
        the run can close on quiet. A store run keeps its clock empty, so the
        quiet-period closer never reads it (ADR 0044 §6).

        Not a receiver: retention and retraction delete items too, and neither
        must reopen a run. Returns ``(dropped, reopened)`` reference times.
        """
        from georiva.core.models import Item

        dropped, reopened = [], []
        if not reference_times:
            return dropped, reopened
        now = dj_timezone.now()
        with ensure_context(actor="system:item_deletion", organisation_id=collection.catalog.organisation_id):
            with transaction.atomic():
                runs = cls.objects.select_for_update().filter(
                    collection=collection, reference_time__in=list(reference_times)
                )
                for run in runs:
                    left = Item.objects.filter(collection=collection, reference_time=run.reference_time)
                    if not left.exists():
                        run.delete()
                        dropped.append(run.reference_time)
                        continue
                    was_closed = run._reopen()
                    if run.last_file_at is not None:
                        run.last_file_at = now
                    run.save(
                        update_fields=["status", "revision", "closed_at", "closed_by", "last_file_at", "updated_at"]
                    )
                    if was_closed:
                        run._record_reopened()
                        reopened.append(run.reference_time)
        return dropped, reopened

    def close(self, closer) -> bool:
        """Close this run. Returns False if it was already closed.

        The conditional UPDATE is what makes concurrent closers safe: three
        closers can race on one row, and only the first one to land emits the
        signal.
        """
        organisation_id = self.collection.catalog.organisation_id
        with ensure_context(actor="system:run_closer", organisation_id=organisation_id):
            with transaction.atomic():
                updated = (
                    type(self)
                    .objects.filter(pk=self.pk, status=self.Status.OPEN)
                    .update(
                        status=self.Status.CLOSED,
                        closed_at=dj_timezone.now(),
                        closed_by=closer,
                        updated_at=dj_timezone.now(),
                    )
                )
                if not updated:
                    return False
                self.refresh_from_db()
                event = record(
                    RunIngestionClosed,
                    run=self,
                    collection_slug=self.collection.slug,
                    catalog_slug=self.collection.catalog.slug,
                    reference_time=self.reference_time,
                    revision=self.revision,
                    closer=closer,
                )
                transaction.on_commit(partial(_emit_run_closed, self, event))
        return True

    # =========================================================================
    # Queries
    # =========================================================================

    @classmethod
    def _completed_file_count(cls, collection, reference_time) -> int:
        return (
            FileIngestion.objects.filter(
                collections=collection,
                reference_time=reference_time,
                status=FileIngestion.Status.COMPLETED,
            )
            .distinct()
            .count()
        )

    @classmethod
    def closed(cls, collection, closed_by=None):
        """A collection's complete runs — closed, on any evidence or on the closers named.

        The one answer to "which runs are complete": ``/api/runs/`` and the
        collection page ask here, so they cannot disagree on which run is latest.
        """
        runs = cls.objects.filter(collection=collection, status=cls.COMPLETE_STATUS)
        if closed_by is not None:
            runs = runs.filter(closed_by__in=closed_by)
        return runs

    @classmethod
    def latest_closed(cls, collection, closed_by=None):
        """The most recent closed run for a collection, or None."""
        return cls.closed(collection, closed_by).order_by("-reference_time").first()


def _emit_run_closed(run, event):
    from georiva.ingestion.domain_signals import run_ingestion_closed

    run_ingestion_closed.send(sender=RunIngestion, run=run, event=event)


def _emit_run_reopened(run, event):
    from georiva.ingestion.domain_signals import run_ingestion_reopened

    run_ingestion_reopened.send(sender=RunIngestion, run=run, event=event)


class FileIngestionFinished(DomainEvent):
    """A file ingestion reached a terminal state (ADR 0030).

    The run row is overwritten by every retry and re-ingest; this is the record
    of each ending. ``partial`` is a file of which some was written and some was
    lost: a failure, and retried as one. ``refused`` is a file turned away for a reason that is not a
    processing failure — an unknown organisation, or a time that cannot be
    extracted.
    """

    label = "File ingestion finished"

    class Outcome(models.TextChoices):
        COMPLETED = "completed", "Completed"
        PARTIAL = "partial", "Partly ingested"
        FAILED = "failed", "Failed"
        REFUSED = "refused", "Refused"

    file_ingestion = models.ForeignKey(
        FileIngestion, null=True, blank=True, on_delete=models.SET_NULL, related_name="+"
    )
    outcome = models.CharField(max_length=10, choices=Outcome.choices)
    bucket = models.CharField(max_length=50)
    file_path = models.CharField(max_length=500)
    collections_touched = models.JSONField(default=list, help_text="``catalog/collection`` slugs the file touched.")
    items_created = models.IntegerField(default=0)
    assets_created = models.IntegerField(default=0)
    retry_count = models.IntegerField(default=0)
    error = models.TextField(blank=True, default="")

    class Meta(DomainEvent.Meta):
        indexes = [models.Index(fields=["file_ingestion", "-occurred_at"], name="idx_fileingfin_file")]

    @property
    def outcome_class(self):
        return {"completed": "ok", "partial": "failed", "failed": "failed", "refused": "refused"}[self.outcome]

    def subject_url(self):
        if self.file_ingestion_id is None:
            return None
        from django.urls import reverse

        return reverse("file_ingestion_detail", args=[self.file_ingestion_id])

    def _collection_slug(self) -> str:
        """``catalog/collection`` — the first touched, else read off the key ``{org}/{catalog}/{collection}/…``."""
        if self.collections_touched:
            return sorted(self.collections_touched)[0]
        parts = self.file_path.split("/")
        return "/".join(parts[1:3]) if len(parts) >= 4 else ""

    def failure_group_key(self):
        slug = self._collection_slug()
        return f"collection:{slug}" if slug else ""

    def failure_group(self):
        from django.urls import reverse

        from georiva.core.models import Collection
        from georiva.events.models import FailureGroup

        slug = self._collection_slug()
        if not slug:
            return super().failure_group()
        catalog_slug, collection_slug = slug.split("/", 1)
        pk = (
            Collection.objects.filter(
                catalog__organisation_id=self.organisation_id, catalog__slug=catalog_slug, slug=collection_slug
            )
            .values_list("pk", flat=True)
            .first()
        )
        url = reverse("collection_items_list", args=[pk]) if pk else None
        return FailureGroup(key=self.failure_group_key(), label=slug, url=url)

    def summary(self):
        if self.outcome == self.Outcome.COMPLETED:
            return f"{self.file_path}: {self.items_created} items, {self.assets_created} assets"
        first_line = (self.error or "").splitlines()[0] if self.error else ""
        return f"{self.get_outcome_display()} {self.file_path}: {first_line}"[:300]


class RunIngestionClosed(DomainEvent):
    """A model run finished arriving into a collection (ADR 0026, ADR 0030)."""

    label = "Run closed"

    run = models.ForeignKey(RunIngestion, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    collection_slug = models.CharField(max_length=255)
    catalog_slug = models.CharField(max_length=255)
    reference_time = models.DateTimeField()
    revision = models.PositiveIntegerField()
    closer = models.CharField(max_length=20, choices=RunIngestion.Closer.choices)

    class Meta(DomainEvent.Meta):
        indexes = [models.Index(fields=["run", "-occurred_at"], name="idx_runclosed_run")]

    def subject_url(self):
        if self.run_id is None:
            return None
        from django.urls import reverse

        return reverse("run_ingestion_detail", args=[self.run_id])

    def summary(self):
        return f"Closed at revision {self.revision} by {self.get_closer_display().lower()}"


class RunIngestionReopened(DomainEvent):
    """A late file reopened a closed run; ``revision`` is the bumped one."""

    label = "Run reopened"

    run = models.ForeignKey(RunIngestion, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    collection_slug = models.CharField(max_length=255)
    catalog_slug = models.CharField(max_length=255)
    reference_time = models.DateTimeField()
    revision = models.PositiveIntegerField()

    class Meta(DomainEvent.Meta):
        indexes = [models.Index(fields=["run", "-occurred_at"], name="idx_runreopened_run")]

    def subject_url(self):
        if self.run_id is None:
            return None
        from django.urls import reverse

        return reverse("run_ingestion_detail", args=[self.run_id])

    def summary(self):
        return f"Reopened by a late file; now revision {self.revision}"


# ---------------------------------------------------------------------------
# Push feeds (ADR 0034)
# ---------------------------------------------------------------------------


class PushFeed(models.Model):
    """A catalog's single route in for files that are sent to GeoRiva.

    It describes one file shape. Routing stays on each Variable's ``sources``.
    """

    class ValidTimeFormat(models.TextChoices):
        YYYYMMDD = "YYYYMMDD", "YYYYMMDD"
        DDMMYYYY = "DDMMYYYY", "DDMMYYYY"
        YYYYMMDDHH = "YYYYMMDDHH", "YYYYMMDDHH"
        YYYYMMDDHHMM = "YYYYMMDDHHMM", "YYYYMMDDHHMM"
        DDMMYY = "DDMMYY", "DDMMYY"
        YYMMDD = "YYMMDD", "YYMMDD"
        CONTENT = "CONTENT", "From file content"

        @classmethod
        def offered_for(cls, file_format: str) -> list[tuple[str, str]]:
            """The choices a feed of ``file_format`` has: not its content where that states no time."""
            from georiva.formats.registry import format_registry

            plugin = format_registry.get(file_format)
            if plugin is None or not plugin.time_from_filename:
                return list(cls.choices)
            return [choice for choice in cls.choices if choice[0] != cls.CONTENT]

    ORGANISATION_LOOKUP = "catalog__organisation"

    catalog = models.OneToOneField(
        "georivacore.Catalog",
        on_delete=models.CASCADE,
        related_name="push_feed",
    )
    name = models.CharField(max_length=255)
    is_forecast = models.BooleanField(default=False)
    valid_time_format = models.CharField(max_length=20, choices=ValidTimeFormat.choices)
    reference_time_source = models.CharField(
        max_length=255,
        default="auto",
        blank=True,
        help_text=(
            "Where a forecast's files state their model run time, when a file's name has no GR-- prefix: "
            "auto, attribute:<name>, variable:<name>, or filename:<pattern> such as *_YYYYMMDDTHHZ.nc "
            "(YYYY MM DD HH, mm for minutes, * for anything)."
        ),
    )
    files_per_run = models.PositiveIntegerField(
        default=1,
        validators=[MinValueValidator(1)],
        help_text="How many files make up one model run.",
    )
    expected_interval = models.DurationField(
        null=True,
        blank=True,
        help_text="How often a file is expected. Leave empty when there is no schedule to check.",
    )
    expected_since = models.DateTimeField(
        null=True,
        blank=True,
        editable=False,
        help_text="When the expected interval was set: the clock a feed with no delivery yet is measured from.",
    )

    class Meta:
        app_label = "georivaingestion"
        permissions = [("manage_push_senders", "Can add, rotate and revoke a push feed's machine senders")]

    def __str__(self):
        return self.name

    def clean(self):
        super().clean()
        self.refuse_pull_fed_catalog()
        self.check_reference_time_source()

    def check_reference_time_source(self):
        """The run time source must parse, and name a kind of place its format has (ADR 0056)."""
        from georiva.formats.reference_time import ReferenceTimeSource, SourceKind
        from georiva.formats.registry import format_registry

        try:
            source = ReferenceTimeSource.parse(self.reference_time_source)
        except ValueError as e:
            raise ValidationError({"reference_time_source": str(e)}) from e
        self.reference_time_source = str(source)
        if source.is_auto or source.kind == SourceKind.FILENAME or not self.catalog_id:
            return
        plugin = format_registry.get(self.catalog.file_format)
        if plugin is not None and source.kind not in plugin.reference_time_hints:
            raise ValidationError(
                {
                    "reference_time_source": _("A %(format)s file has no %(kind)s to read a run time from.")
                    % {"format": plugin.display_name, "kind": source.kind}
                }
            )

    def refuse_pull_fed_catalog(self):
        """A catalog has one route in (ADR 0034): not a push feed beside a pull feed."""
        if not self.catalog_id:
            return
        from georiva.sources.models import DataFeed

        pull_feed = DataFeed.objects.filter(catalog_id=self.catalog_id).first()
        if pull_feed:
            raise ValidationError(
                {
                    "catalog": _(
                        "This catalog already has a pull feed, \u201c%(name)s\u201d. A catalog has at most one feed."
                    )
                    % {"name": pull_feed.name}
                }
            )

    def save(self, *args, **kwargs):
        self.refuse_pull_fed_catalog()
        self._restart_overdue_clock()
        super().save(*args, **kwargs)
        self.mark_collections()

    def collections(self):
        """Its catalog's collections: a catalog has one feed (ADR 0034), so every one is this feed's."""
        from georiva.core.models import Collection

        return Collection.objects.filter(catalog_id=self.catalog_id)

    def filled_collections(self):
        """The collections its files fill: its catalog's, less those a derived product
        writes there (a product's output goes beside its first input, ADR 0066 §14)."""
        return self.collections().filter(derived_by="")

    def mark_collections(self, *, retain_past_forecasts: bool | None = None) -> None:
        """Make every collection of the feed a forecast exactly when the feed is
        one — run tracking and retention read the collection — and, when given,
        say whether each keeps its forecasts once their time has passed (#851).
        Called as the feed is saved, so its collections never drift from it.

        A derived product's output in the same catalog (ADR 0066 §14) is not the
        feed's to mark: its product's run mode says whether it is a forecast."""
        collections = self.filled_collections()
        turning = collections.exclude(is_forecast=self.is_forecast)
        if self.is_forecast and retain_past_forecasts is None:
            # Made a forecast with nobody asked whether its past is kept: kept,
            # so a save is never what starts deleting a collection's data.
            turning.update(is_forecast=True, retain_past_forecasts=True)
        else:
            turning.update(is_forecast=self.is_forecast)
        if retain_past_forecasts is not None:
            collections.exclude(retain_past_forecasts=retain_past_forecasts).update(
                retain_past_forecasts=retain_past_forecasts
            )

    def _restart_overdue_clock(self):
        """Stamp ``expected_since`` when the interval is set or changed, and clear it when removed."""
        if self.expected_interval is None:
            self.expected_since = None
            return
        previous = None
        if self.pk:
            previous = type(self).objects.filter(pk=self.pk).values_list("expected_interval", flat=True).first()
        if self.expected_since is None or previous != self.expected_interval:
            self.expected_since = dj_timezone.now()

    def last_delivery_at(self):
        """When the newest accepted delivery was accepted, or ``None``.

        Reads the ``last_accepted`` annotation when a list query supplied one.
        """
        if hasattr(self, "last_accepted"):
            return self.last_accepted
        return self.deliveries.filter(status=Delivery.Status.ACCEPTED).aggregate(m=Max("accepted_at"))["m"]

    def overdue_reference(self):
        """The instant the interval is counted from: the last accepted delivery, else when the interval was set."""
        return self.last_delivery_at() or self.expected_since

    def is_overdue(self, now=None) -> bool:
        """Derived on read (ADR 0034): the reference is older than the expected interval."""
        reference = self.overdue_reference()
        if self.expected_interval is None or reference is None:
            return False
        return (now or dj_timezone.now()) - reference > self.expected_interval

    def overdue_text(self, now=None) -> str | None:
        """The chip's words, or ``None`` when the feed is not overdue."""
        now = now or dj_timezone.now()
        if not self.is_overdue(now):
            return None
        last = self.last_delivery_at()
        if last is None:
            return _("Overdue · no deliveries yet")
        hours = int((now - last).total_seconds() // 3600)
        ago = f"{hours} h" if hours < 72 else f"{hours // 24} d"
        return _("Overdue · last delivery %(ago)s ago") % {"ago": ago}

    @classmethod
    def with_last_delivery(cls, queryset):
        """Annotate ``last_accepted`` so a list reads each feed's last delivery in one query."""
        return queryset.annotate(last_accepted=Max("deliveries__accepted_at", filter=Q(deliveries__status="accepted")))

    @classmethod
    def forecast_feed_of(cls, catalog) -> "PushFeed | None":
        """The catalog's push feed when it is a forecast: the only feed whose files'
        run time is read from the files themselves (ADR 0056)."""
        return cls.objects.filter(catalog=catalog, is_forecast=True).first()

    def strptime_pattern(self) -> str | None:
        """Return the Python strptime pattern, or None for content-based formats."""
        from georiva.ingestion.time_extraction import _FORMAT_PATTERNS

        return _FORMAT_PATTERNS.get(self.valid_time_format)

    def variables(self):
        """The active Variables of the feed's catalog: what an uploaded file is read for."""
        from georiva.core.models import Variable

        return Variable.objects.filter(collection__catalog=self.catalog_id, is_active=True)


class UploadSession(models.Model):
    """A person's batch of deliveries on a push feed's page (ADR 0034)."""

    class Status(models.TextChoices):
        ACTIVE = "active", "Active"
        COMPLETED = "completed", "Completed"
        FAILED = "failed", "Failed"
        CANCELLED = "cancelled", "Cancelled"

    ORGANISATION_LOOKUP = "push_feed__catalog__organisation"

    push_feed = models.ForeignKey(
        "georivaingestion.PushFeed",
        on_delete=models.CASCADE,
        related_name="upload_sessions",
    )
    user = models.ForeignKey(
        "auth.User",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="upload_sessions",
    )
    status = models.CharField(max_length=20, choices=Status.choices, default=Status.ACTIVE)
    started_at = models.DateTimeField(auto_now_add=True)
    completed_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        app_label = "georivaingestion"
        ordering = ["-started_at"]

    def _finish(self, status):
        from django.utils import timezone

        self.status = status
        self.completed_at = timezone.now()
        self.save(update_fields=["status", "completed_at"])

    def mark_failed(self):
        self._finish(self.Status.FAILED)

    def mark_cancelled(self):
        self._finish(self.Status.CANCELLED)

    def close_if_settled(self):
        """Close a session nothing is still waiting on: completed if a file was accepted, else failed.

        The row is locked, so two files settling at once cannot each see the other still waiting.
        Once closed, the runs its files fed are asked whether they are complete (ADR 0026).
        """
        from georiva.ingestion.run_closers import close_runs_fed_by

        with transaction.atomic():
            self.status = UploadSession.objects.select_for_update().values_list("status", flat=True).get(pk=self.pk)
            if self.status != self.Status.ACTIVE:
                return
            statuses = set(self.deliveries.values_list("status", flat=True))
            if Delivery.Status.RECEIVED in statuses:
                return
            if Delivery.Status.ACCEPTED in statuses:
                self._finish(self.Status.COMPLETED)
                # robust: closing a run is bookkeeping, never worth failing the delivery for.
                transaction.on_commit(partial(close_runs_fed_by, self), robust=True)
            else:
                self.mark_failed()


class DeliveryQuerySet(models.QuerySet):
    def with_outcome(self):
        """Annotate ``ingestion_status`` (its file's ``FileIngestion``, or None) and ``outcome``.

        The ingestion is matched by key in ``incoming``, so a key delivered again shows the
        latest ingestion of that key, as the feed page always has.
        """
        from georiva.core.storage import BucketType

        ingestion = FileIngestion.objects.filter(bucket=BucketType.INCOMING, file_path=models.OuterRef("file_path"))
        accepted = Q(status=Delivery.Status.ACCEPTED)
        return self.annotate(
            ingestion_status=models.Subquery(ingestion.values("status")[:1]),
        ).annotate(
            outcome=models.Case(
                models.When(status=Delivery.Status.REJECTED, then=models.Value(Delivery.Outcome.REJECTED)),
                models.When(
                    accepted & Q(ingestion_status=FileIngestion.Status.FAILED),
                    then=models.Value(Delivery.Outcome.INGESTION_FAILED),
                ),
                models.When(
                    accepted & Q(ingestion_status=FileIngestion.Status.COMPLETED),
                    then=models.Value(Delivery.Outcome.INGESTED),
                ),
                default=models.Value(Delivery.Outcome.PENDING),
                output_field=models.CharField(),
            )
        )


class Delivery(models.Model):
    """One file arriving into a push feed (ADR 0034).

    A person's upload on the feed's page makes one, and so does a machine sender's
    write into ``incoming``, which the consumer attributes by principal. It starts its own
    Correlation; an accepted delivery hands off to ingestion, and the outcome
    stays on the ``FileIngestion`` for its key rather than being copied here.
    """

    class Status(models.TextChoices):
        RECEIVED = "received", "Received"
        ACCEPTED = "accepted", "Accepted"
        REJECTED = "rejected", "Rejected"

    ORGANISATION_LOOKUP = "push_feed__catalog__organisation"

    push_feed = models.ForeignKey(PushFeed, on_delete=models.CASCADE, related_name="deliveries")
    session = models.ForeignKey(
        UploadSession,
        null=True,
        blank=True,
        on_delete=models.CASCADE,
        related_name="deliveries",
    )
    sent_by = models.ForeignKey(
        "auth.User",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="deliveries",
    )
    push_sender = models.ForeignKey(
        "georivaingestion.PushSender",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="deliveries",
        help_text="The machine sender that wrote the file, matched from the Bucket notification's principal.",
    )
    sender_version = models.CharField(
        max_length=32,
        blank=True,
        help_text="The georiva-push version the sender wrote it with, from its user agent; blank for other clients.",
    )
    original_filename = models.CharField(max_length=500)
    file_path = models.CharField(max_length=500, blank=True)
    correlation_id = models.UUIDField(
        db_index=True,
        help_text="The chain this delivery started; the Bucket-notification consumer adopts it by key (ADR 0030).",
    )
    found_by_sweep = models.BooleanField(
        default=False,
        help_text="The Sweep found the file in incoming with no notification; attributed by prefix, with no sender.",
    )
    awaits_completion = models.BooleanField(
        default=False,
        help_text=(
            "The person's browser is uploading straight to storage and will say when it is done; "
            "until then the Bucket notification admits the file but does not start its ingestion."
        ),
    )
    write_id = models.CharField(
        max_length=100,
        blank=True,
        help_text=(
            "Which write of the key this is: the Bucket notification's sequencer, else its ETag. "
            "A repeated notification for the same write carries the same one."
        ),
    )
    status = models.CharField(max_length=20, choices=Status.choices, default=Status.RECEIVED)
    reason = models.TextField(blank=True, help_text="Why the delivery was rejected.")
    bytes = models.BigIntegerField(default=0)
    received_at = models.DateTimeField(auto_now_add=True)
    accepted_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        app_label = "georivaingestion"
        ordering = ["-received_at", "-id"]
        verbose_name_plural = "deliveries"

    class Outcome(models.TextChoices):
        """Where a delivery ended up, its own status and its file's ingestion read together."""

        REJECTED = "rejected", _("Rejected")
        INGESTION_FAILED = "ingestion_failed", _("Ingestion failed")
        INGESTED = "ingested", _("Ingested")
        PENDING = "pending", _("Pending")

    objects = DeliveryQuerySet.as_manager()

    def save(self, *args, **kwargs):
        if self._state.adding and self.correlation_id is None:
            import uuid

            self.correlation_id = uuid.uuid4()
        super().save(*args, **kwargs)

    @classmethod
    def receive(
        cls,
        *,
        push_feed,
        filename,
        file_path,
        session=None,
        sent_by=None,
        push_sender=None,
        sender_version="",
        correlation_id=None,
        found_by_sweep=False,
        awaits_completion=False,
        write_id="",
    ):
        """Record a delivery as received, with its ``DeliveryReceived`` event."""
        from georiva.events.context import new_context, use_context

        delivery = cls.objects.create(
            push_feed=push_feed,
            session=session,
            sent_by=sent_by,
            push_sender=push_sender,
            sender_version=sender_version,
            found_by_sweep=found_by_sweep,
            awaits_completion=awaits_completion,
            write_id=write_id,
            original_filename=filename,
            file_path=file_path,
            correlation_id=correlation_id,
        )
        context = new_context(
            actor=delivery.actor,
            organisation_id=push_feed.catalog.organisation_id,
            correlation_id=delivery.correlation_id,
        )
        with use_context(context):
            record(
                DeliveryReceived,
                delivery=delivery,
                push_feed=push_feed,
                feed_name=push_feed.name,
                catalog_slug=push_feed.catalog.slug,
                filename=filename,
                file_path=file_path,
                sender=delivery.sender_name,
            )
        return delivery

    @property
    def actor(self) -> str:
        """Who stored the file, as the actor of the chain's events."""
        if self.sent_by_id:
            return f"user:{self.sent_by_id}"
        if self.push_sender_id:
            return f"sender:{self.push_sender.label}"
        if self.found_by_sweep:
            return "system:sweep"
        return "system:upload"

    @property
    def sender_name(self) -> str:
        """The person's username or the machine sender's label; blank when unknown."""
        if self.sent_by_id:
            return self.sent_by.get_username()
        return self.push_sender.label if self.push_sender_id else ""

    @classmethod
    def accepted_since(cls, file_path: str, moment) -> bool:
        """True when a delivery to ``file_path`` was accepted after ``moment``: a write made since then."""
        return cls.objects.filter(file_path=file_path, status=cls.Status.ACCEPTED, accepted_at__gt=moment).exists()

    @classmethod
    def is_being_uploaded(cls, file_path: str) -> bool:
        """Whether a person's browser stored ``file_path`` just now and is still to say it has finished.

        For as long as a pending file waits for its own dispatch; after that nobody will say.
        """
        from django.utils import timezone

        latest = cls.objects.filter(file_path=file_path).order_by("-id").first()
        return (
            latest is not None
            and latest.awaits_completion
            and latest.status == cls.Status.ACCEPTED
            and latest.accepted_at > timezone.now() - FileIngestion.PENDING_TIMEOUT
        )

    def mark_accepted(self, file_path="", bytes=0, *, at=None, check_session=True):
        """Accept the delivery, ``at`` the moment its file came when that is not now. A caller still
        adding to the batch passes ``check_session=False`` and checks once at the end, so the
        session cannot complete on a partial batch."""
        from django.utils import timezone

        self.status = self.Status.ACCEPTED
        self.file_path = file_path or self.file_path
        self.bytes = bytes
        self.accepted_at = at or timezone.now()
        self.save(update_fields=["status", "file_path", "bytes", "accepted_at"])
        if check_session and self.session_id:
            self.session.close_if_settled()

    def accept_unannounced(self, *, at=None):
        """Accept a delivery whose file came though neither a notification nor its uploader said so.

        Nobody is left to report completion, so nothing waits for it any longer.
        """
        self.awaits_completion = False
        self.save(update_fields=["awaits_completion"])
        self.mark_accepted(at=at)

    def restart_wait(self) -> bool:
        """The page is about to send this upload: restart the wait (``WAITING_WINDOW``) for it and
        for the files of its batch behind it. False when it is no longer waiting to be sent."""
        from django.utils import timezone

        waiting = Delivery.objects.filter(status=self.Status.RECEIVED, awaits_completion=True)
        if not waiting.filter(pk=self.pk).exists():
            return False
        waiting.filter(session_id=self.session_id, pk__gte=self.pk).update(received_at=timezone.now())
        return True

    def later_for_its_key(self):
        """The deliveries of this one's key recorded after it."""
        return Delivery.objects.filter(file_path=self.file_path, pk__gt=self.pk)

    def file_arrived_at(self):
        """When this delivery's file came, read from the ingestion of its key, or None.

        An ingestion that began and ended before the delivery was recorded read an earlier
        file sent under the same key, and one a later accepted delivery accounts for is that one's.
        """
        from georiva.core.storage import BucketType

        if self.later_for_its_key().filter(status=self.Status.ACCEPTED).exists():
            return None
        log = FileIngestion.objects.filter(bucket=BucketType.INCOMING, file_path=self.file_path).first()
        if log is None:
            return None
        moments = (log.created_at, log.locked_at, log.completed_at)
        return min((m for m in moments if m is not None and m >= self.received_at), default=None)

    def mark_rejected(self, reason: str, bytes=0):
        """Reject the delivery: its file has left ``incoming`` for quarantine, or never arrived.

        A rejection settles its batch as an acceptance does; the page records a whole batch before
        the first file is sent, so none is still to be added.
        """
        self.status = self.Status.REJECTED
        self.reason = reason
        self.bytes = bytes or self.bytes
        self.awaits_completion = False
        self.save(update_fields=["status", "reason", "bytes", "awaits_completion"])
        if self.session_id:
            self.session.close_if_settled()

    def ending(self) -> tuple[str, str]:
        """How its file ended, and why when it failed: ``pending`` until it has.

        Expects the ``with_outcome`` annotations. The upload page decides that a file is done
        from this alone, so an event it was not listening for costs it nothing.
        """
        from task_ferry.models import JOB_CANCELLED

        from georiva.core.storage import BucketType

        if self.outcome == self.Outcome.REJECTED:
            return self.Outcome.REJECTED, self.reason
        if self.awaits_completion:
            # Its ingestion is not started yet: whatever the key's record says is an earlier file's.
            return self.Outcome.PENDING, ""
        if self.outcome == self.Outcome.INGESTION_FAILED:
            log = FileIngestion.objects.filter(bucket=BucketType.INCOMING, file_path=self.file_path).first()
            return self.Outcome.INGESTION_FAILED, log.error if log else ""
        if self.outcome == self.Outcome.PENDING and self.ingestion_status == FileIngestion.Status.PENDING:
            # Cancelled while queued: the file's own record says so only once a worker reaches the job.
            # One cancelled while it runs may still complete, so its record is waited for.
            job = (
                FileIngestionJob.objects.filter(
                    bucket=BucketType.INCOMING, file_path=self.file_path, created_at__gte=self.received_at
                )
                .order_by("-pk")
                .first()
            )
            if job is not None and job.state == JOB_CANCELLED:
                return self.Outcome.INGESTION_FAILED, gettext("Its ingestion was cancelled.")
        return self.outcome, ""

    def timeline_url(self):
        from django.urls import reverse

        return reverse("events_timeline", args=[self.correlation_id])


class DeliveryReceived(DomainEvent):
    """A file arrived into a push feed; the first event of its chain (ADR 0034)."""

    label = "Delivery received"

    delivery = models.ForeignKey(Delivery, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    push_feed = models.ForeignKey(PushFeed, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    feed_name = models.CharField(max_length=255)
    catalog_slug = models.CharField(max_length=255)
    filename = models.CharField(max_length=500)
    file_path = models.CharField(max_length=500)
    sender = models.CharField(
        max_length=150,
        blank=True,
        help_text="Username of the person or label of the machine sender; blank when unknown.",
    )

    class Meta(DomainEvent.Meta):
        indexes = [models.Index(fields=["delivery", "-occurred_at"], name="idx_delivrecv_delivery")]

    def subject_url(self):
        if self.push_feed_id is None:
            return None
        from django.urls import reverse

        return reverse("push_feed_page", args=[self.push_feed_id])

    def summary(self):
        by = f" from {self.sender}" if self.sender else ""
        return f"{self.filename} received by {self.feed_name}{by}"


class DeliveryRejected(DomainEvent):
    """A file written into ``incoming`` was refused and moved to quarantine (ADR 0034).

    Belongs to the key's organisation; when that organisation does not exist it is
    unattributed. Groups under the push feed when one is known, else under the
    ``org/catalog`` the key names.
    """

    label = "Delivery rejected"

    delivery = models.ForeignKey(Delivery, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    push_feed = models.ForeignKey(PushFeed, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    feed_name = models.CharField(max_length=255, blank=True)
    file_path = models.CharField(max_length=500)
    reason = models.TextField()
    sender = models.CharField(max_length=150, blank=True, help_text="Who wrote the file, when known.")

    class Meta(DomainEvent.Meta):
        indexes = [models.Index(fields=["push_feed", "-occurred_at"], name="idx_delivrej_feed")]

    @property
    def outcome_class(self):
        return "refused"

    def subject_url(self):
        if self.push_feed_id is None:
            return None
        from django.urls import reverse

        return reverse("push_feed_page", args=[self.push_feed_id])

    def _key_prefix(self) -> str:
        """``org/catalog`` of the key, or its first segment when it has no such shape."""
        parts = self.file_path.split("/")
        if len(parts) > 2:
            return "/".join(parts[:2])
        return parts[0]

    def failure_group_key(self):
        if self.push_feed_id:
            return f"push-feed:{self.push_feed_id}"
        return f"catalog:{self._key_prefix()}"

    def failure_group(self):
        from georiva.events.models import FailureGroup

        if self.push_feed_id:
            return FailureGroup(key=self.failure_group_key(), label=self.push_feed.name, url=self.subject_url())
        return FailureGroup(key=self.failure_group_key(), label=self._key_prefix())

    def summary(self):
        return f"{self.file_path} rejected: {self.reason}"[:300]


class PushFeedOverdue(DomainEvent):
    """A push feed first went overdue: nothing accepted within its expected interval (ADR 0034).

    Recorded once per overdue spell by the beat task; an accepted delivery ends the spell.
    """

    label = "Push feed overdue"

    push_feed = models.ForeignKey(PushFeed, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    feed_name = models.CharField(max_length=255)
    catalog_slug = models.CharField(max_length=255)
    expected_interval = models.DurationField()
    last_delivery_at = models.DateTimeField(null=True, blank=True)

    class Meta(DomainEvent.Meta):
        indexes = [models.Index(fields=["push_feed", "-occurred_at"], name="idx_pushoverdue_feed")]

    @property
    def outcome_class(self):
        return "failed"

    def subject_url(self):
        if self.push_feed_id is None:
            return None
        from django.urls import reverse

        return reverse("push_feed_page", args=[self.push_feed_id])

    def failure_group_key(self):
        # The name stands in once the feed is gone, so its last failures still group together.
        return f"push-feed:{self.push_feed_id}" if self.push_feed_id else f"push-feed-name:{self.feed_name}"

    def failure_group(self):
        from georiva.events.models import FailureGroup

        # A rename shows at once (ADR 0033); the snapshot stands in once the feed is gone.
        label = self.push_feed.name if self.push_feed_id else self.feed_name
        return FailureGroup(key=self.failure_group_key(), label=label, url=self.subject_url())

    def summary(self):
        if self.last_delivery_at is None:
            return f"{self.feed_name}: no delivery yet, one expected every {self.expected_interval}"
        return f"{self.feed_name}: no delivery since {utc_label(self.last_delivery_at)}"


class PushSender(models.Model):
    """A machine sender of a push feed: one MinIO user GeoRiva created for it (ADR 0034).

    Only the access key is kept; it is what a Bucket notification's
    ``principalId`` is matched against. The secret is shown once, when it is
    issued, and is never written down here.
    """

    ORGANISATION_LOOKUP = "push_feed__catalog__organisation"

    push_feed = models.ForeignKey(PushFeed, on_delete=models.CASCADE, related_name="senders")
    label = models.CharField(max_length=100, help_text="Who or what sends, e.g. the system's name.")
    access_key = models.CharField(max_length=100, unique=True)
    created_by = models.ForeignKey("auth.User", null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        app_label = "georivaingestion"
        ordering = ["label", "id"]

    def __str__(self):
        return f"{self.label} ({self.access_key})"


class _PushSenderEvent(DomainEvent):
    """The shared snapshot of an event about a machine sender."""

    push_feed = models.ForeignKey(PushFeed, null=True, blank=True, on_delete=models.SET_NULL, related_name="+")
    feed_name = models.CharField(max_length=255)
    sender_label = models.CharField(max_length=100)
    access_key = models.CharField(max_length=100)

    class Meta:
        abstract = True

    def subject_url(self):
        if self.push_feed_id is None:
            return None
        from django.urls import reverse

        return reverse("push_feed_page", args=[self.push_feed_id])

    def summary(self):
        return f"Sender {self.sender_label} {self.verb} on {self.feed_name}"


class PushSenderAdded(_PushSenderEvent):
    """A machine sender was added to a push feed."""

    label = "Sender added"
    verb = "added"


class PushSenderRotated(_PushSenderEvent):
    """A machine sender's secret was replaced; the old one stopped working."""

    label = "Sender rotated"
    verb = "rotated"


class PushSenderRevoked(_PushSenderEvent):
    """A machine sender was removed; its credentials stopped working."""

    label = "Sender revoked"
    verb = "revoked"


# ---------------------------------------------------------------------------
# Task-ferry Job models
# ---------------------------------------------------------------------------

from task_ferry.models import Job  # noqa: E402


class FileIngestionJob(Job):
    # Same storage-key ownership as the FileIngestion it tracks.
    ORGANISATION_LOOKUP = NOT_ORM_SCOPABLE

    """
    Operator-visible record for a single file ingestion run.

    Lifecycle: pending → started → finished / failed / cancelled
    Progress and state are readable in real-time via GET /api/jobs/<id>/

    The companion FileIngestion handles distributed locking and retry logic
    independently. One FileIngestionJob is created per process_incoming_file
    invocation; when the run succeeds the FileIngestion FK is populated.
    """

    # Machine-written job/telemetry record — kept out of Wagtail's reference
    # index (see core/test_reference_index_exclusion.py).
    wagtail_reference_index_ignore = True

    file_path = models.CharField(
        max_length=500,
        help_text="Path relative to bucket root.",
    )
    bucket = models.CharField(
        max_length=50,
        help_text="Origin bucket: 'incoming' or 'sources'.",
    )
    # ForeignKey, not OneToOne: retries and re-ingests create a new job per
    # process_incoming_file invocation, all pointing at the same lock record.
    file_ingestion = models.ForeignKey(
        FileIngestion,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="jobs",
        help_text="Lock record for this file; set after the lock is acquired.",
    )
    items_created = models.IntegerField(default=0)
    assets_created = models.IntegerField(default=0)

    class Meta:
        app_label = "georivaingestion"


class LoaderJob(Job):
    ORGANISATION_LOOKUP = NOT_ORM_SCOPABLE

    """Per-run record for a Loader execution (data-source fetch + ingestion queue phase)."""

    data_feed = models.ForeignKey(
        "georivasources.DataFeed",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="loader_jobs",
    )
    collection = models.ForeignKey(
        "georivacore.Collection",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="loader_jobs",
    )

    files_total = models.IntegerField(default=0)
    files_fetched = models.IntegerField(default=0)
    files_skipped = models.IntegerField(default=0)
    files_failed = models.IntegerField(default=0)
    bytes_transferred = models.BigIntegerField(default=0)

    resume_of_run = models.ForeignKey(
        "georivasources.FetchRun",
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name="resume_jobs",
        help_text="Set on jobs the stale-run sweep enqueued to resume an "
        "interrupted FetchRun; threads resume lineage to the new run.",
    )

    class Meta:
        app_label = "georivaingestion"
