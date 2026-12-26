"""Abstract bases: a record that is rebuilt, and the log of its attempts."""

import logging
from datetime import timedelta

from django.db import models, transaction
from django.db.models import Case, F, Q, Value, When
from django.utils import timezone
from django_extensions.db.models import TimeStampedModel

logger = logging.getLogger(__name__)

#: The longest error, reason or captured message kept: each is a pointer to what
#: happened, read on a page, not the whole story.
MAX_TEXT_LENGTH = 2000


class BuildBlocked(Exception):
    """A build's refusal that says the configuration is wrong (ADR 0054).

    Raise it from inside ``build_attempt``: the attempt is logged as BLOCKED,
    the record is set BLOCKED with the message as its reason, and the exception
    goes no further. Anything else a build raises is a failure.
    """


class BuildNoData(Exception):
    """A build's finding that there is nothing to build from yet (ADR 0054).

    Raise it from inside ``build_attempt``: the attempt is logged as NO_DATA,
    the record is set NO_DATA, and the exception goes no further. Not a failure
    — nobody has anything to fix, and whatever notices data arriving marks the
    record stale.
    """


class BuildSuperseded(Exception):
    """A build finding that the record is no longer its own (#1081).

    Its claim was taken back, and perhaps given to a replacement, or the record
    was deleted. Raised by ``require_claim`` and ``save_build``: the build stops
    there, and leaves the record as it is.
    """


class BuildDisciplinedModel(TimeStampedModel):
    """A record whose content is rebuilt from data that keeps arriving.

    Subclasses add *what* is built and *from what* — this holds only the state
    machine, the lock, and the input fingerprint. It is deliberately grain-free:
    a publication hangs one off a ``Collection``, another record could hang one
    off a ``Variable``, and nothing here can tell.

    The one rule that is not obvious from the fields: **a build is claimed at
    dispatch, not when the task starts.** Claiming at start leaves a record
    PENDING for as long as it sits in the queue, so the next sweep dispatches it
    again — once per sweep for the depth of the backlog (#398). Use
    ``build_discipline.dispatch_build``; it is the only supported way to put a
    build on a queue.

    Subclassing::

        class ForecastPublication(BuildDisciplinedModel):
            collection = models.ForeignKey(...)

            def mark_ready(self, *, version, point_count):     # optional
                super().mark_ready(version=version, point_count=point_count)

    Every transition is a queryset ``update()`` on ``pk``, never a ``save()``:
    two workers may hold the same Python object, and only the database can
    decide between them. That also means the in-memory instance is stale
    afterwards — call ``refresh_from_db()`` if you need to read it back.

    What the base deliberately leaves to the subclass: coverage caches, storage
    size and object counts, and anything else derived from the artefact itself.
    Only the subclass knows what it wrote and where, and ``mark_ready`` takes
    those columns as keyword arguments.
    """

    #: How long a claim survives without progress before ``reset_stale_locks``
    #: takes it back. It has to cover the whole queued window as well as the
    #: build itself: the claim is taken at dispatch, so a backlog deeper than
    #: this produces a second dispatch (which the claim token then stands down).
    LOCK_TIMEOUT = timedelta(minutes=30)

    #: A started claim — one a worker has taken over with ``refresh_build_lock``
    #: — is re-stamped every HEARTBEAT_INTERVAL while ``build_attempt`` runs, so
    #: one not re-stamped for HEARTBEAT_TIMEOUT belongs to a worker that died
    #: (ADR 0054). A queued claim sends no heartbeat and keeps LOCK_TIMEOUT.
    HEARTBEAT_INTERVAL = timedelta(seconds=30)
    HEARTBEAT_TIMEOUT = timedelta(minutes=2)

    #: What a started claim begins with: ``refresh_build_lock(f"celery-{task id}")``.
    #: Queued claims are ``{claimed_by}-{uuid}`` (``signal-…``, ``sweep-…``).
    STARTED_CLAIM_PREFIX = "celery-"

    #: How long a FAILED record waits before the sweep retries it, by how many
    #: times in a row it has failed; the last delay repeats (ADR 0054). Only the
    #: sweep backs off — a re-queue, a configuration save or new inputs reset it.
    BACKOFF = (timedelta(minutes=5), timedelta(minutes=15), timedelta(hours=1))

    #: The backoff columns of a record not failing: retried by the next sweep.
    NO_BACKOFF = {"attempts": 0, "retry_after": None}

    class Status(models.TextChoices):
        PENDING = "pending", "Pending build"
        BUILDING = "building", "Building"
        READY = "ready", "Ready"
        STALE = "stale", "Stale"
        FAILED = "failed", "Failed"
        # Terminal until data arrives: there is nothing to build from, so a
        # retry cannot succeed. The sweep skips NO_DATA; whatever notices data
        # arriving flips it back to STALE.
        NO_DATA = "no_data", "No data"
        # Terminal until the configuration changes: ``blocked_reason()`` named
        # something only a person can fix, so a retry cannot succeed. The sweep
        # asks again on every pass and moves it to PENDING once the reason
        # clears (ADR 0054).
        BLOCKED = "blocked", "Blocked"

    #: Statuses a build may be claimed from. READY needs no build, BUILDING is
    #: already claimed, NO_DATA is terminal until data arrives, and BLOCKED
    #: until the configuration changes.
    BUILDABLE_STATUSES = (Status.PENDING, Status.STALE, Status.FAILED)

    status = models.CharField(
        max_length=20,
        choices=Status.choices,
        default=Status.PENDING,
        db_index=True,
    )
    built_at = models.DateTimeField(null=True, blank=True, editable=False)
    locked_at = models.DateTimeField(null=True, blank=True)
    locked_by = models.CharField(
        max_length=100,
        blank=True,
        default="",
        help_text="The claim token held by the copy currently building, not merely the worker.",
    )
    error = models.TextField(blank=True)
    input_fingerprint = models.CharField(
        max_length=200,
        blank=True,
        default="",
        editable=False,
        help_text=(
            "Identity of the inputs the last successful build read. A build whose "
            "inputs still fingerprint the same has nothing to do."
        ),
    )
    attempts = models.PositiveIntegerField(
        default=0,
        editable=False,
        help_text="Builds failed in a row since the last success or reset; sets the retry delay.",
    )
    #: While BUILDING it holds something else: when inputs last arrived since the
    #: build was claimed, set by ``mark_stale`` (``_arrived_during_build``). A
    #: retry time means nothing then, and a column of its own would need a
    #: migration in every plugin that subclasses this (#1081).
    retry_after = models.DateTimeField(
        null=True,
        blank=True,
        editable=False,
        help_text="A FAILED record is not retried by the sweep before this.",
    )
    blocked_because = models.TextField(
        blank=True,
        default="",
        editable=False,
        help_text="Why the record cannot be built until its configuration changes; set only while BLOCKED.",
    )

    class Meta:
        abstract = True

    # =========================================================================
    # What blocks a build
    # =========================================================================

    def blocked_reason(self) -> str | None:
        """Why this record cannot be built until its configuration changes, or None.

        Asked before every claim — by a dispatch, the sweep and the operator's
        re-queue — and again on every sweep while the record is BLOCKED. Answered
        by the function the model's app registered with
        :func:`~.hooks.blocked_reason_for`; must be cheap and must not write.
        With none registered, nothing blocks it.
        """
        from . import hooks

        return hooks.blocked_reason(self)

    @classmethod
    def _block(cls, rows, reason: str, attempt=None) -> bool:
        """Set ``rows`` BLOCKED; send ``build_blocked`` for each that was not already.

        Returns whether any row is now BLOCKED by this call. A row already
        BLOCKED only has its reason rewritten: that is not a change of state.
        """
        from . import hooks

        reason = reason[:MAX_TEXT_LENGTH]
        with transaction.atomic():
            # Locked first, so two callers blocking one record cannot both enter.
            entering = list(rows.exclude(status=cls.Status.BLOCKED).select_for_update().values_list("pk", flat=True))
            changed = cls.objects.filter(pk__in=entering).update(
                status=cls.Status.BLOCKED,
                blocked_because=reason,
                locked_at=None,
                locked_by="",
                error="",
                retry_after=None,  # an arrival during the build it ends: once unblocked, it is built anyway
            )
            still = rows.filter(status=cls.Status.BLOCKED).exclude(pk__in=entering).update(blocked_because=reason)
            for record in cls.objects.filter(pk__in=entering):
                try:
                    with transaction.atomic():
                        hooks.build_blocked.send(sender=cls, record=record, reason=reason, attempt=attempt)
                except Exception:
                    logger.exception("%s %s: build_blocked receiver failed; still BLOCKED", cls.__name__, record.pk)
        return bool(changed or still)

    @classmethod
    def block_unless_buildable(cls, pk, force: bool = False) -> bool:
        """Ask the record's ``blocked_reason()`` before a claim; True if it is now BLOCKED.

        A record whose reason has cleared is moved from BLOCKED to PENDING, so
        the claim that follows can take it. A record a worker is holding is
        never touched.
        """
        record = cls.objects.filter(pk=pk).first()
        if record is None:
            return False
        reason = record.blocked_reason()
        rows = cls.objects.filter(pk=pk)
        if reason:
            if force:
                rows = rows.exclude(cls._live_lock())
            else:
                rows = rows.filter(status__in=(*cls.BUILDABLE_STATUSES, cls.Status.BLOCKED))
            cls._taking_back(rows, lambda: cls._block(rows, reason))
            return True
        cls._unblock(rows)
        return False

    @classmethod
    def recheck_blocked(cls) -> int:
        """Move every BLOCKED record whose reason has cleared back to PENDING.

        The sweep's job on every pass: what unblocks a record is often a change
        made elsewhere — a collection made public, a variable a harvest added —
        by someone who does not know the record exists. Returns how many were
        unblocked; a reason that changed but did not clear is rewritten.
        """
        unblocked = 0
        for record in cls.objects.filter(status=cls.Status.BLOCKED):
            reason = record.blocked_reason()
            rows = cls.objects.filter(pk=record.pk, status=cls.Status.BLOCKED)
            if not reason:
                unblocked += cls._unblock(rows)
            elif reason[:MAX_TEXT_LENGTH] != record.blocked_because:
                rows.update(blocked_because=reason[:MAX_TEXT_LENGTH])
        return unblocked

    @classmethod
    def _unblock(cls, rows) -> int:
        """Move the BLOCKED rows among ``rows`` to PENDING; returns how many."""
        return rows.filter(status=cls.Status.BLOCKED).update(status=cls.Status.PENDING, blocked_because="")

    # =========================================================================
    # Lock arithmetic
    # =========================================================================

    @classmethod
    def stale_lock_cutoff(cls):
        """Locks stamped before this are abandoned."""
        return timezone.now() - cls.LOCK_TIMEOUT

    @classmethod
    def heartbeat_cutoff(cls):
        """Started claims last re-stamped before this are abandoned."""
        return timezone.now() - cls.HEARTBEAT_TIMEOUT

    @classmethod
    def is_started_claim(cls, claim: str) -> bool:
        return claim.startswith(cls.STARTED_CLAIM_PREFIX)

    @classmethod
    def _live_lock(cls) -> Q:
        """A BUILDING row whose claim is still someone's to hold: a started
        claim within its heartbeat window, a queued one within LOCK_TIMEOUT."""
        started = Q(locked_by__startswith=cls.STARTED_CLAIM_PREFIX)
        return Q(status=cls.Status.BUILDING) & (
            (started & Q(locked_at__gte=cls.heartbeat_cutoff()))
            | (~started & Q(locked_at__gte=cls.stale_lock_cutoff()))
        )

    @property
    def lock_is_live(self) -> bool:
        """True while a claim on this row is still someone's to hold."""
        if self.status != self.Status.BUILDING or self.locked_at is None:
            return False
        if self.is_started_claim(self.locked_by):
            return self.locked_at >= self.heartbeat_cutoff()
        return self.locked_at >= self.stale_lock_cutoff()

    def holds_claim(self, claim: str) -> bool:
        """Whether ``claim`` is still the claim this row is under.

        A blank ``claim`` means the caller was dispatched before claims existed
        and is trusted.
        """
        return not claim or self.locked_by == claim

    # =========================================================================
    # Claiming
    # =========================================================================

    @classmethod
    def claim_for_build(cls, pk, claim: str = "", force: bool = False) -> bool:
        """Take the build lock for one record; return whether we got it.

        One conditional UPDATE, so two sweeps racing each other can only have
        one winner. ``claim`` is stored in ``locked_by`` and identifies *this
        claim*, not just the worker: the build task compares it before starting,
        so a copy whose claim was recycled by ``reset_stale_locks`` stands down
        instead of running alongside its replacement.

        ``force`` claims a record that does not *need* building — the operator's
        explicit rebuild, which may target a READY or NO_DATA row. It still
        refuses one another worker is actively holding.

        A claim whose task never runs is indistinguishable from a worker that
        died mid-build, and ``reset_stale_locks`` recovers both.
        """
        rows = cls.objects.filter(pk=pk)
        if force:
            rows = rows.exclude(cls._live_lock())
        else:
            rows = rows.filter(status__in=cls.BUILDABLE_STATUSES)

        return bool(
            cls._taking_back(
                rows,
                lambda: rows.update(
                    status=cls.Status.BUILDING, locked_at=timezone.now(), locked_by=claim, error="", retry_after=None
                ),
            )
        )

    def refresh_build_lock(self, worker_id: str = "") -> None:
        """Re-stamp a lock this worker already holds, now that its build is
        actually starting.

        Not a way to *take* the lock — that is ``claim_for_build``, which
        refuses a row someone else holds. This is unconditional by design: the
        caller is the copy that won the claim, and restarting the clock here
        stops a long queue wait eating into the window ``reset_stale_locks``
        allows the build itself.

        Inputs that arrived before this instance was loaded are read by the
        build it starts, so they are forgotten here; later ones are kept
        (``_arrived_during_build``).
        """
        now = timezone.now()
        unread = self._arrived_during_build()
        if self.retry_after is not None:
            unread &= ~Q(retry_after=self.retry_after)
        type(self).objects.filter(pk=self.pk).update(
            status=self.Status.BUILDING,
            locked_at=now,
            locked_by=worker_id,
            error="",
            retry_after=Case(When(unread, then=F("retry_after")), default=Value(None)),
        )
        # The heartbeat ``build_attempt`` starts beats under the claim held in
        # memory, so it has to be the one just taken.
        self.status, self.locked_at, self.locked_by, self.error = self.Status.BUILDING, now, worker_id, ""

    @classmethod
    def beat_lock(cls, pk, claim: str) -> bool:
        """Re-stamp a lock still held under ``claim``; the heartbeat's one write.

        Conditional, so a beat arriving after the build settled the record, or
        after its claim was recycled, changes nothing. A row another transaction
        holds is skipped, not waited for: that is almost always the build's own
        transaction, writing the record it is building — so the build is alive,
        and a save run from inside it would otherwise wait on itself.
        """
        if not claim:
            return False
        held = cls.objects.filter(pk=pk, status=cls.Status.BUILDING, locked_by=claim)
        with transaction.atomic(using=held.db):
            return bool(
                cls.objects.filter(pk__in=held.select_for_update(skip_locked=True).values("pk")).update(
                    locked_at=timezone.now()
                )
            )

    # =========================================================================
    # Abandoned started claims (ADR 0054 §7, ADR 0055 §7)
    # =========================================================================

    @classmethod
    def build_log_model(cls):
        """The ``BuildAttemptLog`` subclass this record's attempts are kept in.

        Found from the foreign key the log declares back to this model under
        its ``TARGET_FIELD``; ``None`` when no log points here. Override it if
        more than one does.
        """
        for relation in cls._meta.related_objects:
            log_model = relation.related_model
            if issubclass(log_model, BuildAttemptLog) and relation.field.name == log_model.TARGET_FIELD:
                return log_model
        return None

    def running_attempt(self):
        """The ``running`` attempt of the claim this record is held under now,
        or None — never the leftover row of a claim since taken back."""
        log_model = self.build_log_model()
        if log_model is None or not self.locked_by:
            return None
        return log_model.objects.filter(
            **{log_model.TARGET_FIELD: self}, outcome=log_model.Outcome.RUNNING, claim=self.locked_by
        ).first()

    @classmethod
    def _abandoned_started_claims(cls, rows) -> dict:
        """``{pk: claim}`` of the rows among ``rows`` held under a started claim
        nobody has refreshed for HEARTBEAT_TIMEOUT."""
        return dict(
            rows.filter(status=cls.Status.BUILDING, locked_by__startswith=cls.STARTED_CLAIM_PREFIX)
            .exclude(cls._live_lock())
            .values_list("pk", "locked_by")
        )

    @classmethod
    def _taking_back(cls, rows, take_back) -> int:
        """Run ``take_back`` (an UPDATE of ``rows``), then complete the ``running``
        attempt of every abandoned started claim it took back as "worker lost".

        The claims are read before the UPDATE clears them. Returns what
        ``take_back`` returned.
        """
        abandoned = cls._abandoned_started_claims(rows)
        result = take_back()
        cls._lose_workers(abandoned)
        return result

    @classmethod
    def _lose_workers(cls, abandoned: dict) -> None:
        """Complete the ``running`` attempts of the claims in ``abandoned`` that
        were taken back, as "worker lost".

        Called after the UPDATE that took them back: a claim whose row still
        holds it was not taken (a save revived it in between), and its build is
        still running. A queued claim never reaches here — it has no attempt yet.
        """
        if not abandoned:
            return
        log_model = cls.build_log_model()
        if log_model is None:
            return
        kept = set(
            cls.objects.filter(pk__in=abandoned, locked_by__in=abandoned.values()).values_list("locked_by", flat=True)
        )
        log_model.complete_worker_lost([claim for claim in abandoned.values() if claim not in kept])

    @classmethod
    def reset_stale_locks(cls) -> int:
        """Reset BUILDING records whose claims are abandoned (crash recovery).

        A started claim is abandoned once its heartbeat has been quiet for
        HEARTBEAT_TIMEOUT, a queued one once LOCK_TIMEOUT has passed. Back to
        PENDING, so the next sweep re-dispatches them. The ``running`` attempt
        of an abandoned started claim is completed as "worker lost".
        """
        rows = cls.objects.filter(status=cls.Status.BUILDING, locked_at__isnull=False).exclude(cls._live_lock())
        return cls._taking_back(
            rows, lambda: rows.update(status=cls.Status.PENDING, locked_at=None, locked_by="", retry_after=None)
        )

    # =========================================================================
    # Transitions
    # =========================================================================

    @classmethod
    def _arrived_during_build(cls) -> Q:
        """A BUILDING row whose inputs changed since its build was claimed.

        The build may have read the old ones already, so however it ends the
        record is built again (#1081): every transition out of BUILDING asks
        this in its own UPDATE, so no arrival falls between the two.
        """
        return Q(status=cls.Status.BUILDING, retry_after__isnull=False)

    @classmethod
    def _unless_arrived(cls, status) -> Case:
        """``status``, or STALE for a row whose inputs changed while it was built."""
        return Case(
            When(cls._arrived_during_build(), then=Value(cls.Status.STALE.value)),
            default=Value(status.value),
            output_field=models.CharField(),
        )

    # Each of the four ways a build settles its record — ready, blocked, failed,
    # no data — returns whether it did. An instance holding a started claim (one
    # its worker took with ``refresh_build_lock``) settles only a row still held
    # under it: a build taken for dead, and since replaced, changes nothing, and
    # its caller stops there (#1081). An instance holding none settles the row
    # whoever holds it, as an operator's or a test's does.

    def _own_rows(self):
        """The row, as long as it is this instance's to settle."""
        rows = type(self).objects.filter(pk=self.pk)
        if self.is_started_claim(self.locked_by):
            rows = rows.filter(status=self.Status.BUILDING, locked_by=self.locked_by)
        return rows

    def require_claim(self) -> None:
        """Raise :class:`BuildSuperseded` unless the record is still this build's: asked before
        a build changes what it shares with a replacement."""
        if not self._own_rows().exists():
            held_as = self.locked_by or "the build"
            raise BuildSuperseded(f"{type(self).__name__} {self.pk}: {held_as} no longer holds it")

    def save_build(self, **fields) -> None:
        """Save what a build establishes as it goes, on the row and in memory, while the record is
        this build's; :class:`BuildSuperseded` once it is not. An instance holding no started
        claim saves whoever holds the row, as the transitions below do."""
        if not self._own_rows().update(**fields):
            self.require_claim()
        for name, value in fields.items():
            setattr(self, name, value)

    def _let_go(self, applied) -> bool:
        """Whether the settling UPDATE ``applied``, its claim then let go of in memory too.

        So a build that fails after it marked its record ready can still say so.
        """
        if applied:
            self.locked_at, self.locked_by = None, ""
        else:
            logger.warning(
                "%s %s: not settled — claim %s is no longer the one it is held under",
                type(self).__name__,
                self.pk,
                self.locked_by or "(none)",
            )
        return bool(applied)

    def mark_ready(self, **fields) -> bool:
        """A build finished. ``fields`` are the subclass's own coverage caches.

        The record is READY, or STALE when inputs arrived while it was built:
        the next sweep builds it again.

        Pass ``input_fingerprint`` here — that is what lets the next build skip.
        Returns whether the record was this build's to settle.
        """
        return self._let_go(
            self._own_rows().update(
                status=self._unless_arrived(self.Status.READY),
                built_at=timezone.now(),
                locked_at=None,
                locked_by="",
                error="",
                blocked_because="",
                **self.NO_BACKOFF,
                **fields,
            )
        )

    def mark_blocked(self, reason: str, attempt=None) -> bool:
        """The build refused because of the configuration (``BuildBlocked``).

        Not retried until ``blocked_reason()`` — asked by the sweep — clears,
        or an operator re-queues it. ``attempt`` is the build attempt that
        ended blocked, sent with ``build_blocked``. Returns whether the record
        was this build's to settle.
        """
        return self._let_go(self._block(self._own_rows(), reason, attempt=attempt))

    @classmethod
    def _failed(cls, error: str) -> dict:
        """The columns of a failure, backoff included, for one UPDATE.

        No backoff when inputs arrived during the build, as when they arrive
        after it failed (``mark_stale``).
        """
        now = timezone.now()
        last = len(cls.BACKOFF) - 1
        return dict(
            status=cls.Status.FAILED,
            locked_at=None,
            locked_by="",
            error=error[:MAX_TEXT_LENGTH],
            attempts=Case(
                When(cls._arrived_during_build(), then=Value(0)),
                default=F("attempts") + 1,
                output_field=models.IntegerField(),
            ),
            retry_after=Case(
                When(cls._arrived_during_build(), then=Value(None)),
                *(When(attempts=n, then=Value(now + delay)) for n, delay in enumerate(cls.BACKOFF[:last])),
                default=Value(now + cls.BACKOFF[last]),
                output_field=models.DateTimeField(),
            ),
        )

    @classmethod
    def fail_claim(cls, pk, claims, error: str) -> bool:
        """Mark FAILED (with backoff) only while BUILDING under one of ``claims``."""
        claims = [claim for claim in claims if claim]
        if not claims:
            return False
        return bool(
            cls.objects.filter(pk=pk, status=cls.Status.BUILDING, locked_by__in=claims).update(**cls._failed(error))
        )

    def mark_failed(self, error: str) -> bool:
        """A build failed; the sweep retries it once its backoff has passed.

        Returns whether the record was this build's to settle.
        """
        return self._let_go(self._own_rows().update(**self._failed(error)))

    def reset_backoff(self) -> None:
        """Make a FAILED record retryable now, and unblock one whose reason cleared.

        Call it when the record's configuration is saved: whoever saved it
        expects the next sweep to try, not one an hour away. ``queue_rebuild``
        and ``mark_stale`` reset the backoff themselves. Inputs that arrived
        during a build still running are not forgotten.
        """
        rows = type(self).objects.filter(pk=self.pk)
        rows.exclude(self._arrived_during_build()).update(**self.NO_BACKOFF)
        if self.blocked_reason() is None:
            self._unblock(rows)

    def mark_no_data(self) -> bool:
        """Park the record when there is nothing to build from at all.

        Unlike FAILED, NO_DATA is not retried by the sweep — retrying cannot
        succeed until data actually arrives, at which point whatever watches
        arrivals transitions it back to STALE. Data that arrived while the
        build was finding none leaves it STALE here. Returns whether the record
        was this build's to settle.
        """
        return self._let_go(
            self._own_rows().update(
                status=self._unless_arrived(self.Status.NO_DATA),
                locked_at=None,
                locked_by="",
                error="",
                blocked_because="",
                **self.NO_BACKOFF,
            )
        )

    def mark_stale(self) -> None:
        """The inputs changed.

        READY or NO_DATA → STALE. A record already PENDING or STALE is rebuilt
        by the next sweep anyway, and so is a FAILED one, whose backoff is reset
        so that sweep is the next one (ADR 0054). A BUILDING record keeps its
        status, since overwriting it would drop a live claim, but the arrival is
        noted on it, so the build settles it STALE rather than READY or NO_DATA
        (``_arrived_during_build``).

        One UPDATE, so a build settling the record meanwhile is either told of
        the arrival or found already settled.
        """
        status = self.Status
        type(self).objects.filter(
            pk=self.pk, status__in=[status.READY, status.NO_DATA, status.BUILDING, status.FAILED]
        ).update(
            status=Case(
                When(status__in=[status.READY, status.NO_DATA], then=Value(status.STALE.value)),
                default=F("status"),
            ),
            attempts=Case(
                When(status=status.FAILED, then=Value(0)),
                default=F("attempts"),
                output_field=models.IntegerField(),
            ),
            retry_after=Case(
                When(status=status.BUILDING, then=Value(timezone.now())),
                default=Value(None),
                output_field=models.DateTimeField(),
            ),
        )

    def queue_rebuild(self) -> bool:
        """Flip to PENDING so the next sweep rebuilds — the operator's manual
        re-queue.

        Never dispatches a task itself: the sweep's ``get_buildable`` picks the
        row up on its normal cadence, so this path shares the sweep's locking
        exactly. The guard mirrors ``get_buildable``'s exclusion — a BUILDING
        row with a live lock is left to its worker (returns False); a stuck one
        (expired or missing lock stamp) is reset like ``reset_stale_locks``
        would. Single conditional UPDATE, so it cannot race a concurrent
        ``claim_for_build``.

        A record whose ``blocked_reason()`` names something is set BLOCKED
        instead, and the call returns False: read ``status`` afterwards to tell
        blocked from busy.
        """
        reason = self.blocked_reason()
        rows = type(self).objects.filter(pk=self.pk).exclude(self._live_lock())
        if reason:
            self._taking_back(rows, lambda: self._block(rows, reason))
            return False
        return bool(
            self._taking_back(
                rows,
                lambda: rows.update(
                    status=self.Status.PENDING, locked_at=None, locked_by="", blocked_because="", **self.NO_BACKOFF
                ),
            )
        )

    # =========================================================================
    # Queries
    # =========================================================================

    @classmethod
    def get_buildable(cls):
        """Records that need building: PENDING, STALE, or FAILED once its
        ``retry_after`` has passed.

        A record already in flight is BUILDING — claimed at dispatch — and so is
        excluded by the status filter itself. Subclasses override to add the
        ``select_related`` their build needs.
        """
        return cls.objects.filter(status__in=cls.BUILDABLE_STATUSES).exclude(
            status=cls.Status.FAILED, retry_after__gt=timezone.now()
        )

    def is_up_to_date(self, fingerprint: str) -> bool:
        """Whether a build over inputs fingerprinting as ``fingerprint`` would
        reproduce what is already there.

        A blank fingerprint is never up to date: it means either the caller
        cannot fingerprint its inputs or nothing has been built, and both have
        to build.
        """
        return bool(fingerprint) and self.status == self.Status.READY and self.input_fingerprint == fingerprint


class BuildAttemptLog(models.Model):
    """One attempt at building, or one retention pass, kept after the fact.

    The built record only ever holds the *latest* state — a failed build
    overwrites the previous error in place — so without these rows an operator
    cannot see that a build has been failing all week, or how long it used to
    take. Pruned by ``prune_expired`` on whatever daily task the subclass
    already runs.

    Subclasses supply the foreign key (its target and ``related_name`` differ per
    grain) and name it in ``TARGET_FIELD``, plus any columns describing what the
    build did — how it classified the work, how much it wrote, what snapshot it
    produced. Those vocabularies are the subclass's; only kind, outcome, timing
    and the error are universal.

    A build's row is opened when the build starts (ADR 0055 §1): outcome
    ``running``, no finish time, and the Correlation of the chain it runs in
    (§6), so an operator can open a build while it runs and follow it to its
    Timeline. It is completed in place, never written twice. ``running`` is not
    yet an outcome — anything counting outcomes must say what it does with one;
    retention ages one out like any other row. A retention pass, which has nothing to watch, is still
    written finished in one go through :meth:`record`.
    """

    RETENTION = timedelta(days=30)

    #: How many warning and error lines one attempt keeps; past it they are
    #: only counted (ADR 0055 §5).
    MAX_LOG_LINES = 50

    #: Name of the FK the subclass declares back to its built record.
    TARGET_FIELD = "target"

    #: The error of an attempt whose worker died under it (ADR 0055 §7).
    WORKER_LOST = "worker lost"

    class Kind(models.TextChoices):
        BUILD = "build", "Build"
        GC = "gc", "Garbage collection"

    class Outcome(models.TextChoices):
        RUNNING = "running", "Running"
        SUCCESS = "success", "Success"
        FAILURE = "failure", "Failure"
        BLOCKED = "blocked", "Blocked"
        NO_DATA = "no_data", "No data"

    kind = models.CharField(max_length=10, choices=Kind.choices)
    outcome = models.CharField(max_length=10, choices=Outcome.choices)
    started_at = models.DateTimeField()
    #: Empty while the attempt is running.
    finished_at = models.DateTimeField(null=True, blank=True)
    error = models.TextField(blank=True)
    #: The chain the attempt ran in (ADR 0030), which is where its Timeline is.
    #: Empty for a build started outside any chain — a shell, a test.
    correlation_id = models.UUIDField(null=True, blank=True)
    #: The full traceback of a failure, beside its message in ``error``.
    traceback = models.TextField(blank=True)
    #: WARNING and ERROR records logged in the build's context, oldest first:
    #: ``{"at", "level", "logger", "message"}`` each, at most ``MAX_LOG_LINES``.
    log_lines = models.JSONField(default=list, blank=True)
    #: How many more arrived past ``MAX_LOG_LINES`` and were not kept.
    log_lines_dropped = models.PositiveIntegerField(default=0)
    #: How far the attempt got, in the phases its builder named, in order (ADR
    #: 0055 §2): each a dict of name, status, started_at, duration, position,
    #: total and label. Saved while the attempt runs; see ``progress``. Empty
    #: for a builder that names none.
    phases = models.JSONField(default=list, blank=True)
    #: The started claim (``celery-<task id>``) the build ran under, which is
    #: how crash recovery finds the row of a claim it takes back (ADR 0055 §7).
    #: Empty for a retention pass and a build run outside any claim.
    claim = models.CharField(max_length=100, blank=True, default="")

    class Meta:
        abstract = True
        ordering = ["-started_at"]

    @property
    def is_running(self) -> bool:
        return self.outcome == self.Outcome.RUNNING

    @property
    def worker_lost(self) -> bool:
        """Whether the attempt was completed by crash recovery, its worker gone."""
        return self.outcome == self.Outcome.FAILURE and self.error == self.WORKER_LOST

    @property
    def duration(self) -> timedelta | None:
        """How long the attempt took; ``None`` while it is still running."""
        if self.finished_at is None:
            return None
        return self.finished_at - self.started_at

    @classmethod
    def open(cls, target, kind, correlation_id=None) -> "BuildAttemptLog":
        """The row of an attempt starting now: ``running``, not finished.

        A build keeps the claim its record is held under, so its row can be
        completed if that claim is found abandoned.
        """
        is_build = kind == cls.Kind.BUILD and isinstance(target, BuildDisciplinedModel)
        return cls.objects.create(
            **{cls.TARGET_FIELD: target},
            kind=kind,
            outcome=cls.Outcome.RUNNING,
            started_at=timezone.now(),
            correlation_id=correlation_id,
            claim=target.locked_by if is_build else "",
        )

    @classmethod
    def complete_worker_lost(cls, claims) -> int:
        """Complete the ``running`` attempts of abandoned ``claims`` as failures,
        "worker lost", keeping their phases (ADR 0055 §7).

        The phase each stopped in is failed; the rest stay as the build last
        saved them. Conditional on the row still running, so each is completed
        once, and a worker that turns out to be alive cannot overwrite it.
        Returns how many were completed.
        """
        from .progress import stopped

        claims = [claim for claim in claims if claim]
        if not claims:
            return 0
        completed = 0
        for attempt in cls.objects.filter(outcome=cls.Outcome.RUNNING, claim__in=claims):
            completed += cls.objects.filter(pk=attempt.pk, outcome=cls.Outcome.RUNNING).update(
                outcome=cls.Outcome.FAILURE,
                finished_at=timezone.now(),
                error=cls.WORKER_LOST,
                phases=stopped(attempt.phases),
            )
        return completed

    def beat_lock(self) -> bool:
        """Re-stamp the lock of the claim this attempt runs under — the heartbeat
        its progress save carries (ADR 0055 §3). False when it runs under none."""
        if not self.claim:
            return False
        field = self._meta.get_field(self.TARGET_FIELD)
        return field.related_model.beat_lock(getattr(self, field.attname), self.claim)

    def complete(self, outcome, **fields) -> None:
        """Finish this attempt in place, with whatever it established.

        A conditional UPDATE on the running row, so an attempt already completed
        elsewhere is not overwritten, and one whose target was deleted under it
        (taking the row with it) completes nothing rather than raising.
        """
        finished_at = timezone.now()
        type(self).objects.filter(pk=self.pk, outcome=self.Outcome.RUNNING).update(
            outcome=outcome, finished_at=finished_at, **fields
        )
        self.outcome, self.finished_at = outcome, finished_at
        for name, value in fields.items():
            setattr(self, name, value)

    @classmethod
    def record(cls, target, kind, outcome, started_at, **fields) -> "BuildAttemptLog":
        """One attempt/run row, stamped finished now."""
        return cls.objects.create(
            **{cls.TARGET_FIELD: target},
            kind=kind,
            outcome=outcome,
            started_at=started_at,
            finished_at=timezone.now(),
            **fields,
        )

    @classmethod
    def prune_expired(cls) -> int:
        """Delete rows older than RETENTION; returns the number removed.

        A ``running`` row goes too once it is that old: no worker runs a build
        for the whole window, so one still open has been missed by crash
        recovery (ADR 0055 §7) — it is not a build anybody can still watch, and
        it must not live forever. A younger ``running`` row is left alone.
        """
        cutoff = timezone.now() - cls.RETENTION
        deleted, _ = cls.objects.filter(started_at__lt=cutoff).delete()
        return deleted
