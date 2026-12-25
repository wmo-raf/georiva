"""Putting a build on a queue, and recording that it happened.

Every entry point here exists because doing the obvious thing is wrong in a way
that only shows up under load:

``dispatch_build``   claims *before* queueing, so a record waiting behind a
                     backlog is not dispatched again by the next sweep (#398)
``stand_down``       lets a copy holding a recycled claim exit rather than run
                     beside its replacement
``sweep_builds``     recovers abandoned claims before looking for work, so a
                     crashed build is picked up on the same pass
``build_attempt``    records an attempt from its start, so a running build can
                     be watched, and a failed one with whatever it had learned
                     before it died, not just the exception
"""

import logging
import traceback
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import uuid4

from .heartbeat import Heartbeat
from .models import BuildBlocked, BuildNoData
from .progress import BLOCKED, FAILED, BuildFacts

logger = logging.getLogger(__name__)

#: Whether the current build task has reached ``build_attempt``. Reset by
#: ``ChainedBuildTask`` as each task starts, so its ``on_failure`` can tell a
#: failure the attempt log already holds from one that happened before it.
build_started: ContextVar[bool] = ContextVar("build_started", default=False)


@dataclass(frozen=True)
class SweepResult:
    """What one sweep pass did."""

    reset: int
    dispatched: int
    unblocked: int = 0


def dispatch_build(model, pk, task, claimed_by: str = "dispatch", force: bool = False) -> bool:
    """Claim one record and queue its build; return whether it was queued.

    The only way a build should reach Celery. Claiming first is what stops a
    record waiting in the queue from being dispatched again by the next sweep.
    The claim is unique per dispatch and travels with the task, so the one case
    claiming alone does not cover — a queue wait long enough for
    ``reset_stale_locks`` to recycle the lock and a later sweep to dispatch a
    second copy — resolves in favour of the newer copy rather than running both.

    A claim we then fail to dispatch leaves the row BUILDING until
    ``reset_stale_locks`` recovers it, which is the same path a worker crash
    takes. ``force`` is the operator's rebuild of a record that does not need
    one.

    ``task`` is dispatched with ``delay(pk, claim)`` and never
    ``apply_async(queue=...)``: the queue a task declares is the only routing
    there is (ADR 0025), and an AST sweep in ``ingestion/tests/test_queue_routing.py``
    keeps it that way.
    """
    if model.block_unless_buildable(pk, force=force):
        return False

    claim = f"{claimed_by}-{uuid4().hex[:8]}"
    if not model.claim_for_build(pk, claim, force=force):
        return False

    task.delay(pk, claim)
    return True


def stand_down(record, claim: str) -> bool:
    """Whether this copy of the build should exit without building.

    True when the claim it was dispatched under is no longer the one the row is
    held under: a queue wait longer than ``LOCK_TIMEOUT`` lets the sweep free the
    row and dispatch a replacement, and two builders writing one artefact is the
    failure the claim exists to prevent.
    """
    if record.holds_claim(claim):
        return False

    logger.info(
        "%s %s reclaimed (%s holds it, not %s) — standing down",
        type(record).__name__,
        record.pk,
        record.locked_by or "nobody",
        claim,
    )
    return True


def sweep_builds(model, task, claimed_by: str = "sweep") -> SweepResult:
    """Recover abandoned claims, then claim and dispatch everything buildable.

    The periodic safety net behind every trigger: whatever a signal failed to
    dispatch, or a worker died holding, is picked up on the next pass. Belongs
    on ``georiva-default`` with the other sweeps — never on ``georiva-ingestion``,
    which admits fetch and extraction only (ADR 0025).
    """
    reset = model.reset_stale_locks()
    if reset:
        logger.info("%s: reset %d stale lock(s)", model.__name__, reset)

    unblocked = model.recheck_blocked()
    if unblocked:
        logger.info("%s: unblocked %d record(s)", model.__name__, unblocked)

    pks = list(model.get_buildable().values_list("pk", flat=True))
    dispatched = sum(dispatch_build(model, pk, task, claimed_by=claimed_by) for pk in pks)
    if dispatched:
        logger.info("%s: dispatched %d build task(s)", model.__name__, dispatched)

    return SweepResult(reset=reset, dispatched=dispatched, unblocked=unblocked)


def release_unstarted_claim(
    model, log_model, pk, claims, error: str, log: bool = True, trace: str = "", context=None
) -> bool:
    """Settle a record whose build task failed before its build could.

    Marks it FAILED with backoff and releases the claim — but only while it is
    still BUILDING under one of ``claims`` (the queued claim the task was sent
    with, or the started one it took over), so a copy whose claim was recycled
    never touches its replacement. Logs an attempt with ``error`` unless the
    build had already logged one, keeping ``trace`` (the traceback) on it and
    the Correlation of ``context``, the chain the task was dispatched in, when
    one is known (ADR 0055 §5, §6). Then sends ``hooks.build_task_failed`` in
    that chain, for the model's app to record. Returns whether the record was
    released.
    """
    from django.utils import timezone

    from georiva.events.context import use_context

    from . import hooks

    record = model.objects.filter(pk=pk).first()
    if record is None or not model.fail_claim(pk, claims, error):
        return False
    if not log:
        # The build logged its own attempt, under the started claim.
        attempt = (
            log_model.objects.filter(**{log_model.TARGET_FIELD: record}, claim__in=[c for c in claims if c])
            .order_by("-started_at")
            .first()
        )
    else:
        attempt = log_model.record(
            record,
            log_model.Kind.BUILD,
            log_model.Outcome.FAILURE,
            timezone.now(),
            error=error,
            traceback=trace,
            correlation_id=context.correlation_id if context else None,
        )
    logger.warning("%s %s: build task failed before building — %s", model.__name__, pk, error)
    with use_context(context) if context else nullcontext():
        hooks.build_task_failed.send(sender=model, record=record, error=error, attempt=attempt)
    return True


@contextmanager
def build_attempt(log_model, target, kind=None):
    """Record one attempt from its start, and complete it however it ends.

    The row is opened ``running`` before the build does anything, carrying the
    Correlation of the chain it runs in (ADR 0055 §1, §6), so a build can be
    watched while it runs and followed to its Timeline. It is then completed in
    place — never a second row.

    Yields a :class:`~.progress.BuildFacts` — a dict the build fills in as it
    goes, so an attempt that dies half-way still reports what it had established
    — how it classified the work, how much it had written — rather than an
    exception and nothing else. The keys are the log model's columns. Its phase
    API (``expect``, ``phase``, ``advance``) records how far the build has got,
    saved to the row while it runs (ADR 0055 §2–§4); the phase it ends in is
    closed done, failed or blocked with it. ``BuildBlocked`` ends the attempt
    and the record BLOCKED, ``BuildNoData`` ends both NO_DATA; neither
    propagates. ``facts.attempt_pk`` names the row. WARNING
    and ERROR records logged in the build's context are kept on the row, and a
    failure keeps its traceback (ADR 0055 §5). The exception propagates: marking
    the record FAILED is the caller's, because only it knows which record and
    what to say.

        try:
            with build_attempt(PublicationBuildLog, publication) as facts:
                facts["mode"] = plan.mode
                facts["points_written"] = write(plan)
        except Exception as exc:
            publication.mark_failed(str(exc))

    Each ``mark_…`` returns whether it applied. False means the build was taken
    for dead and its record is a replacement's: stop, and announce nothing.
    """
    from georiva.events.context import current_context

    from .capture import capture_lines

    context = current_context()
    attempt = log_model.open(
        target,
        kind or log_model.Kind.BUILD,
        correlation_id=context.correlation_id if context else None,
    )
    facts = BuildFacts(attempt)
    heartbeat = Heartbeat.start(target, facts, kind)
    build_started.set(True)
    with capture_lines(log_model.MAX_LOG_LINES) as captured:
        try:
            yield facts
        except BuildBlocked as exc:
            attempt.complete(
                log_model.Outcome.BLOCKED,
                error=str(exc),
                phases=facts.finish(BLOCKED),
                **_captured(captured),
                **facts,
            )
            target.mark_blocked(str(exc), attempt=attempt)
        except BuildNoData as exc:
            logger.info("%s %s: nothing to build from — %s", type(target).__name__, target.pk, exc)
            attempt.complete(
                log_model.Outcome.NO_DATA, error=str(exc), phases=facts.finish(), **_captured(captured), **facts
            )
            target.mark_no_data()
        except Exception as exc:
            attempt.complete(
                log_model.Outcome.FAILURE,
                error=str(exc),
                traceback=traceback.format_exc(),
                phases=facts.finish(FAILED),
                **_captured(captured),
                **facts,
            )
            raise
        else:
            attempt.complete(log_model.Outcome.SUCCESS, phases=facts.finish(), **_captured(captured), **facts)
        finally:
            heartbeat.stop()


def _captured(captured) -> dict:
    """The attempt-row columns for what a build logged (ADR 0055 §5)."""
    return {"log_lines": captured.lines, "log_lines_dropped": captured.dropped}
