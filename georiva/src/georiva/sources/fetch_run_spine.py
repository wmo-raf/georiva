"""
The run-tracking spine: the `FetchRun` lifecycle, around a loop it does not own.

A run begins, a loop does the work, and the run ends `completed` or — when the
loop stopped or an exception escaped it — `failed` with its stop reason, due
its retry, its feed and collection link stamped, its events recorded (ADR 0031).
A loop that hears an operator's cancel ends it `cancelled` instead: no retry, no event.
One whose worker is stopped under it ends `interrupted`, due its retry (ADR 0071).
What the loop does is its own business: the Loader walks a plan of files; a
harvest lists an upstream window and has no `FetchedFile` rows at all
(ADR 0042 §4–5). Nothing here reads a plan row or a file count.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime

from django.db import transaction
from django.utils import timezone
from task_ferry.exceptions import JobCancelled

from georiva.core.phases import DONE, FAILED, PhaseTracker
from georiva.sources.run_heartbeat import RunHeartbeat

logger = logging.getLogger(__name__)


#: The stop reason of a run that was cancelled, as its unreached rows give it.
CANCELLED_BY_OPERATOR = "cancelled by operator"
#: The same, of a run whose worker was told to stop.
WORKER_STOPPED = "its worker was stopped"


def not_attempted(reason: str) -> str:
    """The error of a planned row a run that ended for ``reason`` never reached."""
    return f"not attempted: the run stopped ({reason})"


def cut_off(reason: str) -> str:
    """The error of the row a run was fetching when it ended for ``reason``."""
    return f"interrupted: the run stopped while fetching ({reason})"


class RunStopped(Exception):
    """Raised by a loop when the source cannot serve it: the run ends early,
    FAILED, for `reason` (#478)."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class FeedAlreadyRunning(Exception):
    """Raised instead of beginning an exclusive run while another run of its
    feed is still running: no run begins, and nothing is recorded (#683)."""

    def __init__(self, running):
        super().__init__(f"FetchRun {running.pk} of feed {running.data_feed_id} is still running")
        self.running = running


@dataclass
class RunResult:
    """What one run came to, as its caller sees it. A loop subclasses this to
    carry its own counts; the spine fills in how the run ended."""

    started_at: datetime = field(default_factory=timezone.now)
    finished_at: datetime | None = None

    errors: list[str] = field(default_factory=list)

    # Why the run stopped before its loop finished, if it did (#478)
    stop_reason: str | None = None
    # Set when it stopped because the source cannot serve us: the feed's other
    # collections are then not attempted in the same tick.
    source_unavailable: str | None = None
    # Set when it stopped because it was cancelled; `stop_reason` says so too.
    cancelled: bool = False
    # The longest wait the source asked for, in seconds: a floor under the
    # retry backoff (#480). The loop sets it.
    retry_after: float | None = None
    # The stages the loop names as it goes (ADR 0031 §10). The spine ties it to
    # the run's row; with no run it tracks them in memory only.
    progress: PhaseTracker = field(default_factory=PhaseTracker, repr=False, compare=False)
    # Asks the run's row whether it is to be cancelled (`FetchRun.cancel_asked`). The
    # spine sets it; with no run there is nobody to ask, and nothing to cancel.
    ask_cancel: Callable[[], bool] | None = field(default=None, repr=False, compare=False)
    _cancel_asked: bool = field(default=False, repr=False, compare=False)
    _cancel_looked_at: float | None = field(default=None, repr=False, compare=False)

    @property
    def success(self) -> bool:
        return self.stop_reason is None

    @property
    def status(self) -> str:
        """The word the feed keeps as its `last_run_status`; a cancelled run leaves it as it was."""
        if self.cancelled:
            return "cancelled"
        return "failed" if self.stop_reason else "success"

    def cancel_asked(self, *, within: float = 0) -> bool:
        """Whether an operator asked for this run to be cancelled (ADR 0031 §11). A no
        found less than `within` seconds ago stands, for a loop whose steps cost less than
        the question; a yes stands for good."""
        if self._cancel_asked or self.ask_cancel is None:
            return self._cancel_asked
        now = time.monotonic()
        if self._cancel_looked_at is None or now - self._cancel_looked_at >= within:
            self._cancel_looked_at = now
            self._cancel_asked = self.ask_cancel()
        return self._cancel_asked

    def stop_if_cancelled(self) -> None:
        """Raise `JobCancelled`, which ends the run cancelled, once that was asked for."""
        if self.cancel_asked():
            raise JobCancelled

    def counters(self) -> dict[str, int]:
        """The `FetchRun` counter fields this loop owns, as they stand now. A
        loop with nothing to count reports none."""
        return {}

    @property
    def duration_seconds(self) -> float:
        if self.finished_at:
            return (self.finished_at - self.started_at).total_seconds()
        return 0.0

    def finish(self):
        self.finished_at = timezone.now()

    def add_error(self, error: str):
        self.errors.append(error)
        # Keep only last 50 errors
        if len(self.errors) > 50:
            self.errors = self.errors[-50:]


def run_tracked(
    walk: Callable,
    *,
    result: RunResult,
    data_feed,
    collection,
    resumed_from=None,
    loader_job=None,
    settle: Callable | None = None,
    exclusive: bool = False,
    logger: logging.Logger = logger,
) -> RunResult:
    """
    Run `walk` inside a `FetchRun` for `collection`, and end the run by how it went.

    `walk(fetch_run)` is the loop. It returns when it has done all it meant to
    (the run ends COMPLETED, whatever failed along the way), raises `RunStopped`
    when the source cannot serve it, or lets an exception escape; both of those
    end the run FAILED, `Stopped: <reason>`, and neither propagates.

    The loop calls `result.stop_if_cancelled()` between its steps. The `JobCancelled`
    that raises ends the run CANCELLED and does not propagate either: a caller with
    more to do after this run reads `result.cancelled`. A run that was asked to stop
    and went wrong before it heard is cancelled too, since a failed one is retried.

    A worker told to stop raises `SystemExit` in the loop, wherever it is. That ends the
    run INTERRUPTED and due its retry, as the sweep would have, and does propagate: the
    process must exit. Should ending it fail, the run is left for the sweep.

    `settle(fetch_run, stop_reason)`, if given, runs once the loop has ended,
    however it ended and before the run is: where the loop lets go of what it
    held and settles whatever rows it planned. `result.counters()` and
    `result.retry_after` are read after it.

    `resumed_from` is the run this one retries, and `loader_job` the job it runs in,
    which the sweep asks about a run whose worker died. With no `data_feed` there is
    nothing to track: the loop runs with `fetch_run=None` and only `result`
    says how it went.

    `exclusive` runs at most one run of the feed at a time: while another is
    running, `FeedAlreadyRunning` is raised and no run begins. The running run
    is the claim, so a worker that dies holding it holds the feed until the
    stale-run sweep interrupts it (#683).

    The loop names its stages on `result.progress`, saved to the run as it
    goes; the stage it ends in is closed done, or failed when the run is
    (ADR 0031 §10). While the loop runs, a `RunHeartbeat` re-stamps the run, so the sweep knows
    within minutes when the worker running it has died (ADR 0031 §9). A run the
    sweep declared dead before its loop returned stays as the sweep left it,
    and so does its feed's last-run stats: its retry reports what it came to.
    """
    from georiva.sources.models import FetchRun

    fetch_run = None
    began_at = timezone.now()
    if data_feed:
        with transaction.atomic():
            if exclusive:
                _claim(data_feed)
            fetch_run = FetchRun.begin(
                data_feed=data_feed, collection=collection, resumed_from=resumed_from, loader_job=loader_job
            )
        began_at = fetch_run.lineage_began_at()

    if fetch_run:
        result.progress = PhaseTracker(write=fetch_run.write_phases)
        result.ask_cancel = fetch_run.cancel_asked
    heartbeat = RunHeartbeat(fetch_run.pk).start() if fetch_run else None
    worker_stop = None
    try:
        _walk_unless_cancelled(walk, fetch_run, result)

    except RunStopped as stop:
        logger.warning(f"Run stopped: {stop.reason}")
        result.add_error(stop.reason)
        result.stop_reason = result.source_unavailable = stop.reason

    except JobCancelled:
        logger.info(f"Run {CANCELLED_BY_OPERATOR}")
        result.cancelled = True
        result.stop_reason = CANCELLED_BY_OPERATOR

    except Exception as e:
        logger.exception(f"Run failed: {e}")
        result.add_error(str(e))
        result.stop_reason = f"{type(e).__name__}: {e}"

    except BaseException as stop:
        logger.warning(f"Run interrupted: {WORKER_STOPPED}")
        worker_stop = stop
        result.stop_reason = WORKER_STOPPED

    if heartbeat:
        heartbeat.stop()
    try:
        ended = _end(fetch_run, result, settle, interrupted=worker_stop is not None)
        if data_feed and ended:
            data_feed._update_run_stats(result, collection, started_at=began_at)
    except Exception:
        if worker_stop is None:
            raise
        logger.exception("The run could not be ended as its worker stopped — left for the recovery sweep")
    if worker_stop is not None:
        raise worker_stop
    return result


def _end(fetch_run, result, settle, *, interrupted: bool) -> bool:
    """Settle what the loop left and end the run by how it went; False if it had ended already."""
    from georiva.sources.models import FetchRun

    if interrupted:
        if result.cancel_asked():
            result.cancelled = True
            result.stop_reason = CANCELLED_BY_OPERATOR
        else:
            result.add_error(FetchRun.INTERRUPTED_MESSAGE)
    result.finish()
    if settle:
        settle(fetch_run, result.stop_reason)

    phases = result.progress.finish(FAILED if result.stop_reason else DONE)
    if fetch_run is None:
        return True
    counters = result.counters()
    if phases:
        counters["phases"] = phases
    # A run whose loop finished completed, whatever failed inside it;
    # one that stopped before the end failed (#478), unless it was told to.
    if result.cancelled:
        return fetch_run.mark_cancelled(**counters)
    if interrupted:
        return fetch_run.mark_interrupted(
            error=f"{FetchRun.INTERRUPTED_MESSAGE}.", retry_after=result.retry_after, **counters
        )
    if result.stop_reason:
        return fetch_run.mark_failed(
            error=f"{FetchRun.STOPPED_PREFIX}{result.stop_reason}",
            retry_after=result.retry_after,
            **counters,
        )
    return fetch_run.mark_completed(retry_after=result.retry_after, **counters)


def _walk_unless_cancelled(walk, fetch_run, result) -> None:
    try:
        walk(fetch_run)
    except JobCancelled:
        raise
    except Exception:
        result.stop_if_cancelled()
        raise


def _claim(data_feed) -> None:
    """Hold the feed's row until the caller's transaction ends, and refuse if a
    run of the feed is running. Two claims of one feed are serialised by the
    lock, so the second sees the first's run once it has begun."""
    from georiva.sources.models import DataFeed, FetchRun

    DataFeed.objects.non_polymorphic().select_for_update().filter(pk=data_feed.pk).values_list("pk").first()
    running = FetchRun.objects.filter(data_feed_id=data_feed.pk, status=FetchRun.Status.RUNNING).first()
    if running is not None:
        raise FeedAlreadyRunning(running)


def record_not_attempted(
    result: RunResult,
    reason: str,
    *,
    data_feed,
    collection,
    resumed_from=None,
    logger: logging.Logger = logger,
) -> RunResult:
    """
    End a collection's run before it starts: a `FetchRun` FAILED at once with
    `reason`, never started, and no loop run. Nothing is asked of the source —
    the feed short-circuit after a sibling collection's run found it
    unavailable (ADR 0031 §5).
    """
    from georiva.sources.models import FetchRun

    result.stop_reason = reason
    result.add_error(reason)
    result.finish()
    if data_feed:
        fetch_run = FetchRun.objects.create(
            data_feed=data_feed,
            collection=collection,
            status=FetchRun.Status.RUNNING,
            resumed_from=resumed_from,
        )
        fetch_run.mark_failed(error=reason)
        data_feed._update_run_stats(result, collection, started_at=fetch_run.lineage_began_at())
    logger.info(f"Not attempted: {reason}")
    return result
