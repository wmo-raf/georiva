"""
GeoRiva Loader

Orchestrates data loading by using DataSource.
"""

import json
import logging
import shutil
import tempfile
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from django.conf import settings
from django.utils import timezone
from task_ferry.exceptions import JobCancelled

from georiva.core.storage import BucketType, storage
from georiva.sources.fetch.base import BaseFetchStrategy, FailureScope, FetchResult, FileRequest, NotPublished
from georiva.sources.fetch_run_spine import (
    RunResult,
    RunStopped,
    cut_off,
    not_attempted,
    record_not_attempted,
    run_tracked,
)
from georiva.sources.source import BaseDataSource


@dataclass
class CandidateFile:
    """One file the source offers right now, classified against storage —
    the unit of the read-only "check for new files" dry run (PRD #217)."""

    filename: str
    storage_path: str
    exists: bool


@dataclass
class LoaderRunResult(RunResult):
    """Result of a complete loader run."""

    # Counts
    files_requested: int = 0
    files_fetched: int = 0
    files_skipped: int = 0
    files_failed: int = 0
    files_queued: int = 0  # For async sources (CDS API)
    files_not_published: int = 0  # The source said: not out upstream yet (ADR 0070)
    bytes_transferred: int = 0

    # When each file not published yet is due, None where the source did not say.
    not_published_due: list = field(default_factory=list)

    # Set when the run ended at its time limit: what it left, as one line.
    cut_note: str | None = None

    # Details
    fetch_results: list = field(default_factory=list)
    stored_paths: list[str] = field(default_factory=list)  # storage paths of successfully fetched files

    # Context
    run_time: datetime | None = None  # For forecasts: which model run

    @property
    def notes(self) -> list[str]:
        """What the run left for a later one, a line each: the run's message when
        nothing went wrong. Each file's own due date is on its row."""
        notes = [self.cut_note] if self.cut_note else []
        count = self.files_not_published
        if not count:
            return notes
        line = f"{count} file{'s' if count != 1 else ''} not published yet"
        due = sorted({d for d in self.not_published_due if d is not None})
        if len(due) == 1:
            line += f", due by {due[0].isoformat()}"
        elif due:
            line += f", due between {due[0].isoformat()} and {due[-1].isoformat()}"
        return [*notes, line]

    @property
    def success(self) -> bool:
        return self.files_failed == 0 and self.files_fetched > 0

    @property
    def partial_success(self) -> bool:
        return self.files_fetched > 0 and self.files_failed > 0

    @property
    def status(self) -> str:
        if self.cancelled:
            return "cancelled"
        if self.stop_reason:
            return "failed"
        if self.files_queued > 0:
            return "queued"
        if self.files_fetched == 0 and self.files_failed == 0:
            return "empty"
        elif self.success:
            return "success"
        elif self.partial_success:
            return "partial"
        return "failed"

    def counters(self) -> dict[str, int]:
        return {
            "files_fetched": self.files_fetched,
            "files_skipped": self.files_skipped,
            "files_failed": self.files_failed,
            "files_not_published": self.files_not_published,
            "bytes_transferred": self.bytes_transferred,
        }

    def summary(self) -> str:
        return (
            f"LoaderRunResult[{self.status}]: "
            f"{self.files_fetched} fetched, {self.files_skipped} skipped, "
            f"{self.files_failed} failed, {self.files_not_published} not published yet, "
            f"{self.bytes_transferred / 1024 / 1024:.1f} MB "
            f"in {self.duration_seconds:.1f}s"
        )

    def to_dict(self) -> dict:
        return {
            "status": self.status,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "files_requested": self.files_requested,
            "files_fetched": self.files_fetched,
            "files_skipped": self.files_skipped,
            "files_failed": self.files_failed,
            "files_queued": self.files_queued,
            "files_not_published": self.files_not_published,
            "notes": self.notes,
            "bytes_transferred": self.bytes_transferred,
            "duration_seconds": self.duration_seconds,
            "errors": self.errors,
            "run_time": self.run_time.isoformat() if self.run_time else None,
            "stop_reason": self.stop_reason,
            "summary": self.summary(),
        }


#: A pull run's stages, as its run shows them (ADR 0031 §10).
PLANNING = "Planning"
FETCHING = "Fetching"


def _format_duration(seconds: float) -> str:
    """A time limit as people write it: 2h, 15m, 90s."""
    for unit, size in (("h", 3600), ("m", 60)):
        if seconds >= size and seconds % size == 0:
            return f"{int(seconds // size)}{unit}"
    return f"{seconds:g}s"


@dataclass
class _PlanWalk:
    """One run's walk through its plan: what it has come to so far, and the row
    it is on."""

    result: LoaderRunResult
    # The row being fetched right now; failed when the run is settled if it
    # stopped under it. Tracked rather than swept by status: a queued result
    # also leaves its row FETCHING, and that is not a failure.
    in_flight: object | None = None


def plan_from_earlier_run(earlier, collection):
    """The requests an earlier run failed, rebuilt from its stored plan, or None
    when the source must be asked again: the run is not for this collection, has
    no failed rows (plan generation failed, a short-circuited run), or has one
    whose request was never stored (#480).

    Those it never reached come first: behind the ones that failed, a run cut at its
    time limit could spend every retry on the same files and never try the rest."""
    if earlier is None or collection is None or earlier.collection_id != collection.pk:
        return None
    from georiva.sources.models import FetchedFile

    failed = list(earlier.fetched_files.filter(status=FetchedFile.Status.FAILED))
    if not failed or any(not row.request_payload for row in failed):
        return None
    failed.sort(key=lambda row: row.failure_scope != FailureScope.NOT_ATTEMPTED)
    try:
        return [FileRequest.from_dict(row.request_payload) for row in failed]
    except Exception:
        return None


def plan_requests(data_source, collection, earlier=None):
    """The requests a run fetches: the earlier run's failed ones when this is its
    retry, else whatever the source generates now (#480)."""
    planned = plan_from_earlier_run(earlier, collection)
    if planned is None:
        planned = data_source.generate_requests_for_collection(collection)
    return planned


class Loader:
    """
    Orchestrates data loading by combining DataSource and FetchStrategy.

    Usage:
        loader = Loader(
            data_source=ECMWFAIFSDataSource(config),
            collection=my_collection,
        )

        result = loader.run()
    """

    def __init__(
        self,
        data_source,  # DataSource protocol
        collection,  # GeoRiva collection model
        *,
        data_feed=None,
        on_planned: Callable[[int], None] | None = None,  # Told how many files the run means to fetch
        on_file_fetched: Callable | None = None,  # Callback after each file
        loader_job=None,  # LoaderJob this run runs in, if any
        resumed_from=None,  # FetchRun this run retries; its failed requests are the plan
        clock: Callable[[], float] = time.monotonic,  # Seam for the run time limit
        sleep: Callable[[float], None] = time.sleep,  # Seam for pacing and rate-limit waits
    ):
        self.data_source = data_source
        self.fetch_strategy = self.data_source.fetch_strategy()
        self.collection = collection
        self.on_planned = on_planned
        self.on_file_fetched = on_file_fetched
        self.data_feed = data_feed
        self.resumed_from = resumed_from
        self.loader_job = loader_job
        self.clock = clock
        self.sleep = sleep

        self.logger = logging.getLogger(f"georiva.loader.{data_source.name.replace(' ', '_').lower()}")
        self._temp_dir: str | None = None

    @property
    def _bucket(self):
        """Where fetched files land: the sources bucket, ingested to published."""
        return storage.bucket(BucketType.SOURCES)

    # =========================================================================
    # Main Run Method
    # =========================================================================

    @staticmethod
    def _request_payload(request):
        """JSON-safe request dict for FetchedFile.request_payload, or None if
        the source's request can't be serialized — a null payload disables
        per-file retry for that record instead of failing the run."""
        try:
            payload = request.to_dict()
        except Exception:
            return None
        return payload if isinstance(payload, dict) else None

    @staticmethod
    def _check_stop(fetch_result, consecutive_transient: int, threshold: int) -> int:
        """The consecutive-TRANSIENT count after this failed fetch, or raise
        RunStopped when the source has shown it cannot serve the run: on a
        SOURCE failure, or at `threshold` TRANSIENT failures in a row (#478)."""
        scope = fetch_result.failure_scope or FailureScope.TRANSIENT
        if scope == FailureScope.SOURCE:
            raise RunStopped(f"source unavailable — {fetch_result.error}")
        if scope != FailureScope.TRANSIENT:
            return 0
        consecutive_transient += 1
        if consecutive_transient >= threshold:
            raise RunStopped(f"{consecutive_transient} consecutive transient failures — {fetch_result.error}")
        return consecutive_transient

    def _one_request_per_path(self, requests) -> list:
        """The source's requests with any that would store to an already-planned
        path dropped. Two requests for one path would overwrite each other in
        storage anyway, and a run holds one FetchedFile per path (#474); keeping
        the first turns a source's slip into a warning instead of a failed run."""
        unique, seen = [], set()
        for request in requests:
            path = self._get_storage_path(request)
            if path in seen:
                self.logger.warning(f"Dropping duplicate request for {path} ({request.filename})")
                continue
            seen.add(path)
            unique.append(request)
        return unique

    def _create_plan_rows(self, fetch_run, requests):
        """One PENDING FetchedFile per request, in request order, in one insert.
        Returned in the same order as `requests`."""
        from georiva.sources.models import FetchedFile

        return FetchedFile.objects.bulk_create(
            [
                FetchedFile(
                    fetch_run=fetch_run,
                    file_path=self._get_storage_path(request),
                    request_payload=self._request_payload(request),
                )
                for request in requests
            ]
        )

    def check_new_files(self) -> list[CandidateFile]:
        """
        Read-only dry run (PRD #217): ask the source what it would fetch for
        this collection and classify each candidate against storage. Persists
        nothing — no FetchRun/FetchedFile, no counters — and never connects
        the fetch strategy.
        """
        requests = self.data_source.generate_requests_for_collection(self.collection)
        return [
            CandidateFile(
                filename=request.filename,
                storage_path=self._get_storage_path(request),
                exists=self._already_exists(request),
            )
            for request in requests
        ]

    def fetch_one(self, request) -> FetchResult:
        """
        Fetch and store a single file, unconditionally (no skip-existing
        shortcut) — the execution primitive behind per-file retry (PRD #217).
        Owns strategy connect/disconnect and temp cleanup; records nothing.
        """
        self.fetch_strategy.connect()
        try:
            return self._fetch_and_store(request)
        finally:
            try:
                self.fetch_strategy.disconnect()
            except Exception:
                self.logger.debug("Fetch strategy disconnect failed", exc_info=True)
            self._cleanup_temp()

    def record_not_attempted(self, reason: str) -> LoaderRunResult:
        """
        End this collection's run before it starts: a FetchRun FAILED at once
        with `reason`, and no plan rows. Nothing is asked of the source, not even
        the plan, which may itself call it — the feed short-circuit after a
        sibling collection's run found the source unavailable (#478).
        """
        return record_not_attempted(
            LoaderRunResult(),
            reason,
            data_feed=self.data_feed,
            collection=self.collection,
            resumed_from=self.resumed_from,
            logger=self.logger,
        )

    def run(
        self,
        *,
        dry_run: bool = False,
        max_files: int | None = None,
        skip_existing: bool = True,
    ) -> LoaderRunResult:
        """
        Execute a loader run.

        Args:o
            dry_run: If True, generate requests but don't fetch
            max_files: Maximum files to fetch (useful for testing)
            skip_existing: Skip files already in storage (default: True)

        Returns:
            LoaderRunResult with statistics and details
        """
        plan_walk = _PlanWalk(LoaderRunResult())
        result = run_tracked(
            lambda fetch_run: self._walk_plan(
                fetch_run, plan_walk, dry_run=dry_run, max_files=max_files, skip_existing=skip_existing
            ),
            result=plan_walk.result,
            data_feed=self.data_feed,
            collection=self.collection,
            resumed_from=self.resumed_from,
            loader_job=self.loader_job,
            settle=lambda fetch_run, stop_reason: self._settle_plan(fetch_run, plan_walk, stop_reason),
            logger=self.logger,
        )
        self.logger.info(result.summary())
        return result

    def _walk_plan(self, fetch_run, walk: _PlanWalk, *, dry_run: bool, max_files: int | None, skip_existing: bool):
        """The file loop: plan the run, persist the plan, then fetch each
        request the run does not already hold. Runs inside `fetch_run`, whose
        lifecycle is the spine's; raises RunStopped when the source cannot
        serve it (#478), and JobCancelled once an operator cancelled it,
        asked between files whether or not anything is being fetched."""
        from georiva.sources.models import FetchedFile

        result = walk.result
        consecutive_transient = 0
        breaker_threshold = settings.GEORIVA_FETCH_CIRCUIT_BREAKER_THRESHOLD
        run_max_seconds = settings.GEORIVA_FETCH_RUN_MAX_SECONDS
        run_started = self.clock()

        self.logger.info(f"Starting loader run for {self.collection.name}")
        progress = result.progress
        progress.expect(PLANNING, FETCHING)
        progress.phase(PLANNING)

        def counted():
            progress.count("fetched", result.files_fetched)
            progress.count("skipped", result.files_skipped)
            progress.count("failed", result.files_failed)
            if result.files_not_published:
                progress.count("not published yet", result.files_not_published)

        # Connect and generate requests from the data source. Either failing
        # means the source cannot serve this run (a plugin's run detection
        # failing on DNS, say), not that there was nothing to fetch. A plan
        # written as a generator asks the source only as it is read: read it here.
        try:
            self.fetch_strategy.connect()
            self.logger.debug("Fetch strategy connected")
            generated = list(plan_requests(self.data_source, self.collection, self.resumed_from))
        except Exception as e:
            self.logger.exception(f"Could not plan the run: {e}")
            raise RunStopped(f"{type(e).__name__}: {e}") from e
        requests = self._one_request_per_path(generated)
        result.files_requested = len(requests)

        # Persist the request count up front — the finish-time summary never
        # comes if the worker dies, and the run page should be able to say
        # "7 of 320" for a run that is live or was interrupted.
        if fetch_run:
            fetch_run.files_requested = len(requests)
            fetch_run.save(update_fields=["files_requested"])
        if self.on_planned:
            self.on_planned(len(requests))

        if not requests:
            self.logger.warning("No file requests generated")
            result.stop_if_cancelled()
            progress.phase(FETCHING, total=0)
            return

        # Extract run time from first request (for forecasts)
        if requests[0].reference_time:
            result.run_time = requests[0].reference_time
            self.logger.info(f"Processing forecast run: {result.run_time.isoformat()}")

        self.logger.info(f"Generated {len(requests)} file requests")

        if dry_run:
            self.logger.info("Dry run - skipping fetch")
            for req in requests:
                self.logger.debug(f"  Would fetch: {req.filename}")
            return

        # Persist the whole plan before anything is fetched: one PENDING row
        # per request, in request order, so the run page can show what is
        # left and a run that stops still says which requests it meant (#474).
        rows = self._create_plan_rows(fetch_run, requests) if fetch_run else [None] * len(requests)

        # Filter already-fetched files; copy from another collection if available
        to_fetch = []
        considered = 0
        for request, ff in zip(requests, rows, strict=True):
            result.stop_if_cancelled()
            considered += 1
            storage_path = self._get_storage_path(request)

            if skip_existing and self._already_exists(request):
                result.files_skipped += 1
                self.logger.debug(f"Skipping (exists): {request.filename}")
                if ff:
                    ff.mark_skipped(reason="already exists")
                continue

            if skip_existing:
                existing_path = self._find_existing_catalog_path(request)
                if existing_path:
                    dest_path = storage_path
                    # The record is FETCHING *before* the object lands: the copy raises
                    # a Bucket notification, and the consumer finds this file's chain by
                    # looking up its FetchedFile. A record written afterwards can lose
                    # that race and leave the ingestion without its fetch.
                    if ff:
                        walk.in_flight = ff  # before it is Fetching: the worker may be stopped in between
                        ff.mark_fetching()
                    try:
                        self._bucket.copy(existing_path, dest_path)
                        self._take_up_again(dest_path)
                        # Counted only once its row says so: a row that cannot be
                        # marked goes to the re-download, which counts it there.
                        if ff:
                            ff.mark_stored(bytes_transferred=0)
                        result.files_fetched += 1
                        result.stored_paths.append(dest_path)
                        self.logger.info(f"Copied (no re-download): {existing_path} → {dest_path}")
                    except Exception as e:
                        self.logger.warning(f"Copy failed, will re-download: {e}")
                        # The re-download below walks this same row again; until it
                        # does, the row waits as the others do.
                        if ff:
                            FetchedFile.objects.filter(pk=ff.pk).update(status=FetchedFile.Status.PENDING)
                        to_fetch.append((request, ff))
                    walk.in_flight = None
                    continue

            to_fetch.append((request, ff))

            if max_files and len(to_fetch) >= max_files:
                self.logger.info(f"Reached max_files limit ({max_files})")
                break

        if fetch_run and considered < len(requests):
            # max_files cut the plan short: drop the rows the run will never
            # reach, so requested = fetched + skipped + failed still holds.
            FetchedFile.objects.filter(pk__in=[ff.pk for ff in rows[considered:]]).delete()
            result.files_requested = considered
            fetch_run.files_requested = considered
            fetch_run.save(update_fields=["files_requested"])

        self.logger.info(f"{len(to_fetch)} to fetch, {result.files_skipped} skipped")

        # Every request of the plan is a step of the stage: those already
        # skipped or copied above are behind it before the first fetch.
        progress.phase(FETCHING, total=result.files_requested)
        progress.advance(result.files_requested - len(to_fetch))
        counted()
        result.stop_if_cancelled()

        # Fetch files
        for i, (request, ff) in enumerate(to_fetch, 1):
            # Checked between files only: a file in progress has its own limit.
            # Reaching it is not a failure: a long backfill is fetched over several
            # runs, each ending here and leaving the rest to its retry.
            if self.clock() - run_started >= run_max_seconds:
                self._cut_at_time_limit(fetch_run, result, to_fetch[i - 1 :], run_max_seconds)
                break

            self.logger.info(f"[{i}/{len(to_fetch)}] Fetching {request.filename}")

            if ff:
                walk.in_flight = ff  # before it is Fetching: the worker may be stopped in between
                ff.mark_fetching()

            if i > 1:
                self._pace()
            fetch_result = self._fetch_patiently(request, result)
            result.fetch_results.append(fetch_result)
            cancelled = False

            if fetch_result.success:
                # Mark the row first: if that raises, settling fails it as
                # interrupted, and it must not also be counted as fetched.
                if ff:
                    ff.mark_stored(bytes_transferred=fetch_result.bytes_transferred or 0)
                walk.in_flight = None
                result.files_fetched += 1
                result.bytes_transferred += fetch_result.bytes_transferred
                result.stored_paths.append(self._get_storage_path(request))

                # Callback
                if self.on_file_fetched:
                    try:
                        self.on_file_fetched(request, fetch_result)
                    except JobCancelled:
                        # The callback reports the job's progress, which is where a cancel
                        # is heard first. This file is in: it is counted, then the run stops.
                        cancelled = True
                    except Exception as e:
                        self.logger.warning(f"on_file_fetched callback error: {e}")
                consecutive_transient = 0

            elif fetch_result.status == "queued":
                result.files_queued += 1
            elif waiting := self._not_published(request, fetch_result):
                # Not out upstream yet: nothing went wrong, so nothing is failed,
                # retried or counted against the feed; the next run plans it again.
                result.files_not_published += 1
                result.not_published_due.append(waiting.due_by)
                if ff:
                    ff.mark_not_published(reason=waiting.describe())
                walk.in_flight = None
            else:
                result.files_failed += 1
                if fetch_result.retry_after:
                    result.retry_after = max(result.retry_after or 0, fetch_result.retry_after)
                if fetch_result.error:
                    result.add_error(f"{request.filename}: {fetch_result.error}")
                if ff:
                    ff.mark_failed(error=fetch_result.error or "", scope=fetch_result.failure_scope)
                # Settled before the check: a stop must not fail this row twice.
                walk.in_flight = None
                consecutive_transient = self._check_stop(fetch_result, consecutive_transient, breaker_threshold)
            walk.in_flight = None
            progress.advance(label=request.filename)
            counted()
            if cancelled:
                raise JobCancelled
            result.stop_if_cancelled()

    def _not_published(self, request, fetch_result) -> NotPublished | None:
        """The source's word that a failed fetch is only not published yet, or None.

        Only a failure about this one file can be: a source refusing us, or a
        transfer that broke, is never the upstream not having it. A hook that
        raises, or answers something else, leaves the failure a failure."""
        if fetch_result.failure_scope != FailureScope.FILE:
            return None
        try:
            answer = self.data_source.not_published(request, fetch_result)
        except Exception:
            self.logger.exception(f"Source's not_published check failed for {request.filename}")
            return None
        return answer if isinstance(answer, NotPublished) else None

    def _pace(self):
        """Wait the source's interval between two fetches, if it has one."""
        interval = getattr(self.data_source, "request_interval", 0) or 0
        if isinstance(interval, int | float) and interval > 0:
            self.sleep(interval)

    def _fetch_patiently(self, request, result):
        """Fetch and store `request`; when the source says it is asked too often,
        wait as it asks (within the cap) and ask again, a few times, before the
        refusal goes to the run as a failure."""
        fetch_result = self._fetch_and_store(request)
        for _ in range(settings.GEORIVA_FETCH_RATE_LIMIT_WAITS):
            if fetch_result.success or not fetch_result.rate_limited:
                break
            wait = min(
                fetch_result.retry_after or settings.GEORIVA_FETCH_RATE_LIMIT_DEFAULT_WAIT_SECONDS,
                settings.GEORIVA_FETCH_RATE_LIMIT_MAX_WAIT_SECONDS,
            )
            self.logger.warning(f"Rate limited on {request.filename}: waiting {wait:g}s before asking again")
            self.sleep(wait)
            result.stop_if_cancelled()
            fetch_result = self._fetch_and_store(request)
        return fetch_result

    def _cut_at_time_limit(self, fetch_run, result, unreached, run_max_seconds):
        """End the plan before `unreached`. Their rows are failed as not attempted, so the
        run completes and its retry fetches them: a source that plans only what is latest
        would never ask for them again (#1076)."""
        from georiva.sources.models import FetchedFile

        limit, count = _format_duration(run_max_seconds), len(unreached)
        result.cut_note = (
            f"Reached the run time limit ({limit}): {count} file{'s' if count != 1 else ''} left for the next run"
        )
        self.logger.info(result.cut_note)
        if fetch_run:
            result.files_failed += FetchedFile.objects.filter(pk__in=[ff.pk for _, ff in unreached]).update(
                status=FetchedFile.Status.FAILED,
                error=not_attempted(f"reached its time limit of {limit}"),
                failure_scope=FailureScope.NOT_ATTEMPTED,
                completed_at=timezone.now(),
            )

    def _settle_plan(self, fetch_run, walk: _PlanWalk, stop_reason: str | None):
        """Let go of the source and leave no plan row unsettled, once the walk
        has ended however it ended."""
        from georiva.sources.models import FetchedFile

        result = walk.result
        try:
            self.fetch_strategy.disconnect()
        except Exception as e:
            self.logger.warning(f"Error disconnecting: {e}")

        self._cleanup_temp()

        if fetch_run:
            # No row stays Waiting once its run has ended, nor Fetching under a
            # run that stopped: a request the run never reached, or was in the
            # middle of, is a failure, and retryable like any other.
            reason = stop_reason or "the run ended"
            if walk.in_flight:
                walk.in_flight.mark_failed(
                    error=cut_off(reason),
                    scope=FailureScope.TRANSIENT,
                )
                result.files_failed += 1
            result.files_failed += fetch_run.fetched_files.filter(status=FetchedFile.Status.PENDING).update(
                status=FetchedFile.Status.FAILED,
                error=not_attempted(reason),
                failure_scope=FailureScope.NOT_ATTEMPTED,
                completed_at=timezone.now(),
            )

    # =========================================================================
    # File Operations
    # =========================================================================

    def _already_exists(self, request) -> bool:
        """Whether storage already holds the file for this collection.

        One whose ingestion was given up does not count, now and then: its source is asked
        again, less and less often (``FileIngestion.may_be_fetched_again``).
        """
        from georiva.ingestion.models import FileIngestion

        storage_path = self._get_storage_path(request)
        if not self._bucket.exists(storage_path):
            return False
        given_up = FileIngestion.given_up(BucketType.SOURCES, storage_path)
        return given_up is None or not given_up.may_be_fetched_again()

    def _find_existing_catalog_path(self, request) -> str | None:
        """
        Return the storage path of this file if it was already downloaded
        for another collection in the same DataFeed.

        The same name is not enough: a source may choose a file's content per
        collection, so the sibling's must have been fetched by a request for the
        same content (`_holds_what_is_asked_for`).
        """
        return next(
            (path for path in self._siblings_files_named_as(request) if self._holds_what_is_asked_for(path, request)),
            None,
        )

    def _holds_what_is_asked_for(self, path: str, request) -> bool:
        """Whether the file at `path` is what fetching `request` would store.

        Told by the request that fetched it, on its FetchedFile. A file with none (put
        there by hand, or its run deleted), or whose last fetch did not end well, is of
        unknown content, and is not used.
        """
        from georiva.sources.models import FetchedFile

        # A row that was only planned, or skipped as held already, was never started.
        last_fetch = (
            FetchedFile.objects.filter(file_path=path, started_at__isnull=False).order_by("-started_at", "-pk").first()
        )
        if last_fetch is None or last_fetch.status != FetchedFile.Status.STORED:
            return False
        wanted = self._content_asked_for(self._request_payload(request))
        return wanted is not None and wanted == self._content_asked_for(last_fetch.request_payload)

    def _content_asked_for(self, payload: dict | None):
        """What of a stored request decides the bytes it is stored as, or None if that
        cannot be told: the file's address where the strategy fetches it whole and the
        source stores it as it came, else the request entire."""
        if not payload:
            return None
        strategy = type(self.fetch_strategy)
        hook = "post_process_fetched_file"
        stored_as_fetched = getattr(type(self.data_source), hook, None) is getattr(BaseDataSource, hook)
        if stored_as_fetched and issubclass(strategy, BaseFetchStrategy) and (param := strategy.shared_file_param()):
            return (payload.get("params") or {}).get(param)
        try:
            # As the database gives it back: a tuple is a list there.
            return json.loads(json.dumps(payload))
        except (TypeError, ValueError):
            return None

    def _siblings_files_named_as(self, request) -> Iterator[str]:
        """
        The files of this name that sibling collections hold.

        Found only while the sibling's copy is still in the sources bucket: a
        feed tick lets extraction run between its collections (ADR 0068), and an
        ingested source file is deleted.

        Strategy:
        1. FileIngestion query (fast, no storage I/O) — only PENDING/PROCESSING
           because COMPLETED means the source file was already deleted by
           SourceFileManager.settle().
        2. Direct storage check on sibling collection paths — catches the case
           where the file exists in MinIO but has no FileIngestion entry
           (dropped event, manual upload, consumer restart, etc.). One whose
           ingestion was given up is left: a copy would be as broken.
        """
        from georiva.core.storage.filename import build_filename
        from georiva.ingestion.models import FileIngestion

        filename = build_filename(
            original_filename=request.filename,
            reference_time=request.reference_time,
        )
        catalog_prefix = self.collection.catalog.storage_prefix
        collection_slug = self.collection.slug

        # ── 1. FileIngestion check ─────────────────────────────────────────────
        yield from (
            FileIngestion.objects.filter(
                bucket=BucketType.SOURCES,
                file_path__startswith=f"{catalog_prefix}/",
                file_path__endswith=f"/{filename}",
                status__in=[
                    FileIngestion.Status.PENDING,
                    FileIngestion.Status.PROCESSING,
                ],
            )
            .exclude(file_path__contains=f"/{collection_slug}/")
            .order_by("pk")
            .values_list("file_path", flat=True)
        )

        # ── 2. Direct storage check on sibling collections ────────────────────
        # Handles files that exist in MinIO but have no FileIngestion entry
        # (dropped event, manual upload, consumer restart, etc.).
        if self.data_feed:
            for link in self.data_feed.collection_links.select_related("collection__catalog__organisation").exclude(
                collection=self.collection
            ):
                sibling = link.collection
                candidate = f"{sibling.catalog.storage_prefix}/{sibling.slug}/{filename}"
                if self._bucket.exists(candidate) and not FileIngestion.given_up(BucketType.SOURCES, candidate):
                    yield candidate

    def _fetch_and_store(self, request):
        """Fetch a file and store it."""

        start_time = time.time()
        temp_path = self._get_temp_path(request.filename)

        try:
            # Fetch to temp location
            fetch_result = self.fetch_strategy.fetch(request, temp_path)

            # Handle async/queued results
            if fetch_result.status == "queued":
                self.logger.info(f"Request queued: {request.filename}")
                return fetch_result

            if not fetch_result.success:
                return fetch_result

            # Validate downloaded file
            if not self._validate_file(temp_path, request):
                return fetch_result.fail("File validation failed", FailureScope.FILE)

            # post process file
            processed_path, new_filename = self.data_source.post_process_fetched_file(request, temp_path)
            filename_to_store = new_filename or request.filename
            request.filename = filename_to_store

            storage_path = self._get_storage_path(request)

            # Store in permanent location. Our side refusing the file fails every
            # file after it too, so it is the source's scope, not this file's.
            try:
                self._store_file(processed_path, storage_path)
            except Exception as e:
                self.logger.exception(f"Failed to store {storage_path}")
                return fetch_result.fail(f"Storage write failed: {e}", FailureScope.SOURCE)

            self._take_up_again(storage_path, processed_path)
            self.logger.debug(f"Stored: {storage_path}")

            fetch_result.duration_seconds = time.time() - start_time

        except Exception as e:
            self.logger.exception(f"Failed to fetch {request.filename}")
            fetch_result = FetchResult(
                request=request,
                success=False,
                error=str(e),
                status="failed",
            )

        finally:
            # Clean up temp file
            if temp_path.exists():
                try:
                    temp_path.unlink()
                except Exception:
                    pass

        return fetch_result

    def _validate_file(self, local_path: Path, request) -> bool:
        """Validate downloaded file."""
        if not local_path.exists():
            self.logger.error(f"File does not exist: {local_path}")
            return False

        size = local_path.stat().st_size

        # Check minimum size (files should be at least a few KB)
        if size < 1000:
            self.logger.error(f"File too small ({size} bytes): {local_path}")
            return False

        # Check expected size if provided
        if request.expected_size and abs(size - request.expected_size) > 100:
            self.logger.warning(f"Size mismatch: expected {request.expected_size}, got {size}")
            # Don't fail on size mismatch, just warn

        return True

    # =========================================================================
    # Storage Operations
    # =========================================================================
    def _get_storage_path(self, request) -> str:
        """
        Build storage path in georiva-sources bucket.

        Path: {org}/{catalog}/{collection}/{filename}

        If request has reference_time, filename gets GR-- prefix.

        The org segment comes from the DataFeed's catalog chain
        (collection → catalog → organisation), never from anything a source
        plugin or a remote server hands us: a crafted filename must not be able
        to land one institution's data under another's prefix.
        """
        from georiva.core.storage.filename import build_filename

        filename = build_filename(
            original_filename=request.filename,
            reference_time=request.reference_time,
        )

        # request.reference_time exists  → GR--20250115T0600--gfs_025.grib2
        # request.reference_time is None → sentinel2_ndvi.tif

        return f"{self.collection.catalog.storage_prefix}/{self.collection.slug}/{filename}"

    def _store_file(self, local_path: Path, storage_path: str):
        """Store file in the sources bucket, over the one that is there."""
        if not self._bucket.is_s3:
            # A local save next to a file of the same name stores the new one under another.
            self._bucket.delete(storage_path)
        with open(local_path, "rb") as f:
            self._bucket.save(storage_path, f)

    def _take_up_again(self, storage_path: str, local_copy: Path | None = None):
        """Decide what becomes of a file ingested, or failed, before and now stored again.

        The consumer decides the same from the Bucket notification. Here too, so that it is
        settled before the file counts as stored: a run fetched again would otherwise be
        closed as this fetch ends, on what it held before (ADR 0026). Never fails the fetch.
        """
        from georiva.ingestion.rewrites import take_up_fetched_again

        try:
            take_up_fetched_again(storage_path, just_written=True, local_copy=local_copy)
        except Exception:
            self.logger.exception(f"Left for the consumer to compare with what was ingested: {storage_path}")

    # =========================================================================
    # Temp Directory Management
    # =========================================================================

    def _get_temp_path(self, filename: str) -> Path:
        """Get a temporary file path."""
        if self._temp_dir is None:
            self._temp_dir = tempfile.mkdtemp(prefix="georiva_loader_", dir=settings.GEORIVA_TEMP_DIR)
        return Path(self._temp_dir) / filename

    def _cleanup_temp(self):
        """Clean up temporary directory."""
        if self._temp_dir and Path(self._temp_dir).exists():
            try:
                shutil.rmtree(self._temp_dir)
            except Exception as e:
                self.logger.warning(f"Failed to clean temp dir: {e}")
            self._temp_dir = None

    # =========================================================================
    # Context Manager Support
    # =========================================================================

    def __enter__(self):
        self.fetch_strategy.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.fetch_strategy.disconnect()
        self._cleanup_temp()
        return False
