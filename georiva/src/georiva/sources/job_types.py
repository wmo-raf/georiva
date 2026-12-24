"""
GeoRiva LoaderJobType — wraps Loader.run() so every data-source fetch is
tracked as a task-ferry Job with real-time per-file progress.

If collection_id is provided, only that collection is run.
If collection_id is None, all collections linked to the DataFeed are run
in sequence (enabling the cross-collection copy dedup in the Loader).
"""

import logging

from task_ferry.exceptions import JobCancelled
from task_ferry.models import JOB_CANCELLED
from task_ferry.registry import JobType

logger = logging.getLogger(__name__)


class LoaderJobType(JobType):
    type = "data_source_load"
    max_count = 5

    @property
    def model_class(self):
        from georiva.ingestion.models import LoaderJob

        return LoaderJob

    def prepare_values(self, values: dict, user) -> dict:
        if not values.get("data_feed_id"):
            raise ValueError("'data_feed_id' is required.")
        return {
            "data_feed_id": values["data_feed_id"],
            "collection_id": values.get("collection_id"),
            "resume_of_run_id": values.get("resume_of_run_id"),
        }

    @staticmethod
    def _is_cancelled(job) -> bool:
        """Asked of the row rather than the cached state, which a progress update can overwrite."""
        return type(job).objects.filter(pk=job.pk, state=JOB_CANCELLED).exists()

    def run(self, job, progress) -> None:
        """Fetch, and end the job cancelled if it was cancelled, whatever went wrong or
        right after that: the collection under way stops at its next file, those
        after it are not started, and what was stored is ingested.

        A worker told to stop ends the job failed on its way out: its message is not brought
        back, and until it ended it would count against its user's quota and hold up the retry
        of the run it was to retry (ADR 0071)."""
        try:
            self._fetch_collections(job, progress)
        except JobCancelled:
            raise
        except Exception as exc:
            if self._is_cancelled(job):
                raise JobCancelled from exc
            raise
        except BaseException:
            self._end_stopped(job)
            raise
        if self._is_cancelled(job):
            raise JobCancelled

    def _end_stopped(self, job) -> None:
        from .acquisition_recovery import fail_interrupted_job

        try:
            if not self._is_cancelled(job):
                fail_interrupted_job(job)
        except Exception:
            logger.exception("LoaderJob %d: could not be ended as its worker stopped — left for the sweep", job.id)

    def _fetch_collections(self, job, progress) -> None:
        """
        Execute Loader runs for one or all collections in the DataFeed.

        Progress budget (100 points) is split evenly across collections.
        A collection's slice moves one step per file fetched, once its run has planned.
        """
        from georiva.core.models import Collection

        from .models import DataFeed

        progress.increment(5, state="Loading data feed…")

        try:
            data_feed = DataFeed.objects.get(pk=job.data_feed_id)
        except DataFeed.DoesNotExist:
            raise ValueError(f"DataFeed {job.data_feed_id} not found.") from None

        job.data_feed = data_feed
        job.save(update_fields=["data_feed"])

        if job.collection_id:
            try:
                collections = [Collection.objects.get(pk=job.collection_id)]
            except Collection.DoesNotExist:
                raise ValueError(f"Collection {job.collection_id} not found.") from None
        elif job.resume_of_run is not None:
            # Removed since the retry was queued. No collection means every collection to
            # any other job, but a retry is only ever of its run's own.
            job.resume_of_run.drop_retry()
            progress.increment(95, state="The collection to retry was removed")
            return
        else:
            collections = [link.collection for link in data_feed.collection_links.select_related("collection__catalog")]

        if not collections:
            progress.increment(95, state="No collections linked to this feed")
            return

        per_col_budget = 95 // len(collections)

        for i, collection in enumerate(collections, 1):
            self._fetch_collection(
                job, progress, data_feed, collection, place=f"{i}/{len(collections)}", budget=per_col_budget
            )

    def _fetch_collection(self, job, progress, data_feed, collection, *, place, budget) -> None:
        """One collection's run, moving the job's progress by `budget` points; `place` is
        which of the job's collections it is, "2/3"."""
        from .loader import Loader

        col_label = collection.name
        prefix = f"[{place}] {col_label}"

        job.collection = collection
        job.save(update_fields=["collection"])

        progress.increment(0, state=f"{prefix} — planning…")

        data_source = data_feed.get_data_source(collection=collection)
        if self._is_cancelled(job):
            raise JobCancelled

        # This collection's share of the bar: a step a file, once the run knows how many.
        stage = None

        def on_planned(count):
            nonlocal stage
            job.files_total += count
            job.save(update_fields=["files_total"])
            logger.info("LoaderJob %d (%s): %d files to fetch", job.id, col_label, count)
            stage = progress.create_child(represents=budget, total=max(count, 1))

        def on_file_fetched(request, fetch_result):
            job.files_fetched += 1
            job.bytes_transferred += fetch_result.bytes_transferred or 0
            job.save(update_fields=["files_fetched", "bytes_transferred"])
            stage.increment(state=f"[{col_label}] {request.filename}")

        # The run plans, and only the run: planning may ask the source, and when that
        # fails it is the run that stops and is due a retry (ADR 0031 §4, §7).
        loader = Loader(
            data_source=data_source,
            collection=collection,
            data_feed=data_feed,
            on_planned=on_planned,
            on_file_fetched=on_file_fetched,
            resumed_from=job.resume_of_run,
            loader_job=job,
        )
        # With nothing to fetch too: the run it records is what says a retry was made,
        # and without one the sweep would dispatch the retry again at every pass.
        result = loader.run()
        if stage is None:
            progress.increment(budget, state=f"{prefix} — could not be planned")
        elif not result.files_requested:
            stage.increment(state=f"{prefix} — no files to fetch")

        job.files_skipped += result.files_skipped
        job.files_failed += result.files_failed
        job.save(update_fields=["files_skipped", "files_failed"])

        logger.info(
            "LoaderJob %d (%s): %s",
            job.id,
            col_label,
            result.summary(),
        )

        if result.cancelled:
            raise JobCancelled

        if result.files_failed > 0 and result.files_fetched == 0:
            logger.error(
                "LoaderJob %d (%s): all fetches failed — %s",
                job.id,
                col_label,
                "; ".join(result.errors[:3]),
            )

    @staticmethod
    def _park_run_not_retried(job) -> None:
        """A retry that ends before it has a run would be dispatched again every
        sweep; park the run it was meant to retry instead."""
        earlier = job.resume_of_run
        if earlier is not None and not earlier.resumes.exists():
            earlier.park()

    def on_cancelled(self, job) -> None:
        self._park_run_not_retried(job)

    def on_error(self, job, exc: Exception) -> None:
        self._park_run_not_retried(job)
        logger.exception(
            "LoaderJob %d failed (data_feed=%s, collection=%s): %s",
            job.id,
            job.data_feed_id,
            job.collection_id,
            exc,
        )

    def before_delete(self, job) -> None:
        job.data_feed = None
        job.collection = None
        job.save(update_fields=["data_feed", "collection"])
