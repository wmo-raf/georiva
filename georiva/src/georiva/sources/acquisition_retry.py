"""
Per-file re-fetch (PRD #217, issue #225).

A failed FetchedFile is retried in place: the stored request is rebuilt,
the file re-fetched with no skip-existing shortcut, the SAME record walks
pending → fetching → stored/failed again, and the parent FetchRun's
counters are recomputed from its children so the run reflects current
truth. The collection is the run's own, else the one the file's key names.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


class RetryNotPossible(Exception):
    """This FetchedFile cannot be re-fetched (e.g. no stored request)."""


def _collection_for(fetched_file, feed):
    """The collection a file was fetched for: its run's own, else the one its
    key names — ``{org}/{catalog}/{collection}/{filename}`` — for a run that
    predates the FK or whose collection has since been deleted."""
    from georiva.core.models import Collection

    run = fetched_file.fetch_run
    if run.collection_id is not None:
        return run.collection

    parts = fetched_file.file_path.split("/")
    if len(parts) < 4:
        raise RetryNotPossible(f"file path '{fetched_file.file_path}' has no collection segment")
    try:
        return Collection.objects.get(catalog=feed.catalog, slug=parts[2])
    except Collection.DoesNotExist:
        raise RetryNotPossible(f"collection '{parts[2]}' of '{fetched_file.file_path}' no longer exists") from None


def retry_fetch(fetched_file):
    """Re-fetch one FetchedFile in place and recompute its run's counters."""
    from georiva.sources.fetch.base import FailureScope, FetchResult, FileRequest

    if not fetched_file.request_payload:
        raise RetryNotPossible("no stored request on this record")

    run = fetched_file.fetch_run
    feed = run.data_feed
    request = FileRequest.from_dict(fetched_file.request_payload)
    loader = feed.get_loader(_collection_for(fetched_file, feed))

    # Reset the stale outcome so the record walks the state machine again.
    fetched_file.error = ""
    fetched_file.skip_reason = ""
    fetched_file.failure_scope = None
    fetched_file.completed_at = None
    fetched_file.save(update_fields=["error", "skip_reason", "failure_scope", "completed_at"])
    fetched_file.mark_fetching()

    try:
        result = loader.fetch_one(request)
    except Exception as exc:
        # The source could not be connected to. The row is Fetching, which nothing else
        # settles: left so, it is offered no Retry and no run plans it again (#1076).
        logger.exception("FetchedFile %s: could not be fetched again", fetched_file.pk)
        result = FetchResult(request=request).fail(f"{type(exc).__name__}: {exc}", FailureScope.SOURCE)
    if result.success:
        fetched_file.mark_stored(bytes_transferred=result.bytes_transferred or 0)
    else:
        fetched_file.mark_failed(error=result.error or "fetch failed", scope=result.failure_scope)

    run.recompute_counters()
    return fetched_file
