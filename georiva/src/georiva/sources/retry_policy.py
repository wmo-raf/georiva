"""
When a fetch run that ended with failures is retried (#480).

The backoff is measured from when the run finished and indexed by how many of its
lineage's retries it has used (`FetchRun.retries_used`, which starts again at a run
cut at its time limit); a `retry_after` hint from the source is a floor. Past the
cap a run is parked: nothing retries it.
"""

from __future__ import annotations

from datetime import timedelta

from django.conf import settings

BACKOFF_MINUTES = (5, 15, 45, 120)


def max_retries() -> int:
    return settings.GEORIVA_FETCH_RUN_MAX_RETRIES


def retry_delay(used: int, retry_after: float | None = None) -> timedelta | None:
    """How long after finishing a run that has used `used` retries is retried,
    or None when it has used them all."""
    if used >= max_retries():
        return None
    delay = timedelta(minutes=BACKOFF_MINUTES[min(used, len(BACKOFF_MINUTES) - 1)])
    if retry_after:
        delay = max(delay, timedelta(seconds=retry_after))
    return delay
