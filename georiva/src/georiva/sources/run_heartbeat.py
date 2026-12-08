"""The tick that says a `FetchRun` is still being run (ADR 0031 §9).

A thread beside the run's loop, in the worker process running it, re-stamps
the run's `heartbeat_at` every ``GEORIVA_FETCH_RUN_HEARTBEAT_SECONDS``. It
dies with that process — a reload, an OOM kill, a restart — so the stamps stop
exactly when nothing is running the run any more, and the stale-run sweep
declares it dead once they have been quiet for
``GEORIVA_FETCH_RUN_DEAD_AFTER_SECONDS``. A loop of its own cannot be the
heartbeat: a harvest saves nothing while it works, and one slow upstream call
would read as a dead worker.

A process that lives on while its loop hangs keeps beating; the sweep's age
limit, ``GEORIVA_FETCH_RUN_STALE_AFTER_HOURS``, is the backstop for that.

The thread writes through its own database connection, so a stamp commits at
once whatever the loop holds open. It cannot see a run the loop has not
committed, so a tick during a test updates nothing; a test drives
:meth:`RunHeartbeat.tick` itself, never the thread.
"""

from __future__ import annotations

import logging
import threading

from django.conf import settings
from django.db import connection
from django.utils import timezone

logger = logging.getLogger(__name__)


def heartbeat_seconds() -> int:
    return getattr(settings, "GEORIVA_FETCH_RUN_HEARTBEAT_SECONDS", 60)


def dead_after_seconds() -> int:
    return getattr(settings, "GEORIVA_FETCH_RUN_DEAD_AFTER_SECONDS", 300)


class RunHeartbeat:
    """Re-stamps one running `FetchRun` until stopped."""

    def __init__(self, run_id: int):
        self.run_id = run_id
        self.interval = heartbeat_seconds()
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._run, name=f"heartbeat-fetchrun-{run_id}", daemon=True)

    def start(self) -> RunHeartbeat:
        self._thread.start()
        return self

    def stop(self) -> None:
        """Stop beating. Never waits for a tick in flight."""
        self._stopped.set()

    def tick(self) -> None:
        """One beat: stamp the run, while it is still running."""
        from georiva.sources.models import FetchRun

        if self._stopped.is_set():
            return
        FetchRun.objects.filter(pk=self.run_id, status=FetchRun.Status.RUNNING).update(heartbeat_at=timezone.now())

    def _run(self) -> None:
        try:
            while not self._stopped.wait(self.interval):
                try:
                    self.tick()
                except Exception:
                    # One missed beat is not a dead worker; the next may land.
                    logger.exception("FetchRun %s: heartbeat failed", self.run_id)
                    connection.close()
        finally:
            connection.close()
