"""The tick that keeps a quiet build's heartbeat going (ADR 0054 §7, ADR 0055 §3).

A started claim not re-stamped for ``HEARTBEAT_TIMEOUT`` is taken for a dead
worker. What re-stamps it is the build's progress save
(:meth:`~.progress.BuildFacts._save`) — the heartbeat *is* that save, and
nothing else in a build writes to keep the lock alive.

A builder cannot always save in time from its own code, though: a build can
spend minutes inside one library call, and one that names no phases never saves
at all. So a thread beside the build runs that same save once the builder has
made none for ``HEARTBEAT_INTERVAL``. While the builder is saving on its own,
the tick writes nothing. The thread dies with the worker, so a dead build still
goes quiet.

The thread writes through its own database connection. It cannot see a row the
build has not committed, so a tick during a test (whose rows never commit)
updates nothing, and a record the build holds inside its own transaction is
skipped, not waited for. ``stop`` never waits for a tick in flight.
"""

import logging
import threading

from django.db import connection

logger = logging.getLogger(__name__)


class Heartbeat:
    """Saves one attempt's progress whenever its builder has gone quiet, until stopped."""

    def __init__(self, model, facts):
        self.model, self.facts = model, facts
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._run, name=f"heartbeat-{model.__name__}", daemon=True)

    @classmethod
    def start(cls, target, facts, kind=None) -> "Heartbeat | _NoHeartbeat":
        """Tick for ``facts`` if ``target`` is a build-disciplined record being built."""
        from .models import BuildAttemptLog, BuildDisciplinedModel

        if not isinstance(target, BuildDisciplinedModel) or (kind and kind != BuildAttemptLog.Kind.BUILD):
            return _NoHeartbeat()
        heartbeat = cls(type(target), facts)
        heartbeat._thread.start()
        return heartbeat

    def stop(self) -> None:
        self._stopped.set()

    def _run(self) -> None:
        interval = self.model.HEARTBEAT_INTERVAL
        try:
            while not self._stopped.wait(interval.total_seconds()):
                try:
                    self.facts.save_if_quiet(interval)
                except Exception:
                    # One missed beat is not a dead worker; the next may land.
                    logger.exception("%s: heartbeat failed", self.model.__name__)
                    connection.close()
        finally:
            connection.close()


class _NoHeartbeat:
    def stop(self) -> None:
        pass
