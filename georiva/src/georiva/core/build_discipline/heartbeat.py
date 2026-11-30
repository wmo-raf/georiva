"""The tick that keeps a build naming no phases alive (ADR 0054 §7, ADR 0055 §3).

A started claim not re-stamped for ``HEARTBEAT_TIMEOUT`` is taken for a dead
worker. What re-stamps it is the build's progress save
(:meth:`~.progress.BuildFacts._save`) — the heartbeat *is* that save. A build
that names phases is kept alive by its own saves alone: one that stops saving
for the abandonment window has stopped, whatever its thread is doing, and is
abandoned (ADR 0055 §3). So its builder saves often enough — a phase change, an
advance per item.

A builder that never names a phase never saves, though, and was written before
any of this. For it alone a thread beside the build runs that same save once it
has gone ``HEARTBEAT_INTERVAL`` without one — the backward-compatible fallback.
The first tick that finds phases named stops the thread for good. The thread
dies with the worker, so a dead build still goes quiet.

The thread writes through its own database connection. It cannot see a row the
build has not committed, so a tick during a test (whose rows never commit)
updates nothing, and a record the build holds inside its own transaction is
skipped, not waited for. ``stop`` never waits for a tick in flight. A test
drives :meth:`Heartbeat.tick` itself, never the thread.
"""

import logging
import threading

from django.db import connection

logger = logging.getLogger(__name__)


class Heartbeat:
    """Saves a build naming no phases whenever it has gone quiet, until stopped."""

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

    @property
    def stopped(self) -> bool:
        return self._stopped.is_set()

    def stop(self) -> None:
        self._stopped.set()

    def tick(self) -> None:
        """One beat: save a build naming no phases that has gone quiet; stop for
        good once the builder names one, its saves being its heartbeat now."""
        if self.stopped:
            return
        if self.facts.names_phases:
            self.stop()
            return
        self.facts.save_if_quiet(self.model.HEARTBEAT_INTERVAL)

    def _run(self) -> None:
        try:
            while not self._stopped.wait(self.model.HEARTBEAT_INTERVAL.total_seconds()):
                try:
                    self.tick()
                except Exception:
                    # One missed beat is not a dead worker; the next may land.
                    logger.exception("%s: heartbeat failed", self.model.__name__)
                    connection.close()
        finally:
            connection.close()


class _NoHeartbeat:
    def stop(self) -> None:
        pass
