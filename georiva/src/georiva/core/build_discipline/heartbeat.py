"""The heartbeat a started build sends while it runs (ADR 0054).

A started claim not re-stamped for ``HEARTBEAT_TIMEOUT`` is taken for a dead
worker, so a build that is alive has to say so. It cannot do that from its own
code — a build spends minutes inside one library call — so the beat runs on a
thread of its own beside the build, and writes through that thread's own
database connection.

That connection is what keeps the beat honest about transactions. It cannot see
a row the build has not committed, so a beat during a test (whose rows never
commit) updates nothing, and a beat against a row the build has locked inside
its own transaction waits for that transaction rather than racing it. ``stop``
never waits for such a beat: it re-checks the claim when the row is released,
and the build it was beating for has settled it by then.
"""

import logging
import threading

from django.db import connection

logger = logging.getLogger(__name__)


class Heartbeat:
    """Re-stamps one record's lock under one claim until stopped."""

    def __init__(self, model, pk, claim: str):
        self.model, self.pk, self.claim = model, pk, claim
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._run, name=f"heartbeat-{model.__name__}-{pk}", daemon=True)

    @classmethod
    def start(cls, target, kind=None) -> "Heartbeat | _NoHeartbeat":
        """Beat for ``target`` if it is a build-disciplined record being built."""
        from .models import BuildAttemptLog, BuildDisciplinedModel

        if not isinstance(target, BuildDisciplinedModel) or (kind and kind != BuildAttemptLog.Kind.BUILD):
            return _NoHeartbeat()
        heartbeat = cls(type(target), target.pk, target.locked_by)
        heartbeat._thread.start()
        return heartbeat

    def stop(self) -> None:
        self._stopped.set()

    def _run(self) -> None:
        interval = self.model.HEARTBEAT_INTERVAL.total_seconds()
        try:
            while not self._stopped.wait(interval):
                try:
                    self.model.beat_lock(self.pk, self.claim)
                except Exception:
                    # One missed beat is not a dead worker; the next may land.
                    logger.exception("%s %s: heartbeat failed", self.model.__name__, self.pk)
                    connection.close()
        finally:
            connection.close()


class _NoHeartbeat:
    def stop(self) -> None:
        pass
