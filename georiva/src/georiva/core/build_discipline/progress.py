"""How far a build has got: its phases, saved where somebody watching can see them.

The facts object ``build_attempt`` yields is still the dict of column values the
attempt is completed with, and gains the phase API (ADR 0055 §2): a builder
starts a phase, optionally with a total, and advances it, optionally with a
label. The builder names the phases; nothing here knows what they mean.

The phases are held *beside* the dict, never in it: the dict's keys are splatted
into the log model's columns when the attempt completes, and a phase list is not
a column the subclass declares.

Two rules decide when progress reaches the row (ADR 0055 §3, §4):

- **a phase change is saved straight away; within a phase, at most every
  ``SAVE_INTERVAL``**, so a builder may advance per step without a write per
  step. Everything goes through :meth:`BuildFacts._save`, the one place an
  attempt writes while it runs.
- **the save is the heartbeat** (ADR 0055 §3, ADR 0054 §7): it re-stamps the
  lock of the started claim the attempt runs under, and nothing else in a build
  that names phases writes to keep that lock alive — one that stops saving for
  the abandonment window is abandoned. Only a builder naming no phases is saved
  by :class:`~.heartbeat.Heartbeat`, which runs this same save once it has made
  none for ``HEARTBEAT_INTERVAL``.
- **a save is never held back by the build's own transaction.** Progress that
  only becomes visible when the build commits is no use to anyone watching, so
  inside a transaction the save goes over a connection of its own. The one
  transaction it does not escape is a test's: a ``TestCase`` wraps every test in
  an atomic block, the attempt row exists only inside it, and another connection
  would find nothing to update.

Facts made with no attempt — a builder called directly, as tests do — track their
phases in memory and write nothing, so a builder can name its phases without
caring whether anyone records them.
"""

import logging
import threading
from datetime import timedelta

from django.db import DEFAULT_DB_ALIAS, connections
from django.utils import timezone

logger = logging.getLogger(__name__)

#: The longest an attempt's row lags its progress within one phase.
SAVE_INTERVAL = timedelta(seconds=5)

PENDING = "pending"
RUNNING = "running"
DONE = "done"
FAILED = "failed"
#: The phase a build refused in because of its configuration (ADR 0054): it
#: stopped, but nothing broke.
BLOCKED = "blocked"


def _now():
    """The clock progress is timed by; a test patches this, never sleeps."""
    return timezone.now()


class BuildFacts(dict):
    """What a build has established, and which phase it is in.

    As a dict: the log model's column values, completed onto the row. As an
    object: the phases, in order, each a plain dict of ``name``, ``status``
    (pending, running, done, failed, blocked), ``started_at`` (ISO 8601), ``duration``
    (seconds, once it is over), ``position``, ``total``, ``label`` and
    ``counts`` (named figures besides the position, by :meth:`count`).
    """

    def __init__(self, attempt=None):
        super().__init__()
        self._attempt = attempt
        self._phases: list[dict] = []
        self._current: dict | None = None
        self._current_since = None
        # Opening the row was the attempt's first save.
        self._saved_at = _now() if attempt is not None else None
        # The heartbeat saves from a thread of its own while the build mutates
        # the phases; both hold this while they touch them.
        self._lock = threading.RLock()

    @property
    def attempt_pk(self):
        """The attempt row this build is recorded on; ``None`` outside any attempt."""
        return self._attempt.pk if self._attempt is not None else None

    @property
    def names_phases(self) -> bool:
        """Whether the builder has named a phase, making its saves its heartbeat."""
        with self._lock:
            return bool(self._phases)

    @property
    def phases(self) -> list[dict]:
        with self._lock:
            return [dict(phase) for phase in self._phases]

    def expect(self, *names: str) -> None:
        """Name the phases to come, in order, so a watcher sees what is left.

        Shown as pending until started. A phase started without being expected
        is added after the ones already listed.
        """
        with self._lock:
            known = {phase["name"] for phase in self._phases}
            self._phases.extend(_phase(name) for name in names if name not in known)
        self._save()

    def phase(self, name: str, total: int | None = None) -> None:
        """Finish the phase in progress, if any, and start ``name``. Saved now."""
        now = _now()
        with self._lock:
            self._close(DONE, now)
            current = next((phase for phase in self._phases if phase["name"] == name), None)
            if current is None:
                current = _phase(name)
                self._phases.append(current)
            current.update(status=RUNNING, started_at=now.isoformat(), total=total, position=0, label="", counts={})
            self._current, self._current_since = current, now
        self._save(now)

    def advance(self, n: int = 1, label: str | None = None) -> None:
        """Count ``n`` more of the phase in progress. Saved if the last save is old enough."""
        if self._current is None:
            raise RuntimeError("advance() needs a phase: call phase() first")
        with self._lock:
            self._current["position"] += n
            if label is not None:
                self._current["label"] = label
        self._save_if_due()

    def _save_if_due(self) -> None:
        now = _now()
        if self._saved_at is None or now - self._saved_at >= SAVE_INTERVAL:
            self._save(now)

    def count(self, name: str, value: int) -> None:
        """Set a named figure of the phase in progress — the points a read covers,
        say. Saved as an advance is: if the last save is old enough."""
        if self._current is None:
            raise RuntimeError("count() needs a phase: call phase() first")
        with self._lock:
            self._current["counts"] = {**self._current.get("counts", {}), name: value}
        self._save_if_due()

    def finish(self, status: str = DONE) -> list[dict]:
        """Close the phase in progress as the attempt ends — ``done``, ``failed``
        or ``blocked`` — and return every phase.

        Not saved: the attempt's completion writes them with its outcome.
        """
        with self._lock:
            self._close(status, _now())
        return self.phases

    def save_if_quiet(self, quiet: timedelta) -> None:
        """Save if the builder has saved nothing for ``quiet`` — the heartbeat's
        tick, for a build naming no phases."""
        now = _now()
        if self._saved_at is None or now - self._saved_at >= quiet:
            self._save(now)

    def _close(self, status: str, now) -> None:
        if self._current is None:
            return
        self._current.update(status=status, duration=(now - self._current_since).total_seconds())
        self._current = None

    def _save(self, now=None) -> None:
        """Write the phases to the running attempt's row and re-stamp the lock
        of the claim it runs under — the only write a running attempt makes."""
        self._saved_at = now or _now()
        if self._attempt is None:
            return
        log_model = type(self._attempt)
        rows = log_model.objects.filter(pk=self._attempt.pk, outcome=log_model.Outcome.RUNNING)
        phases = self.phases
        attempt = self._attempt

        def write():
            # Two writes, each logged on its own: a lock left to expire because
            # the phases would not save would take a live build for a dead one.
            _logged(lambda: rows.update(phases=phases))
            _logged(attempt.beat_lock)

        _outside_the_build(write, using=rows.db)


def stopped(phases: list[dict]) -> list[dict]:
    """``phases`` as an attempt that died left them: the one it was in, failed.

    Its duration stays unknown — nobody saw it end.
    """
    return [{**phase, "status": FAILED} if phase.get("status") == RUNNING else phase for phase in phases]


def _phase(name: str) -> dict:
    return {
        "name": name,
        "status": PENDING,
        "started_at": None,
        "duration": None,
        "position": 0,
        "total": None,
        "label": "",
        "counts": {},
    }


def _outside_the_build(write, using: str = DEFAULT_DB_ALIAS) -> None:
    """Run ``write`` where it commits now, whatever transaction the build is in.

    Outside any transaction that is the build's own connection. Inside one, it
    is a thread's: Django connections are per thread, so the thread opens its
    own, commits and closes it. A failed save is logged, never raised: a build
    is not failed for not being watchable.
    """
    if not _in_the_builds_transaction(using):
        _logged(write)
        return

    def run():
        try:
            _logged(write)
        finally:
            connections[using].close()

    thread = threading.Thread(target=run, name="build-progress")
    thread.start()
    thread.join()


def _in_the_builds_transaction(using: str) -> bool:
    """Whether an atomic block other than a test's own is open."""
    return any(not getattr(block, "_from_testcase", False) for block in connections[using].atomic_blocks)


def _logged(write) -> None:
    try:
        write()
    except Exception:
        logger.warning("Could not save a build's progress", exc_info=True)
