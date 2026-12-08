"""How far a piece of work has got: its phases, saved where somebody watching can see them.

The work names its phases; nothing here knows what they mean. It starts a
phase, optionally with a total, advances it, optionally with a label, and sets
named figures on it. A build (ADR 0055 §2) and a fetch run (ADR 0031 §10) both
track their progress so, and save it to their own row through the ``write``
callback they hand the tracker.

Each phase is a plain dict of ``name``, ``status`` (pending, running, done,
failed, blocked), ``started_at`` (ISO 8601), ``duration`` (seconds, once it is
over), ``position``, ``total``, ``label`` and ``counts`` (named figures besides
the position, by :meth:`PhaseTracker.count`).

When progress reaches the row (ADR 0055 §3, §4):

- **a phase change is saved straight away; within a phase, at most every
  ``SAVE_INTERVAL``**, so the work may advance per step without a write per
  step. Everything goes through :meth:`PhaseTracker._save`.
- **a save is never held back by the work's own transaction.** Progress that
  only becomes visible when the work commits is no use to anyone watching, so a
  writer runs its write through :func:`write_now`: inside a transaction it goes
  over a connection of its own. The one transaction it does not escape is a
  test's: a ``TestCase`` wraps every test in an atomic block, the row exists
  only inside it, and another connection would find nothing to update.
- **a failed save is logged, never raised**: work is not failed for not being
  watchable.

A tracker with no ``write`` — work called directly, as tests do — tracks its
phases in memory and writes nothing.
"""

import logging
import threading
from collections.abc import Callable
from datetime import timedelta

from django.db import DEFAULT_DB_ALIAS, connections
from django.utils import timezone

logger = logging.getLogger(__name__)

#: The longest a row lags its progress within one phase.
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


class PhaseTracker:
    """The phases of one piece of work, in order, and the one in progress."""

    def __init__(self, write: Callable[[list[dict]], None] | None = None):
        self._write = write
        self._phases: list[dict] = []
        self._current: dict | None = None
        self._current_since = None
        # Opening the row was the work's first save.
        self._saved_at = _now() if write is not None else None
        # A heartbeat may save from a thread of its own while the work mutates
        # the phases; both hold this while they touch them.
        self._lock = threading.RLock()

    @property
    def names_phases(self) -> bool:
        """Whether the work has named a phase."""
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

    def count(self, name: str, value: int) -> None:
        """Set a named figure of the phase in progress — the points a read covers,
        say. Saved as an advance is: if the last save is old enough."""
        if self._current is None:
            raise RuntimeError("count() needs a phase: call phase() first")
        with self._lock:
            self._current["counts"] = {**self._current.get("counts", {}), name: value}
        self._save_if_due()

    def finish(self, status: str = DONE) -> list[dict]:
        """Close the phase in progress as the work ends — ``done``, ``failed``
        or ``blocked`` — and return every phase.

        Not saved: the work's own end writes them with its outcome.
        """
        with self._lock:
            self._close(status, _now())
        return self.phases

    def save_if_quiet(self, quiet: timedelta) -> None:
        """Save if nothing has been saved for ``quiet`` — a heartbeat's tick."""
        now = _now()
        if self._saved_at is None or now - self._saved_at >= quiet:
            self._save(now)

    def _save_if_due(self) -> None:
        now = _now()
        if self._saved_at is None or now - self._saved_at >= SAVE_INTERVAL:
            self._save(now)

    def _close(self, status: str, now) -> None:
        if self._current is None:
            return
        self._current.update(status=status, duration=(now - self._current_since).total_seconds())
        self._current = None

    def _save(self, now=None) -> None:
        self._saved_at = now or _now()
        if self._write is not None:
            self._write(self.phases)


def current_phase(phases: list[dict]) -> dict | None:
    """The phase in progress, if any."""
    return next((phase for phase in phases or [] if phase.get("status") == RUNNING), None)


def stopped(phases: list[dict]) -> list[dict]:
    """``phases`` as work that died left them: the one it was in, failed.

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


def write_now(write: Callable[[], None], using: str = DEFAULT_DB_ALIAS) -> None:
    """Run ``write`` where it commits now, whatever transaction the work is in.

    Outside any transaction that is the work's own connection. Inside one, it
    is a thread's: Django connections are per thread, so the thread opens its
    own, commits and closes it. A failed write is logged, never raised.
    """
    if not _in_the_works_transaction(using):
        logged(write)
        return

    def run():
        try:
            logged(write)
        finally:
            connections[using].close()

    thread = threading.Thread(target=run, name="phase-progress")
    thread.start()
    thread.join()


def _in_the_works_transaction(using: str) -> bool:
    """Whether an atomic block other than a test's own is open."""
    return any(not getattr(block, "_from_testcase", False) for block in connections[using].atomic_blocks)


def logged(write) -> None:
    try:
        write()
    except Exception:
        logger.warning("Could not save progress", exc_info=True)
