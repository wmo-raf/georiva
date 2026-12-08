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
  step. Everything goes through the tracker's save (:mod:`georiva.core.phases`,
  shared with fetch runs), the one place an attempt writes while it runs.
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

from georiva.core.phases import (  # noqa: F401 — the build's names for them
    BLOCKED,
    DONE,
    FAILED,
    PENDING,
    RUNNING,
    SAVE_INTERVAL,
    PhaseTracker,
    logged,
    stopped,
    write_now,
)

logger = logging.getLogger(__name__)


class BuildFacts(dict, PhaseTracker):
    """What a build has established, and which phase it is in.

    As a dict: the log model's column values, completed onto the row. As a
    :class:`~georiva.core.phases.PhaseTracker`: the phases, saved to the running
    attempt's row with the lock of the claim it runs under re-stamped — the save
    is the heartbeat.
    """

    def __init__(self, attempt=None):
        dict.__init__(self)
        self._attempt = attempt
        PhaseTracker.__init__(self, write=self._write_attempt if attempt is not None else None)

    @property
    def attempt_pk(self):
        """The attempt row this build is recorded on; ``None`` outside any attempt."""
        return self._attempt.pk if self._attempt is not None else None

    def _write_attempt(self, phases: list[dict]) -> None:
        """Write the phases to the running attempt's row and re-stamp the lock
        of the claim it runs under — the only write a running attempt makes."""
        log_model = type(self._attempt)
        rows = log_model.objects.filter(pk=self._attempt.pk, outcome=log_model.Outcome.RUNNING)
        attempt = self._attempt

        def write():
            # Two writes, each logged on its own: a lock left to expire because
            # the phases would not save would take a live build for a dead one.
            logged(lambda: rows.update(phases=phases))
            logged(attempt.beat_lock)

        write_now(write, using=rows.db)
