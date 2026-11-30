"""The discipline a derived artefact is rebuilt under.

Some of what GeoRiva serves is not ingested but *built* from what was ingested:
a virtual-Zarr manifest over a variable's COGs, a point-forecast publication
over a collection's run. Those builds are expensive, idempotent, and triggered
by events that arrive in bursts — so every one of them needs the same
machinery, and ``virtual_zarr`` had to debug that machinery once already
(the double-dispatch race of #398).

What is shared is the *build discipline*, not the writer:

- seven states — ``pending / building / ready / stale / failed / no_data /
  blocked``; a record whose ``blocked_reason()`` — the function its app
  registered in ``hooks`` — names something only a person can fix is BLOCKED,
  not claimed, and the sweep asks again every pass (ADR 0054);
  ``hooks.build_blocked`` is sent on the change into BLOCKED only;
  a build that raises ``BuildNoData`` ends NO_DATA, its attempt too
- a claim taken in the same conditional UPDATE that decides to dispatch, so a
  record is in flight exactly once (ADR 0025)
- a claim token that travels with the task, so a copy whose claim was recycled
  stands down rather than running beside its replacement
- crash recovery by claim kind: a started claim (``celery-…``) is kept alive
  by its build's progress save while ``build_attempt`` runs and is abandoned
  once it goes quiet for ``HEARTBEAT_TIMEOUT``, its ``running`` attempt
  completed as "worker lost" (ADR 0055 §7); a queued claim keeps ``LOCK_TIMEOUT``; a task that fails
  before its build starts releases its claim (``ChainedBuildTask``)
- FAILED retried with backoff (``BACKOFF``), reset by a re-queue, a
  configuration save (``reset_backoff``) or new inputs (``mark_stale``)
- an input fingerprint, so an unchanged input skips the build
- a durable per-attempt log with retention, because the record itself only ever
  holds the *latest* state, recorded from the attempt's start with the phases
  its builder names, so a running build can be watched (ADR 0055)

Two grains use it. ``VirtualZarrManifest`` is per-``Variable``; a publication is
per-``Collection``. Nothing here knows which, and nothing here knows what a
build writes — see ADR 0027 for why there is no writer ABC and no registry.

``virtual_zarr`` is **not** migrated onto this base. Its shape is what the base
was extracted from and ``core/tests/test_build_discipline.py`` pins the two
together, but moving it is a separate decision with a migration attached.
"""

from .dispatch import build_attempt, dispatch_build, stand_down, sweep_builds
from .models import BuildAttemptLog, BuildBlocked, BuildDisciplinedModel, BuildNoData
from .progress import BuildFacts

__all__ = [
    "BuildAttemptLog",
    "BuildBlocked",
    "BuildDisciplinedModel",
    "BuildFacts",
    "BuildNoData",
    "build_attempt",
    "dispatch_build",
    "stand_down",
    "sweep_builds",
]
