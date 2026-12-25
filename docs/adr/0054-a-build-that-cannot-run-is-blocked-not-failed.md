# A build that cannot run is blocked, not failed

## Status

accepted

## Context

Build discipline (ADR 0027) has six states: `pending → building → ready`, plus
`stale`, `failed` and `no_data`. `FAILED` is one of the `BUILDABLE_STATUSES`, so
every sweep (every five minutes) claims a failed record again. A lock that has
not been released for `LOCK_TIMEOUT` (30 minutes) is the only way to recover from
a crash.

On 30 November 2026 these rules failed one Forti publication
(`ecmwf-aifs-single-forecast-virtual`) in three ways:

- **A build that could never succeed was retried 946 times over seven days.**
  The publication had no variables mapped to its required slots. The planner
  refused each build with the same message, the record went to `FAILED`, and the
  next sweep claimed it again. Nothing distinguished "this will fail until
  someone changes the configuration" from "this failed once".
- **A dead claim looked like a running build for up to 30 minutes.** The
  processing worker restarted while a publish was running. The record stayed
  `BUILDING` under a claim no worker held. The Republish button refused with
  *"is being published right now — try again once it finishes"*, which was false.
- **A task that failed before building left no trace.** A publish dispatched
  without an event context raised `MissingTaskContext` before `build_attempt`
  opened. No attempt was logged and the record stayed `BUILDING` under the
  queued claim until the lock expired.

The serving side made the first problem worse. The Forti services wait for a
config that is written only after a first successful publish, so they reported
"no config on the bucket yet" for a week without any of that reaching the admin.

## Decision

1. **A new status, `blocked`.** A record whose build cannot succeed until its
   configuration changes is `BLOCKED`, with the reason stored on the row.
   `BLOCKED` is not buildable.

2. **Each model says why it is blocked.** `BuildDisciplinedModel` gains a
   `blocked_reason()` hook that returns a reason or nothing. The default returns
   nothing. The model's app answers it with a function registered in
   `build_discipline.hooks` — the reason is service-level knowledge, and models
   never call services — and hears of a change into `BLOCKED` through the
   `build_blocked` signal. Dispatch asks it before claiming, whichever path dispatches: the
   sweep, a signal, or an operator's re-queue. A record with a reason is set to
   `BLOCKED` instead of being claimed.

3. **The sweep checks blocked records again on every pass.** A record can become
   buildable through a change made somewhere else, such as a collection made
   public or a variable added by a harvest. The person making that change does
   not know the record exists. A blocked record whose `blocked_reason()` now
   returns nothing goes back to `PENDING`.

4. **A refusal during a build also blocks.** A build can raise a refusal that
   says the configuration is wrong (Forti's planner does this). The record then
   goes to `BLOCKED` with that message, not to `FAILED`. Any other exception
   is a `FAILED`.

5. **`FAILED` is retried with backoff.** The record keeps `attempts` and
   `retry_after`. `get_buildable` leaves out a failed record until `retry_after`
   has passed. The delay grows from five minutes to fifteen, then an hour, and
   stays there. A successful build resets `attempts`.

6. **An operator's action resets the backoff.** Saving the record's
   configuration, an operator's re-queue, or a new input (a run closing) resets
   `attempts` and makes the record buildable now. Only the sweep's own retries
   back off. A new input that arrives **while a build runs** is noted on the
   record without touching its claim (#1081): the build may have read the old
   inputs already, so it settles the record `STALE` rather than `READY` or
   `NO_DATA`, or `FAILED` with no backoff, and the next sweep builds it again.
   The note is kept in `retry_after`, which means nothing else while `BUILDING`;
   a column of its own would need a migration in every plugin with a model on
   the base.

7. **A started build sends a heartbeat.** `build_attempt` refreshes the lock
   while the build runs. A **started** claim (`celery-<task id>`) whose lock has
   not been refreshed for about two minutes is abandoned, and the sweep and the
   re-queue treat it like an expired lock. A **queued** claim keeps
   `LOCK_TIMEOUT`, because a task waiting in a busy queue sends no heartbeat and
   is not dead. A build taken for dead may still be alive and end later. It then
   settles nothing: `mark_ready`, `mark_failed`, `mark_blocked` and
   `mark_no_data` apply only while the record is held under the started claim
   the build took, and return whether they did, so its task stops there and its
   replacement keeps its lock (#1081). A builder that saves as it goes can stop
   sooner: `save_build` saves columns, and `require_claim` is asked before a
   shared artefact is changed, on the same condition. Both raise
   `BuildSuperseded` once the claim is lost.

8. **A task that fails before its build starts releases its claim.** If the build
   task raises before `build_attempt` opens, the dispatch path logs an attempt
   with the error, marks the record `FAILED` (with backoff), and releases the
   claim.

## Consequences

- A misconfigured record costs one check per sweep, not a build and an attempt
  log every five minutes.
- The admin can say why nothing is publishing and point to the fix, instead of
  showing a `failed` that clears itself and a `building` that may be dead.
- A worker restart in the middle of a build is recovered in minutes, not half an
  hour.
- The Build discipline entry in `CONTEXT.md` changes to seven states, and
  expired locks stop being the only way to recover. Both are updated when this is
  implemented.
- Each model has to say what blocks it. A model that does not override
  `blocked_reason()` keeps today's behaviour, apart from the backoff.
- `VirtualZarrManifest` has its own claim handling and does not use the core
  base (ADR 0027). This ADR does not change it.

## Alternatives considered

- **Keep `FAILED` and only add backoff.** This would cut the 946 attempts to a
  few a day, but they would still be pointless, and the admin still could not
  tell a configuration problem from a fault.
- **Check readiness only in the plugin.** Forti could skip dispatch on its own,
  but the sweep, the claim and the re-queue live in core. Every later user of
  build discipline would have to rebuild the same gate.
- **A shorter `LOCK_TIMEOUT` for every claim.** That would free dead claims
  sooner, but it would reset claims still waiting in a busy queue and dispatch
  the same build twice. The heartbeat tells waiting apart from dead.
- **A management command to publish now.** It would only work around the gaps
  this ADR closes. The re-queue stays the operator's one way in.
