# A build attempt is recorded from its start

## Status

accepted

## Context

ADR 0027 gave Build discipline a durable per-attempt record, `BuildAttemptLog`,
written by `build_attempt`. The build fills a dict of facts as it goes, and the
row is **created once, when the attempt ends**, as a success or a failure with
`str(exc)`.

That is enough to look back over a week of attempts. It leaves an operator
unable to see what a build is doing while it runs. On 30 November 2026 a Forti
publish of `ecmwf-aifs-single-forecast-virtual` took 272 seconds:

- While it ran there was no row to open. The publication said `building`, which
  it also said for fifteen minutes earlier that day under a claim whose worker
  had restarted.
- The worker logged nothing for four and a half minutes and then four lines at
  the end, so nobody could tell whether it was reading the upstream store,
  writing to the bucket or stuck.
- A failure kept only its message. The `MissingTaskContext` failure the same day
  needed its traceback to be understood.
- The attempt was not linked to its chain. The row does not store the
  Correlation, a failed publish writes no event, and Celery workers' log lines
  carry no `[cid=…]`, unlike the app's (ADR 0030).

ADR 0054 adds a heartbeat to a started build. That is already a write to the
database every few seconds during a build. This ADR decides what else that write
carries.

## Decision

1. **The attempt row is created when the build starts.** Its outcome is
   `running` and it has no finish time. It is completed in place on success,
   failure or block. `build_attempt` no longer records only at the end.

2. **An attempt has phases.** The row keeps an ordered list of phases. Each has a
   name, a status (pending, running, done, failed), a start time, a duration and
   a few counters (a position, a total, a label). The facts object
   `build_attempt` yields gains the API: start a phase, optionally with a total;
   advance it, optionally with a label. The model's builder names the phases.
   Core stores them and does not know what they mean. The phase tracking itself
   (`georiva.core.phases`) is shared with fetch runs, which name their stages
   the same way and save them to their own row (ADR 0031 §10, #947).

3. **Progress is saved on a phase change, and at most every ~5 seconds within
   one.** That same save refreshes the lock, so it is the heartbeat from
   ADR 0054. Nothing else in the build writes to keep the lock alive.

4. **Progress is never held back by the build's own transaction.** A save either
   uses its own connection or refuses to run inside an atomic block. Progress
   that only becomes visible when the build commits is no use to anyone watching.

5. **The attempt keeps its warnings, errors and traceback.** While the build runs,
   WARNING and ERROR records logged in its context are kept on its row, capped at
   about 50, with a count of any dropped. A failure stores the full traceback
   beside its message. INFO is not kept; the phases cover it.

6. **The attempt stores its Correlation.** The row records the Correlation of the
   context the build ran in, which links it to its chain's Timeline.

7. **An abandoned attempt is completed, not left running.** When ADR 0054's rules
   find a started claim abandoned, its `running` row is completed as a failure
   with "worker lost", keeping the phases it reached.

8. **Celery workers' log lines carry the Correlation.** The workers' log format
   carries `[cid=…]` the same way the app's does (ADR 0030), on Celery's own task
   and worker loggers. This covers every chain, not just builds.

9. **The page and the events stay with the model.** Core does not gain a build
   page or a generic build event. A model that wants a page to watch its builds
   on, and events for a failed or blocked build, adds them itself, as the Forti
   publisher already does with `PublicationWritten`.

## Consequences

- An operator can open a build while it runs and see its phase, its counters and
  how long each phase took. A finished build keeps all of that, so a slow or
  failed build can be explained afterwards.
- A build makes at most one progress write every few seconds, and that write also
  serves as the heartbeat.
- A row can be `running`. Anything reading `BuildAttemptLog` (the publish history,
  retention, counts of failures) has to treat `running` as not yet an outcome.
- Phases are optional. A builder that never starts one keeps working; its row is
  created at the start and completed at the end, with no phases.
- Retention (30 days) covers the phases and captured lines with the row.
- The Build discipline entry in `CONTEXT.md` changes: an attempt is recorded from
  its start, carries phases and is linked to its chain.
- Bytes fetched from a store are counted by the reading session (`core.values`,
  `Session.fetched`, #838), and a builder may show them as a phase's counts, as
  Forti's read phase does. A Remote COG's bytes are fetched by GDAL and are not
  counted.

## Alternatives considered

- **Keep the row at the end and push progress over Redis**, as ingestion jobs
  do. That gives live updates, but nothing is kept: a build that dies leaves no
  record of how far it got, and the page needs a channel per build. A build takes
  minutes, so polling a row every few seconds is quick enough.
- **Stream the build's log lines to the page.** It reads like a terminal, but it
  shows whatever someone chose to log. Phases are a structure the page can rely
  on, and logging stays free to change.
- **A "current build" record on the built model**, beside a finished-only log.
  That puts two records on one attempt, and the running one has to be copied into
  the log when it ends. A single row that starts `running` avoids the copy.
- **A generic build page in core.** Only one model uses Build discipline today.
  Building the page for it first, and moving it to core when a second model needs
  it, follows the reasoning of ADR 0027.
