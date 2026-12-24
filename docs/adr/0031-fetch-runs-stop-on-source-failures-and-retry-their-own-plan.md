# Fetch runs stop on source failures and retry their own plan

## Status

accepted — see wmo-raf/georiva#473 (slices #477, #478, #479, #480); §9 added by #945, §10 by #947, §11 by #1074;
§1, §6 and §7 amended by #1076; §9 amended by ADR 0071 (#1076)

## Context

On 2026-10-18 the ECMWF IFS feed ran for about 20 hours and ended
`0 fetched, 0 skipped, 16 failed`: an overloaded portal (`Read timed out`) and
our own DNS (`NameResolutionError` for `data.ecmwf.int`). Nothing was ingested
for two days.

The Loader treated every failure alike. It recorded the file as failed and moved
on to the next, so an outage of minutes or hours failed every remaining file one
by one, each after its own timeout. The run then ended `COMPLETED`, stamped
`last_run_at` when it *finished*, and so pushed back its own next attempt by
however long it took to fail. Nothing retried the failed files except an
operator's button, and the next scheduled run asked the source for whatever was
latest, so the failed run's missing steps were never fetched.

#474 persisted each run's whole plan up front: one `FetchedFile` row per
request, with its `request_payload`. That makes "retry the same run" a matter of
fetching the rows that failed, with no help from the source plugin.

## Decision

1. **Every failed fetch carries a Failure scope** (#477): `file` (definitive,
   this file only: a 404, a download that fails validation), `transient`
   (ambiguous: a timeout, a dropped transfer, a 5xx that outlasted the HTTP
   retries, and anything nobody classified) or `source` (the source cannot serve
   us: the host does not resolve, refuses the connection, answers 401/403/429 or
   a 503 with `Retry-After`; or our side cannot accept the file). Rows the run
   never reached are `not_attempted`. Core strategies classify from transport
   facts; a source-plugin override hook is deferred until a plugin needs one
   (ECMWF's step-0 404 after run detection said the run exists). Amended by
   ADR 0070: a source may say a `file` failure is a file not published yet,
   which is not a failure. A strategy never sleeps a `Retry-After` itself
   (#1076): the HTTP session's own retries are for a passing 5xx, and a 429, or a
   503 with a hint, comes back at once for the Loader to wait on, within its cap,
   or to stop the run. A transfer that ends in anything but a `file` failure drops
   an FTP or SFTP connection, and the next file opens another: one broken transfer
   must not fail the files after it and trip the breaker (3).

2. **A run stops on the first `source` failure** (#478). Every remaining file
   would fail the same way, and continuing adds load to a source that is
   already struggling.

3. **A circuit breaker stops it on consecutive `transient` failures** (#478).
   One timeout is noise; `GEORIVA_FETCH_CIRCUIT_BREAKER_THRESHOLD` (default 3)
   in a row means the source is down. Any success, or a `file` failure, resets
   the count. Counting is per run, not per host.

4. **A stopped run ends `FAILED`**, with `error_message` reading
   `Stopped: <reason>`, and its remaining rows become `failed` /
   `not_attempted`. No new status: `FAILED` was already there and the Loader
   had never used it. An exception escaping plan generation or the fetch loop
   also ends the run `FAILED`, not `COMPLETED`. A run that walks its whole plan
   stays `COMPLETED` however many files failed, and an empty plan stays
   `COMPLETED`: those are the source's honest answer, not a stop.

5. **One stopped collection stops the feed's tick.** When a run stops because
   the source cannot serve it (a `source` failure, the breaker, or an exception
   connecting to the source or generating the plan), the feed's remaining due collections in that tick are
   not attempted against the source: each gets a `FetchRun` that ends `FAILED`
   at once, `not attempted: source unavailable — aborted in <collection>`, with
   no plan rows, because generating a plan may itself call the source. An
   exception in the fetch loop is our own failure and does not short-circuit.

6. **Wall-clock limits bound a trickling source** (#479): 15 minutes per file
   (strategy configuration; exceeding it is `transient`), 2 hours per run (a
   setting, asked between files). Reaching the run's limit is not a failure of the
   source: the run ends `COMPLETED`, and the files it never reached are `failed` /
   `not_attempted`, for its retry (7) to fetch (#1076). They are not left to the
   next scheduled run, which for a source that plans only the latest model run
   would never ask for them. A run cut part way does not use up a retry: the count
   of (7) starts again from it, so a long backfill takes as many runs as it needs.
   That ends, because each such run settled files and its retry's plan is shorter.
   A cut run that settled nothing, or whose retry would have to ask the source
   again and so start over, counts as any failed run does. A retry fetches the
   files never reached before those that failed, so files that go on failing cannot
   keep the others from being tried.

7. **A stopped or partially failed run retries its own plan** (#480): a new
   `FetchRun`, linked to the one before it, fetches that run's persisted failed
   requests, so the retry targets the same reference time rather than whatever
   is latest. Backoff is 5, 15, 45, then 120 minutes from when the run finished,
   with `Retry-After` as a floor; a lineage gets at most 4 retries, shared with
   crash recovery, then is parked for an operator. A collection's
   `last_run_at` is when its scheduled run started; a retry counts as part of that
   run and does not move it, so the next scheduled run is not put off (#1076). A source with no plan to copy falls back to asking the source.
   Only the run asks it, never the job around it: a source that cannot be asked
   ends the retry `FAILED` like any run, and it has the rest of its retries (#1076).
   A retry leaves out the files a later run of the collection has fetched since the
   earlier one failed them: a source that plans from what it holds plans them again at its
   next tick, and once ingested they are gone from storage, which can no longer say so (#1076).
   A retry is always a run of its own, one that finds nothing to fetch included:
   that run is how the sweep knows it was made (#1076). A retry is dropped,
   and its run not parked, once there is nothing left for it to fetch: its
   collection was removed, or an operator re-fetched every failed file by hand.
   The sweep that dispatches retries serves every feed, so a run it cannot
   interrupt or retry is logged and passed over, never ending the pass.

8. **Stopping a fetch is never how a run's completeness is protected.** Whether
   a model run is complete enough to close or publish stays downstream:
   `RunIngestion` closes on its declared set or its quiet period, and consumers
   (the derivation engine, the Forti planner) take only what is complete. The
   fetch gets as much as it can and reports honestly.

9. **A run is dead when its heartbeat stops** (#945). While a run's loop runs, a
   daemon thread in the worker process running it re-stamps `FetchRun.heartbeat_at`
   every `GEORIVA_FETCH_RUN_HEARTBEAT_SECONDS` (60). The thread dies with the
   process (a reload, an OOM kill, a restart), so the stamps stop exactly when
   nothing is running the run. The recovery sweep interrupts a running run whose
   stamp is older than `GEORIVA_FETCH_RUN_DEAD_AFTER_SECONDS` (300) and its retry
   follows the backoff of (7). `GEORIVA_FETCH_RUN_STALE_AFTER_HOURS` stays as the
   backstop: a run from before the heartbeat has no stamp, and a loop that hangs
   in a live process beats on. The loop itself is not the heartbeat: a harvest
   saves nothing while it works, and one slow upstream call would read as a dead
   worker. A run only ends while it is still running: one the sweep declared
   dead, whose loop returns afterwards, stays interrupted and leaves its feed's
   last-run stats as the sweep left them; its retry reports what it came to.
   A dead run counts in its collection's schedule from when it began, and nothing
   but its retry brings it back (ADR 0071). A worker told to stop does not leave its run
   to the sweep: it ends it `interrupted` itself, its retry due, on its way out (ADR 0071 §5).

10. **A run says what it is doing** (#947). Its loop names its stages on the
    run's phase tracker, the one builds use (ADR 0055 §2–4): every stage up
    front as pending, then each in turn, with a position out of a total and
    named figures where it has them. They are saved to `FetchRun.phases` on a
    stage change and at most every ~5 seconds within one, outside the loop's
    transaction. A harvest runs through Checking upstream, Listing window,
    Indexing items (its indexed, updated and rejected counts as figures), Removing
    gone and, for a store, Recording runs; a pull feed through Planning and
    Fetching. The stage a run ends in closes done, or failed with the run; the
    sweep fails the stage a dead run was in. A finished run keeps its stages,
    so its page shows how long each took. While it runs, that page shows the
    stages and when its worker was last heard from (its heartbeat, §9), and
    refreshes them every few seconds. A feed is **Running** while it has a
    running run whose heartbeat is fresh, read from that, not from
    `last_run_status`, which nothing set to running: a run gone quiet is not
    Running, and its feed reads as it would without it. Running is checked
    before the run's previous outcome, so a run that may mend a failure, or a
    feed's first run, shows as under way. Its card on the Feeds listing shows the
    stage, "Indexing items · 120 / 340", in place of when it next runs.

11. **An operator can cancel any running run** (#1074), whatever started it: Run
    now, a scheduled tick, a retry, a harvest. The cancel is asked for on the run
    (`FetchRun.request_cancel`, stamping `cancel_requested_at`) and heard by its
    loop, which asks between files, whether or not anything is being fetched, or
    between a harvest's items: what is under way is finished, then the run ends
    `cancelled`. A run's job and the run are cancelled together, from either side:
    the run's cancel cancels its job, and `FetchRun.cancel_asked` answers yes for a
    run whose job (`FetchRun.loader_job`) was cancelled through the jobs API.
    - **What is kept.** What was stored stays and is ingested; the rows never
      reached become `failed` / `not_attempted`, "cancelled by operator", and can be
      fetched again one by one. A harvest keeps what it indexed and withdraws
      nothing: a window read in part says nothing of what is gone upstream, so
      a cancelled harvest never reaches that stage. A cancel that comes once
      it is withdrawing is too late, and the run completes.
    - **What does not start.** The later collections of the same job, or of the same
      scheduled tick (ADR 0068). A tick's stay due, so the feed's next wake-up runs
      them. A job's need not have been due: Run now fetches every collection, and one
      not reached is fetched when its own interval has passed.
    - **What comes next.** A cancelled run is not retried, nor is one that was
      asked to stop and ended another way before it heard. The schedule is
      untouched: the cancelled collection is due again once its interval has passed
      since the run began. A harvest of a catalog reads its whole window again; one of a
      store asks again about the runs it does not hold whole, and only Run now
      re-checks those that are closed and complete (ADR 0044 §6).
    - **What is recorded.** No `FetchRunFinished`, and the feed's `last_run_status`
      stays as it was: a cancel says nothing about the source. A feed none of whose
      runs came to anything but a cancel reads **No completed run**, with the new
      feeds, not OK. Cancelling a retry's job before it has a run parks the run it
      would have retried.
    - **A worker that dies before it hears.** The recovery sweep, or an operator's
      Recover, ends the run cancelled in its place.
    - **In the admin.** A running run's page and its row in the feed's Runs tab lead
      to a page that asks first, for whoever may change the feed. Once asked, both say
      so until the run has ended.

## Consequences

- An outage now costs a run seconds to minutes instead of hours, and the
  ingestion queue (ADR 0025) is not held by a run that cannot succeed.
- A `FAILED` fetch run is the Loader's own verdict: the run page shows
  "Stopped early: <reason>", and its `FetchRunFinished` event records `failed`.
  `DataFeed.last_run_status` reads `failed` for it.
- The breaker's threshold trades false aborts against wasted timeouts. A source
  that is genuinely flaky but serving can trip it; the retry (7) is what makes
  that cheap.
- A worker killed mid-run blocks an exclusive feed (#683) for minutes, not for
  the 6-hour age limit: on 2026-12-08 a dev reload left two hourly harvests
  "still running" and Overdue for what would have been six of their runs.
- A heartbeat thread that dies while its loop goes on (a lost database
  connection) has the run declared dead and retried beside the live loop. The
  overlap is accepted: a harvest of the same window is idempotent, and the late
  loop's finish is dropped.
- A harvest's run page says which part of it the time goes to: on 2026-12-08
  a store harvest spent 15 of its 18 seconds listing its window.
- The manual "Run now" job (`LoaderJobType`) stops each collection's run the
  same way, but does not short-circuit its remaining collections; only the
  feed's scheduled tick does.

## Out of scope

- Mirror fallback for ECMWF Open Data, and the step-0 404 hook: both belong in
  `georiva-source-ecmwf`.
- Per-host breaker counting.
- ASYNC / queued providers (CDS, MARS): their failures are not classified here.
- Alerting on parked runs.

## Alternatives considered

- **Keep going and let the next run pick up the pieces.** That is what we had:
  the next run asked for whatever was latest, and the failed run's steps were
  lost.
- **Count the breaker per host, across runs.** More precise for sources shared
  by several feeds, but it needs state outside a run; deferred until a source
  needs it.
- **A new `ABORTED` status.** It would say nothing `FAILED` plus its
  `error_message` does not, and every consumer of the status would need to
  learn it.
- **Abort to protect the model run's completeness.** Completeness is decided
  downstream already (8); stopping the fetch would only make the run less
  complete.
