# A feed tick runs one collection per task

> Amends ADR 0025: `georiva-ingestion` admits `continue_data_feed_tick` beside `run_data_feed_loader`. Gives up the
> feed's cross-collection copy as a guarantee: it now holds only while a sibling's copy is still waiting to be
> ingested.
>
> Amended (#1076): a sibling's file is copied only when it was fetched by a request for the same content, not by its
> name alone. Collections that select different parts of a file under one name each fetch their own.
>
> Amended by ADR 0071 (#1076): the tasks of a tick are acknowledged as they start, and a tick takes its due
> collections least recently run first.

## Status

accepted

## Context

A pull feed's tick (`run_data_feed_loader`, fired by beat at the feed's shortest cadence) fetched every due collection
of the feed in one task on `georiva-ingestion`. That queue runs one pool process (ADR 0025), so it is a strict FIFO:
every extraction that tick's fetches set off, and every other feed's, waited behind the whole tick.

During the CHIRPS backfill in dev (monthly, dekadal and pentadal; ~750 files at ~1 s a request) no fetched file was
extracted until the tick ended. Items appeared only afterwards (#1036).

The one task was deliberate: it kept the cross-collection copy (`Loader._find_existing_catalog_path`) working. A
collection whose file a sibling had already fetched copied it from the sibling's key in the sources bucket instead
of downloading it again. That works only while the sibling's copy is still there, and it is deleted once ingested.
The copy held because extraction could not run during the tick, which is the fault this ADR fixes.

## Decision

1. **A tick runs one due collection per task.** `run_data_feed_loader` lists the feed's links, least recently run
   first (ADR 0071), and runs the first due one. If any links are left, it enqueues `continue_data_feed_tick(feed, rest, source_down_in)` on `georiva-ingestion`,
   which does the same with the rest. Each next collection lands at the back of the queue, behind the extractions the
   previous collection's fetch set off.

2. **Due-ness is asked when a collection's turn comes, not when the tick begins.** A collection that another tick has
   run since, or one unlinked since, is passed over. A feed switched off or deleted since then ends the chain. A
   collection that is not due is passed over in the same task, so it costs no task of its own.

3. **The source short-circuit travels with the chain.** Once a collection's run finds the source unavailable, that
   collection's name is handed on (`source_down_in`), and the rest of the tick's due collections are recorded as not attempted (#478), as before.

4. **`sources/feed_tick.py` holds the tick**: a `FeedTick` is what is left of one (feed, collections still to reach,
   `SourceDown`); `run_next` runs one and returns the rest, and the two tasks only begin or resume one and enqueue
   what it returns.

5. **The continuation is a `ChainedTask`**: the tick's correlation and organisation carry through it (ADR 0030).

6. **A tick holds the queue for one collection's run at most**, and `GEORIVA_FETCH_RUN_MAX_SECONDS` caps that run.
   A backfill of one collection still holds the queue for its whole run.

## Alternatives considered

**A queue and worker of its own for fetches.** Rejected. Extraction would never wait behind a fetch, but it adds an
18th compose service and a second exception to ADR 0025 for deployments on modest hardware. It loses the copy just
the same, because extraction then runs during the tick.

**Keep the copy by falling back to the archived source.** Deferred. It helps only catalogs with
`archive_source_files` on, and adds a read from a second bucket. It is worth doing if a shared-file feed's double
download is ever noticed.

## Consequences

- Feeds whose collections share files (ECMWF open data names its files per run and step, not per collection) may
  download a shared file once per collection when the sibling's copy was ingested before the next collection ran.
- `ingestion/tests/test_queue_routing.py` admits `continue_data_feed_tick` in its closed set.
- A tick's result is now one collection's run per task, not a list for the whole tick.
- An operator's Run now for all of a feed's collections (`DataFeed.run_now` → `LoaderJobType`) still runs them in one
  `run_async_job` task on `georiva-ingestion`. It is out of this decision's scope: a person asked for it and is
  watching it, and it is not fired every few minutes.
- Like `run_data_feed_loader`, the continuation is acknowledged as it starts (declared so since ADR 0071; until then the
  settings' `acks_late` applied to both): a redelivered fetch would repeat a long run, and a collection a lost task never reached is due again on the feed's next tick.
