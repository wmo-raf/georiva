# A model run is a first-class ingestion record

> **Amended by [ADR 0062](0062-a-run-that-does-not-close-says-why.md)** — a run records its Shortfall: why it is open.

> **Amended by [ADR 0034](0034-push-feeds-replace-manual-upload.md)** — a push feed closes a run as `declared_set`
> once its `files_per_run` deliveries have ingested.

> **Also amended**, in sections of their own below: by [ADR 0030](0030-domain-events-beside-run-rows.md) (domain
> events), by the public runs route (issue #592, headed "ADR 0036" below), on when the upload closer is asked (#1075),
> on what a pull feed's declared set holds (#1074), on partly ingested files (#1074), and on *Keep the latest run
> only*, which waits for a complete run (#1079). A variable's steps in the runs route carry data versions (#1080).
> [ADR 0044](0044-an-upstream-store-is-harvested-step-by-step-and-titiler-reads-the-store.md) §6
> adds a closer: a store harvest closes a run once every mapped Variable holds every step.

## Status

accepted

## Context

GeoRiva tracks four things that arrive: a fetch (`FetchRun`), a fetched file
(`FetchedFile`), an uploaded file (`UploadedFile`), and a file being processed
into COGs and STAC items (`FileIngestion`). It does not track the thing
operators and downstream consumers actually reason about — **a model run**.
"Has the 00Z run landed for `ecmwf-ifs-surface`?" has no record to answer it.

Three consumers already pay for that gap, and they arrived at it independently:

- **`virtual_zarr`** marks a manifest STALE from `Asset.post_save`. One ECMWF
  IFS run is 68 files × 14 variables ≈ 950 asset saves, so the manifest is
  marked stale ~950 times to produce one build. The sweep collapses that into a
  single rebuild, which is why it has never been visibly wrong — but the
  granularity is off by three orders of magnitude, and there is no signal
  anywhere that says "the inputs are now whole".
- **`retain_latest_run_only`** prunes items from older reference times. It has
  no notion of a run boundary, so it cannot ask whether the newer run is
  complete enough to be worth dropping the older one for.
- **The Collection Health Panel** can say which files landed. It cannot say
  whether a run did.

The obstacle is that nothing in the pipeline announces the last file. A run's
boundary has to be *inferred*, and the three arrival routes do not have equally
good evidence to infer it from.

### What each route actually knows

**DataFeed.** The Loader enumerates every `FileRequest` before fetching any of
them (`loader.py:262`) and persists one `FetchedFile` per request — including
the ones it skips because the bytes are already in the bucket. The expected set
is therefore declared before any of it arrives. This is the only route that can
be exact, and the only one that cannot close early.

Two things about `FetchRun` that the code says and `CONTEXT.md` did not:

1. It is created **per `(feed execution, collection)`**, not per feed execution.
   `LoaderJobType.run` loops the feed's collections and calls `Loader.run()`
   once for each; `loader.py:248` creates a `FetchRun` inside that call.
2. It carries **no collection FK**. So the collection an expected file belongs
   to is recoverable only from the key — whose third segment is the collection
   slug, and whose filename carries the reference time in the `GR--` prefix.
   Both are the Loader's own output (`_get_storage_path` builds the path from
   the collection's catalog chain, deliberately never from anything a plugin or
   a remote server supplies), so reading them back is sound rather than
   incidental.

**Manual upload.** `UploadSession` is the `FetchRun` analogue and already
auto-completes when all its `UploadedFile` children are terminal
(`models.py:758`). But it declares *its own batch size*, not the run's: an
operator uploading 20 of 68 steps today and 48 tomorrow completes twice, and
means "run complete" neither time. `UploadedFile` also carries no
`reference_time` — `FetchedFile` does, inside `request_payload` — so the run has
to be identified through the `FileIngestion` rows the uploaded keys produced.

**MinIO drop and sweep.** No declaration and no batch. All that is left is
quiet: nothing in flight, nothing new for a settle window.

### Why the record cannot be written on the acquisition side

A key with no collection segment (`{org}/{catalog}/file.grib`) fans out to
*every* active collection of its catalog (`service.py::_resolve_collections`).
The `(collection, reference_time)` key therefore does not exist until collection
resolution has run — which happens during ingestion. A DataFeed file does carry
its collection in the key, but writing the record in two different places for
two routes would be two different records.

## Decision

**A `RunIngestion` model: one row per `(collection, reference_time)`**, in
`georivaingestion`. The sibling of `FileIngestion` — that is one *file*
arriving, this is one *model run* arriving into one collection. Rows exist only
for forecast collections; a collection with no reference times has no run
boundary.

**Named to avoid two glossary collisions.** `cycle` is listed under *Run hour*'s
`_Avoid_` ("cycle (in code)"), and `Arrival` under `FetchRun`'s and
`UploadSession`'s (`_Avoid_: DataArrival`). Bare *Run* in
`FetchRun`/`DerivationRun` means *our execution*; qualifying it keeps the *model
run* sense distinct.

**It opens on the first `FileIngestion` reaching COMPLETED for that key**, from
inside `FileIngestion.mark_completed` — the sole writer of COMPLETED. Not a
`post_save` receiver: `mark_completed` is a bulk `update()` and emits no
`post_save` at all. The hook is wrapped so that bookkeeping can never fail the
ingestion it is bookkeeping for.

**It closes by whichever signal its route has, and records which:**

| Route | Closer | Fires |
| --- | --- | --- |
| DataFeed | every declared key has arrived | on arrival, and when a fetch ends (#1074) |
| Manual upload | every feeding session is closed and all its stored files have ingested | on arrival, and when a session settles (#1075) |
| Drop / sweep | quiet period | periodic task, `georiva-default` |

The first two fire on a file *arriving*, because the last file to arrive is the
only moment either condition becomes true — and either is a stronger claim than
the quiet period that would otherwise close the run some minutes later. The
declared-set closer compares key **sets**, not counts: a re-ingest of one file
plus a missing other file give the same count, and only the set notices. FAILED
`FetchedFile`s are excluded from the expected set, because they will never
arrive and waiting for them would hold the run open forever.

The upload closer is deliberately **not** hooked on `UploadSession`
auto-completion. A session completes when its files reach a terminal *upload*
state — the bytes are in MinIO — and ingestion happens afterwards,
asynchronously; closing there would close a run before a single file of it had
been ingested.

The quiet-period closer's in-flight test is **catalog-wide, not
collection-wide**. A PENDING `FileIngestion` has no collections yet, because
resolution has not run, and a key with no collection segment fans out to all of
them. Scoping to the catalog prefix is the only test that sees those; it errs
toward holding a run open, which is the safe side.

**It reopens on any later `FileIngestion` for the same key, bumping a
revision.** This is the load-bearing decision, not a detail. Two of the three
closers can close early, and the reopen is what makes that safe: a run that
closes on weak evidence and reopens is correct; a run that closes on weak
evidence and stays closed is a silently truncated forecast. It also demotes
"has it closed" from a correctness guarantee to an optimisation — a consumer
that acted on the first close is not wrong, only out of date, and the higher
revision tells it so.

**`version = ref_epoch_seconds × 100 + revision`** is exposed as a property: one
sortable integer that orders by model time first and republishes of the same run
second. Consumers that reload only on a strictly greater version need both
halves — without the revision, a corrected republish reuses the same number and
is ignored; with the revision leading, a backfilled older run would outrank a
newer one.

**Closing and reopening emit domain signals** (`run_ingestion_closed`,
`run_ingestion_reopened`) from `ingestion/domain_signals.py`, connected by
subscribers in their own `AppConfig.ready()` — the direction ADR 0020 protects.
They live apart from `ingestion/signals.py`, which holds *receivers* (the
`post_save` hooks that fan rows out to the SSE stream). Both are "signals" in
Django's vocabulary and they are opposite halves of it, so they do not share a
module.

**The quiet sweep runs on `georiva-default`**, with the other sweeps. Nothing a
reader can observe waits on a run being marked closed, so it is deferrable work
by ADR 0025's rule and must not join the ingestion queue.

## Alternatives considered

**Infer the run at read time from `FileIngestion` rows** — rejected. A query can
count what arrived; it cannot know what was expected, and the expected set is
the whole difficulty. It would also have nowhere to put the revision, so a
consumer could not tell a republished run from the original.

**Close on `UploadSession` completion** — rejected on timing, above. It is the
obvious hook and it fires before any of the batch has been ingested.

**Key the row on `(catalog, reference_time)`** — rejected. One ECMWF run
populates a surface collection and a pressure-level collection with different
files, on independent ingestion paths; they finish at different times and a
consumer of one should not wait on the other.

**Reuse `FetchRun` as the run record** — rejected. It exists only for the
DataFeed route, it is per feed execution rather than per model run (a feed
fetching two run hours in one execution produces one `FetchRun`), and it is
written on the acquisition side where the collection key does not yet exist.

**A `no_data` or `failed` state** — deferred. A run that never opens has no row,
and a run that opens and stalls is closed by the quiet period with
`closed_by=quiet_period`, which is legible enough. Adding states before there is
a consumer that distinguishes them would be guessing.

## Consequences

- `FileIngestion.mark_completed` now does bookkeeping work. It is wrapped in
  `try/except` with a logged exception: a broken closer degrades run tracking,
  never file ingestion. A test pins that.
- The declared-set closer runs two set queries per completed file of a forecast
  collection. Both are prefix/`IN` queries on indexed columns and bounded to one
  collection and one reference time.
- `RunIngestion.file_count` is recomputed from `FileIngestion` on every arrival
  rather than incremented, so a re-ingest cannot inflate it.
- A DataFeed run whose declared set can never complete — a step the source
  stopped publishing — is closed by the quiet period instead, on weaker
  evidence. `closed_by` is what tells an operator which of the two happened.
- `GEORIVA_RUN_SETTLE_MINUTES` (default 20) is the quiet window.
- Nothing subscribes to the signals yet. `virtual_zarr`,
  `retain_latest_run_only` and the health panel are the intended first
  subscribers, each on its own decision.
- `CONTEXT.md`'s `FetchRun` entry is corrected: one per
  `(feed execution, collection)`, not one per feed execution.

## Amendment — ADR 0030 (Domain events)

`run_ingestion_closed` and `run_ingestion_reopened` now fire **after commit**
(`transaction.on_commit`), and pass the Domain event that was just written
(`RunIngestionClosed` / `RunIngestionReopened`) as the keyword argument `event`
beside `run`. Receivers written as `(sender, run, **kwargs)` keep working. The
`georiva-publisher-forti` plugin already subscribes to both; moving the signals
after commit is a live behaviour change for it, and a beneficial one — its
publish task reads the run, which is now guaranteed visible.

## Amendment — ADR 0036 (the public runs route)

`GET /api/runs/{catalog}/{collection}/` exposes a collection's runs and a `latest_complete` run to any forecast client
(issue #592). It is a dedicated route, not part of the STAC collection document: a run belongs to a GeoRiva
collection, while a STAC collection is a variable, so the run list would repeat on every variable.

- **Complete means closed**, whatever the closer. `closed_by` is reported with each run, and
  `?closed_by=declared_set,upload_session` narrows `latest_complete` to the strong evidence for a client that wants it.
  An unknown value is a 400.
- **A reopened run is incomplete again** until it closes, so `latest_complete` falls back to the previous closed run.
  `revision` and `version` tell a client that already loaded the run that it was republished. Serving the previous
  closed revision in the meantime is not done: the row keeps no snapshot of the earlier revision.
- **No complete run** is a 200 with `latest_complete: null`. A collection the caller cannot see is a 404, the same as
  anywhere else (`Collection.objects.visible_to`).

## Amendment — valid times belong to the runs route (issue #600)

`x-georiva.runs` in the EDR collection document carried every run with every one of its valid times. There is one
`Item` row per `(reference_time, time)`, so both the query and the body grew as runs × lead times — invisible only
because `retain_past_forecasts = False` leaves one or two runs standing. A collection that keeps its past forecasts
(WRF, 48 lead times, four runs a day, a month retained) is ~5,800 entries in a document that is `no-store` for private
collections and re-fetched on every model switch.

Both ceilings bound the *body*, so neither is a row count a client may raise at will; each run drags its every lead
time along. The bound and the answer are split between the two routes a forecast client already uses:

- **The EDR document carries a window.** `x-georiva.runs` is the newest `runs_limit` runs — five by default,
  `?runs_limit=N` to change it, capped at 20 — and reports `runs_limit` beside them so a client can tell a short
  list from a truncated one. The flat `extent.temporal.values` beside it was already the latest run only. A `related`
  link now points at the runs route, so a client that needs more can find it from the document.
- **The runs route answers for one run.** `?valid_times=1` adds each listed run's `valid_times`, and
  `?reference_time=<iso>` narrows the listing to the run the user picked — which is the one thing a viewer needed and
  previously had to download every run's every lead time to get. Asking for valid times also caps `limit` at 20,
  because a run carries its every lead time and that product — not the run count — is the body this is about: 200 runs
  of a 48-step model is ~9,600 timestamps, worse than what was reported. `reference_time` narrows the `runs` listing only,
  never `latest_complete`, exactly as `closed_by` touches only `latest_complete`; unparseable is a 400 and no match is
  an empty listing.

## Amendment — a settling session asks the upload closer again (issue #1075)

The upload closer was asked only when a file arrived, on the ground that the last file to arrive is the only moment
its condition becomes true. It is not: a person's batch can end with a file being **rejected**, or abandoned, after
its others were ingested. No file arrives after that, so the run waited for the quiet period.

`UploadSession.close_if_settled` now asks the closer, once the session's end is committed, about the open runs the
session's ingested files belong to (`run_closers.close_runs_fed_by`). The condition is unchanged: the session is closed
*and* every file it stored has ingested. So the reason for not closing on session completion still holds: a session that
settles before its files are ingested closes nothing, and the last of them to arrive does.

## Amendment — the declared set is the whole plan, and the end of a fetch asks too (issue #1074)

The declared-set closer read only the plan's `stored` and `skipped` rows. That was the whole set when it was written;
since #474 the Loader writes every row as `pending` first, so a run whose first file was ingested while the rest were
being fetched had a declared set of one and closed as `declared_set`. Each later file reopened and closed it again, and
`/api/runs/` offered a one-step run as `latest_complete`. Now:

- **The declared set includes the files a running fetch has not brought yet** (`pending` and `fetching` rows). Such a
  row counts only while its `FetchRun` is running: one left behind by a fetch that ended brings nothing.
- **A file being fetched again counts as still to come**, though an earlier fetch brought it. A run published again
  therefore closes once more, not once per file. The cost: two overlapping fetches hold a run open until both have
  passed it, even when the first brought everything.
- **The end of a fetch asks the closer** about the open runs it planned files of (`run_closers.close_runs_fetched_by`),
  however it ended: completed, stopped, cancelled, or declared dead by the recovery sweep. A plan can end with a file
  that failed, is not published yet or was never reached, and no arrival follows it. It is asked from
  `FetchRun._finish`, once the end is committed.
- **The quiet period waits for a running fetch**: one slower than the settle window is not quiet. It also waits for a
  failed ingestion with tries left, which the Sweep takes up again.

Unchanged: a file the fetch failed to bring is not waited for, so its retry (ADR 0031 §7) reopens the run, once. A file
that was fetched and whose *ingestion* fails for good stays in the declared set, and its run closes as `quiet_period`:
the run is short of a file it was promised.

## Amendment — a partly ingested file opens its run and has not arrived (issue #1074)

A file of which some was written and some was lost used to be `completed`, so it counted as arrived and a run could
close on evidence without the missing variable or step. It is now `failed` until an attempt ingests all of it. For the
run that means:

- **It opens (or reopens) the run**, since its data is served: a run with items and no row would be missing from
  `/api/runs/`. This is the one opener besides `mark_completed`; both go through `FileIngestion._record_run_arrival`.
- **It is not counted**: not in `file_count`, nor by any closer that asks which files arrived (`arrived_paths`). No
  evidence-based closer is asked when it lands.
- **A run short of it for good closes on quiet**, recorded as `quiet_period`. The quiet period waits
  while it has tries left, as for any failed file (the amendment above); a later attempt reopens the run.

## Amendment — a file fetched again counts once, and only a changed one reopens its run (issue #1074)

A file fetched again after it was ingested used to be left in `sources`, never read. It is now ingested if its content
changed, and otherwise deleted. For the run:

- **An unchanged file does nothing to its run.** Its ingestion stays completed, so it has arrived, and a run whose files
  are all unchanged is neither reopened nor closed again.
- **A changed file is pending again before the fetch counts it as stored.** The Loader compares it, rather than leaving
  that to the Bucket notification: otherwise the end of the fetch would find every file completed, close the run on its
  old content, and each notification would reopen it. A republished run closes once, when its last changed file is in.

## Amendment — *Keep the latest run only* waits for a complete run (issue #1079)

The Context names `retain_latest_run_only` as a consumer paying for the missing run boundary. It went on paying: it held
the run of the newest Item, so the first step of a new run deleted the whole previous one, and the collection served a
step or two until the new run arrived, or for good if it did not. Retention (`core/retention.py`) now reads this record:

- **The latest run is the newest closed one** that still holds an Item retention does not delete for its age. Runs older
  than it are deleted, complete or not, so one that arrives late goes at the next prune. Newer ones are arriving and
  are kept. While no run is closed, none is deleted. `closed_by` is not asked: a run closed on quiet counts, as it
  does for `latest_complete`.
- **A closed run lacking a declared file is not complete here.** A pull feed's run closes when its fetch ends, without
  the files that failed or are not published yet, so that nobody waits for them. One file of 41 would then replace the
  whole run before it. So a closed run does not count while a file its fetches declared never reached the bucket: a
  declared path no fetch has stored, or skipped as already there; nor while such a file, first stored after the run
  closed, has not been ingested and the run closed again with it. It is kept, and so is the newest complete run before
  it; older ones go. A path stored once that fails when fetched again is not lacking. A run no fetch declared (uploads,
  pushes, drops) is complete once closed. When runs close, `latest_complete` and every other reader are as they were
  (`run_closers.runs_closed_without_declared_files`).
- **A feed whose plan always holds a file that never comes has no complete run**, so this setting drops none of its
  older runs. They go only as their steps pass, where past forecasts are not kept; where they are, every run stays until
  the plan is put right.
- **A reopened run is incomplete**, so it deletes nothing until it closes again. What was deleted while it was closed
  stays *retired*: its closings say it was complete once, and the Sweep does not bring the older run back to be deleted
  again. A run that lacked a declared file at each closing never retired one.
- **A forecast a per-run product makes** has no `RunIngestion` rows (#1078), so its product's units say which run is
  the latest: the newest run held whose units have all ended, each with its output (`forecast_runs.whole_runs`). The
  first outputs of a new run delete nothing.
  - A unit that failed, or was never queued, lacks its output, and the run before stays until it is made. One that
    keeps failing keeps that run until a later run is whole.
  - A parked unit lacks its output only if its forecast was to give that day. A product may ask for three days of a
    forecast two days long, so a day past the run's last step is not waited for, provided the forecast holds that run
    whole by the rules above. The run's last step is that of the Variables the product reads: temperature may go on
    for days after rain ends. Nor is a day waited for whose first steps the forecast, still holding the run whole, has
    let go of for their age. A day in the middle of the run that could not be made is.
    A pushed or uploaded run that closed on quiet without the last files of a Variable the product reads is taken to
    end there, as the forecast itself takes that run for complete. A **harvested** run says more: closed by hand or
    on quiet with a Shortfall (ADR 0062), it is not whole, and a run made of it that lacks a day replaces none (#817).
    What can be made of it is made all the same.
  - Once the forecast holds nothing of the run, it excuses no missing day: a partial run does not become whole because
    its input was dropped. A run that was whole but for days past its forecast's end is then no longer known to be. It
    stays until the next whole run, one run too many at most times, and what it had replaced stays retired.
  - An output past its time, where past forecasts are not kept, is not asked about.
  - A run that is open again, or is being made anew, deletes nothing. What it had already replaced stays retired, so
    neither catching up nor a reader further down the chain takes those outputs for lost. An output of the older run
    that is still there is not withdrawn on that ground.
- **A collection with neither run records nor such a product** drops no run for another: none is known to be complete.
  Before, it held its newest run. No run arrives there: every forecast file ingested records its run. What is left is
  the outputs kept of a deleted product, whose newest run may have been half made; a collection last fed before runs
  were recorded, or before it was made a forecast; and what a deleted harvest feed left. If files come again, their
  first complete run replaces the older ones.
- **The two settings are independent.** *Keep past forecasts* says whether a step stays once its valid time has passed;
  *Keep the latest run only* whether an older run does. With both, the latest run is held whole, its past steps
  included, and STAC serves them. Before, the first setting switched the second off.
- **Area statistics follow the Items**: their sweeps ask the same rule (`retention.retained_items_q`), so what
  retention keeps keeps its statistics. They apply it only where retention prunes (`retention.is_prunable`): a harvested
  collection's Items keep their statistics, and have missing ones computed again, until the harvest deletes the Item,
  which takes its statistics with it.

A harvested collection is still pruned only by its harvest (ADR 0042 §14), which carries both settings out by this same
rule since #817: "the latest run" is the newest complete one there too, and must be one the harvest holds whole itself.

## Amendment — a variable's steps carry their data versions (issue #1080)

*2026-12-25.* Caches keep a texture only when its `v=` names the data as well as the render config (ADR 0021). A client
that writes its own texture addresses had no way to learn the data half without asking for each step's Item.

- **`?variable=<slug>` adds `data_versions` to each run** (and to `latest_complete`): one short string for each of
  `valid_times`, in the same order. A list beside the times, not objects in place of them, so a client that reads
  `valid_times` sees no change, and a run of 60 steps grows by under 1 KB. Without `variable` there is none: a step
  then has as many versions as it has variables.
- **It is computed from the asset's row by `data_version_token`**, as the addresses core writes and the version the
  tile server is told are. It comes from the query that finds the steps, so it costs no other.
- **A vector pair is two listings**, u's and v's, matched by valid time. Such a client already asks for both, to know
  the steps both hold.
- **The response is `no-store`.** Kept, it would name the version from before a correction. An old version draws the
  corrected data all the same, only uncached.
