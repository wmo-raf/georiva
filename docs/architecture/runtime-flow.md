# Runtime Flow — from schedule to served layer

How a file actually moves through GeoRiva at runtime: what triggers a fetch, what
fetches it, where it lands, and what turns it into a served layer or a derived
product.

The single most important structural fact:

> **Acquisition and ingestion are fully decoupled.** `Loader` never calls
> ingestion. The only thing joining the two halves is an object landing in a
> MinIO bucket.

That seam is why a file a push feed's sender delivers to the `incoming` bucket
enters exactly the same pipeline as a scheduled plugin fetch.

This document follows a **pull feed** — a source plugin's fetch. Two other ways
in are covered in the [architecture document](README.md): a **push feed**
(§3.2; its files join at Phase 3) and a **harvest** (§3.4; it indexes upstream
data in place and writes no file, so Phases 2–4 do not apply to it).

Related reading: [writing-a-source-plugin.md](../plugins/writing-a-source-plugin.md),
[download-dedup.md](download-dedup.md), ADR-0003 (acquisition model),
ADR-0008 (configurable derivation products), ADR-0066 (no staging tier),
ADR-0031 (fetch runs stop on source failures and retry their own plan).

---

## Overview

```
     ┌─ celery beat ─┐        ┌─ operator ─┐
     │  PeriodicTask │        │  "Run now" │
     └───────┬───────┘        └──────┬─────┘
             │                       │
             └──────────┬────────────┘
                        ▼
              run_data_feed_loader                    PHASE 1  scheduling
                        │
                        ▼
                   Loader.run()                       PHASE 2  acquisition
              (plugin code runs here)
                        │
                   bucket.save()
                        │
        ╔═══════════════▼═══════════════╗
        ║   MinIO notification → Redis  ║             PHASE 3  handoff
        ╚═══════════════╤═══════════════╝
                        ▼
                SOURCES / INCOMING                    PHASE 4
               process_incoming_file
                        │
                 IngestionService
                 COG assets, STAC Item + Assets  →  served layer
                        │
              items_published → the products reading it
                        │
                        ▼
           derived product units → outputs, also served
```

---

## Phase 1 — Scheduling

There is **one `PeriodicTask` per `DataFeed`**, not per collection
(`create_or_update_data_feed_periodic_task`, `sources/tasks.py`). It is created
or updated on every `DataFeed.save()` and on every collection-link save/delete,
and deleted with the feed. A finishing run records its stats without `save()`: the
feed it holds was loaded when it began, and must not set the schedule. The schedule
fires at the **shortest** effective interval across the feed and all of its links,
so no collection is starved. The task it fires is the feed species' `run_task_name`: `run_data_feed_loader` for a pull feed, `run_harvest` (on
`georiva-default`) for a harvest feed.

```
celery beat
  └─> run_data_feed_loader(data_feed_id)          queue: georiva-ingestion
        ├─ bail if not feed.is_active
        └─ first collection_link that is_due()    ← per-collection cadence gate
             ├─ data_feed.get_loader(collection).run()
             └─> continue_data_feed_tick(feed, rest, source_down_in)   queue: georiva-ingestion
                   same again for the rest, one collection per task
                   (once one run finds the source unavailable, the rest of
                    this tick are recorded as not attempted, not asked)
```

Two design points:

- **Feed-level task, link-level gate.** The task fires often (shortest cadence);
  each `link.is_due()` decides whether that collection actually runs.
- **One collection per task** (ADR 0068). Each next collection is enqueued
  behind the extractions the previous one set off, so a many-collection feed
  does not hold the single-process ingestion queue for its whole tick. Due-ness
  is asked again at each collection's turn. The cost: the cross-collection copy
  in `Loader._find_existing_catalog_path()` finds a sibling's file only while
  that file is still waiting to be ingested.

Other entry points into the same machinery:

| Trigger | Path |
|---|---|
| Operator "Run now" | `DataFeed.run_now()` → task_ferry `LoaderJob` with live progress |
| Management command / tests | `DataFeed.run_now(async_run=False)` → `Loader.run()` inline |
| Operator "Check for new files" | `DataFeed.check_new_files()` → `Loader.check_new_files()` — read-only, persists nothing |
| Per-file retry | `retry_fetched_file` task → `Loader.fetch_one()` |
| A run's own retry | `sweep_stale_fetch_runs` dispatches each run whose retry is due; the retry fetches the earlier run's failed requests (ADR-0031) |

---

## Phase 2 — Acquisition (`Loader.run()`)

```
Loader.run()
  └─ run_tracked(...)                               sources/fetch_run_spine.py
       ├─ FetchRun.begin()                          ← the run row, with a heartbeat
       ├─ Loader._walk_plan(fetch_run)
       │    ├─ fetch_strategy.connect()
       │    ├─ requests = plan_requests(...)        ← the earlier run's failed requests
       │    │                                         on a retry; else the plugin's
       │    │                                         generate_requests_for_collection()
       │    ├─ one PENDING FetchedFile per request  ← the whole plan, before any fetch
       │    ├─ triage each request:
       │    │    ├─ already in this collection's sources path? → FetchedFile.mark_skipped()
       │    │    │    (unless its ingestion failed for good and it is time to ask for it again)
       │    │    ├─ a sibling holds it, same content asked?   → bucket.copy(), no download
       │    │    └─ otherwise                                 → queue for fetch
       │    └─ for each queued request:  _fetch_and_store()
       │         ├─ fetch_strategy.fetch(request, temp_path)
       │         ├─ _validate_file()                ← generic: exists, ≥1000 bytes
       │         ├─ data_source.post_process_fetched_file()   ← plugin hook
       │         ├─ bucket.save(storage_path)       ← THE HANDOFF
       │         └─ _take_up_again(storage_path)    ← ingested, or failed, before: an unchanged
       │                                              copy is deleted, any other set to be ingested
       │       (raises RunStopped on a SOURCE failure, or after a run of
       │        consecutive TRANSIENT ones — the circuit breaker)
       └─ settle: mark the run and its unfetched rows, disconnect, remove temp,
                  data_feed._update_run_stats(result, collection)
```

`FetchRun` / `FetchedFile` are the acquisition audit trail (ADR-0003). A run is
per `(feed execution, collection)`. Its lifecycle belongs to the run-tracking
spine (`run_tracked`), which a harvest's loop shares. Each `FetchedFile` stores
the serialized `FileRequest` as `request_payload`, which is what makes a
single-file re-fetch, and a run's retry of its own plan, possible later.

A run that stops is marked failed with the reason, its remaining rows are
marked not attempted, and it is given a retry time; the retry repeats only the
failed requests (ADR-0031). A running run beats a heartbeat, and
`sweep_stale_fetch_runs` interrupts one that has gone quiet. An operator's
cancel is recorded on the run and asked by the loop between files
(`result.stop_if_cancelled()`): the run ends cancelled, with no retry. The loop names its
stages (planning, fetching) on `result.progress`, shown on the run's page.

Every fetched file lands in the **SOURCES** bucket, whatever products read its
collection: there is no staging tier (ADR-0066 §8).

Storage path is `{org}/{catalog}/{collection}/{filename}` — built from
`catalog.storage_prefix`, never from anything the plugin or the remote server
supplies — with `build_filename()` prefixing `GR--<reference_time>--` when the
request carries a `reference_time` (`Loader._get_storage_path`). This is flat
per collection; the time-partitioned layout is the *asset* path written later
by ingestion.

---

## Phase 3 — The handoff

The object write raises a MinIO bucket notification, which is pushed onto a Redis
list:

| Bucket | Redis key | Consumer | Task dispatched |
|---|---|---|---|
| `incoming`, `sources` | `georiva:minio:events` | `minio-consumer` | `process_incoming_file` |

The consumer is a `blpop` loop run as a management command
(`ingestion/consumer.py`). There is **no HTTP webhook endpoint** — the
transport is Redis, not MQTT and not HTTP.

Plugin fetches land in `sources`, never in `incoming`. `incoming`
is where a push feed's files arrive, and it is not an open drop zone: the
consumer admits a file only when one of that feed's senders wrote it, or
GeoRiva wrote it for a person uploading in the admin. Anything else is moved
to the quarantine bucket (ADR-0034). An admitted file then takes Phase 4a like
any other.

---

## Phase 4a — Publishing (SOURCES → served layers)

```
process_incoming_file(file_path, origin_bucket)     queue: georiva-ingestion
  └─ FileIngestionJob  →  JobHandler.run(job)       (in-place, not re-enqueued)
       ├─ acquire the FileIngestion distributed lock
       ├─ IngestionService.process_file()
       │    extract → clip → write COG
       │    → create STAC Item + Assets
       ├─ mark FileIngestion completed or failed     (partly ingested is failed)
       └─ once completed is committed: archive the source where the catalog asks, then delete it
```

The source is settled last on purpose. A worker killed in between leaves a file too many, which the sweep archives and
deletes, never a row waiting for a file that is gone. A failed file keeps its source.

The job runs synchronously inside the worker that received the task — it is not
re-enqueued — so the task_ferry state machine and Redis progress work without
spawning a second task (`process_incoming_file`, `ingestion/tasks.py`).

Values are written in the Variable's source unit; nothing is converted on the
way in (ADR-0046). No PNG texture and no JSON sidecar is written (ADR-0021,
ADR-0024).

---

## Phase 4b — Derivations an arrival triggers

```
IngestionService.process_file()          a file ingested: once per collection it wrote
Harvester                                a harvest: once for the Items it indexed or re-synced
harvest/materialize.py                   once per harvested asset made local
  └─ on commit: items_published(collection, items)       ingestion/domain_signals.py
       └─ processing.products.on_items_published
            └─ on_published(collection, items)
                 └─ the units of each live derived product reading that
                    collection, one task each on georiva-processing
                    → outputs published
```

The raw collection is served whether or not a product reads it; a product's
outputs land in collections of their own.

---

## Phase 5 — Recovery

Ingestion tasks use `max_retries=0` by convention. Recovery is by periodic sweep
rather than Celery retry:

| Task | Queue | Role |
|---|---|---|
| `sweep_unprocessed` | `georiva-default` | Reset stale locks, re-scan `incoming`/`sources` for files with no completed ingestion or written again since it, archive and delete sources a completed ingestion left, retry failures (partly ingested files included) |
| `sweep_stale_fetch_runs` | `georiva-default` | Interrupt fetch runs whose heartbeat stopped, and dispatch each run whose retry is due |
| `sweep_derivations` | `georiva-default` | Queue derivations whose inputs changed or became ready, failed ones due a retry, and units that never ran (a lost arrival) |
| `close_quiet_run_ingestions` | `georiva-default` | Close a model run nothing has arrived for |
| `record_overdue_push_feeds`, `reject_abandoned_deliveries` | `georiva-default` | Push-feed housekeeping |
| `cleanup_archives` | `georiva-default` | Age out archived files |
| `prune_ingestion_logs` | `georiva-default` | Trim ingestion history |
| `celery.backend_cleanup` | `georiva-default` | Celery's own: once a day, delete task results older than a day |

This also explains why the loader's time window is derived from **ingested items**
(`Collection.get_latest_item_date()`) rather than from fetched files: a file that
downloads but fails ingestion leaves the window un-advanced, so the next loader
run re-offers it. Failure is self-healing at both layers.

---

## The `Loader`, specifically

`Loader` (`sources/loader.py`) is core's acquisition orchestrator — one
instance per `(DataFeed, Collection)` pair, built fresh for each run and thrown
away. Plugins never construct or subclass it; `DataFeed.get_loader(collection)`
does that.

It holds the three collaborators and owns the loop between them:

```python
Loader(
    data_source = feed.get_data_source(collection),  # WHAT to fetch  (plugin)
    collection  = collection,                        # WHERE it belongs
    data_feed   = feed,                              # audit trail
)
self.fetch_strategy = self.data_source.fetch_strategy()   # HOW to fetch
```

It instantiates the fetch strategy itself — which is why a
`BaseDataSource` assigns the strategy **class**, not an instance.

What the Loader owns, and a plugin therefore does not:

- **Temp directory** — `mkdtemp` under `GEORIVA_TEMP_DIR`, removed when the
  run settles.
- **Storage paths** and the `GR--` reference-time filename prefix.
- **Where files land** — the `_bucket` property: the sources bucket.
- **Dedup** — `_already_exists` (same collection) and
  `_find_existing_catalog_path` (sibling collections that fetched the same
  content, satisfied with a server-side `bucket.copy()`).
- **Generic validation** — file exists and is ≥1000 bytes; an `expected_size`
  mismatch only warns. Format-specific validation belongs in
  the plugin's `post_process_fetched_file`.
- **Persistence** — `FetchRun`, `FetchedFile`, and the feed's run statistics.
- **Stopping and retrying** — the circuit breaker, the run time limit (reached,
  the run completes with what it fetched and its retry fetches the rest), and the
  retry of a run's own plan.
- **Pacing** — a source's `request_interval` is waited between fetches, and a
  429 is waited on (its `Retry-After`, capped) and asked again a few times before
  it stops the run.

Entry points:

| Method | Behaviour |
|---|---|
| `run(dry_run=, max_files=, skip_existing=)` | Full run — triage, fetch, store, record |
| `check_new_files()` | Read-only; returns `CandidateFile(filename, storage_path, exists)`. Persists nothing, never connects the fetch strategy |
| `fetch_one(request)` | Single file, unconditional (no skip-existing). Backs per-file retry |

It is also a context manager (`__enter__`/`__exit__` connect/disconnect plus temp
cleanup), though `run()` manages that itself.

`run()` stops at `bucket.save()` and returns a `LoaderRunResult` (counts, errors,
`stored_paths`, and a `status` of `success` / `partial` / `failed` / `empty` /
`queued` — the last when an asynchronous source has accepted requests it has
not served yet).

> **Gotcha for plugin authors:** after `post_process_fetched_file` returns, the
> Loader mutates the request — `request.filename = new_filename or request.filename`
> — *before* computing the storage path. The filename you return
> is the one that lands in the bucket and the one the format plugin will parse.

---

## Where plugin code runs

Out of this entire diagram, a source plugin executes in exactly two places, both
inside Phase 2:

1. `generate_requests_for_collection()` — deciding what to fetch.
2. `post_process_fetched_file()` — massaging each file before it is stored.

Everything after the bucket write belongs to core. If a plugin finds itself
wanting to create STAC Items or dispatch tasks directly, it is on the wrong side
of the seam — the answer is almost always a derived product instead.
