# GeoRiva

A platform that ingests gridded raster data fetched from external sources or sent to it, processes it into cloud-optimized
formats, and indexes it as STAC-compliant catalogs for African National Meteorological Services.

## Language

### Data tiers

**Published**:
Product-grained, **served** STAC data — the `core` `Collection`/`Item`/`Asset`. "Served" always means
Published. A published `Item` is one row per timestep, in a plain table (ADR 0047). Every feed ingests straight to
Published, raw data included; a Derivation reads its inputs from Published too. There is no staging tier (ADR 0066 §8).
A Published `Collection` carries a `visibility` (`public | private | internal`) — see **Visibility tier**.
_Avoid_: Processed tier, Analysis-ready (as a tier name — those are MinIO buckets, not tiers); Staging (removed)

**Grid**:
Where a raster's cells are: its outer edges in its own CRS, and how many cells it has each way. It is the `Asset`'s. An
`Item`'s bounds cover all its Assets, and it says a grid only where they share one (`core/grids.py`).
_Avoid_: the Item's grid (where its Assets may differ), extent (the area in longitude and latitude)

**Orphan object**:
An object in the assets bucket that no live `Asset.href` names. Published asset objects follow their rows out once
the delete commits (ADR 0032), so orphans come only from what that misses: a deletion chunk that ran out of retries, a key
spared by the guard's 60s margin, an href rewritten in place by re-derivation, or objects left behind before ADR 0032.
`cleanup_asset_orphans` sweeps them by hand, those of a deleted collection too, once they are a day old.
_Avoid_: orphaned, stale asset

**Intermediate product**:
A derived product that is itself an input to a further Derivation (e.g. an anomaly feeding the Combined Drought
Indicator). Lives in **Published** as a normal `core.Item`/`Collection` with `visibility=internal`. Internal collections are read freely by the engine
but never served — on any plane, to anyone, signed in or not.
_Avoid_: pre-final artifact, internal staging

### Derivation & lineage

**Derivation**:
The **write-side** act of transforming Published inputs into Published products and persisting the
result. "Derivation = analysis you persist." Distinct from read-side **Analysis** (compute-on-read, not persisted).
Performed by the Derivation Engine in the `processing` app, never in `analysis`.
_Avoid_: processing (as a synonym for the phase), import, analysis (for the write-side act)

**DerivationLink**:
A lineage edge recording that one Published `Item` (`derived_item`) was derived from one input `Item` (`source_item`).
One row per (output, input) edge, tagged with the product's engine type, its digest and an input hash. Item-level granularity. Lives in
the `processing` app, written by the engine. Descriptive provenance — **not** an execution plan.
_Avoid_: provenance link, lineage record (as model names), derived_from (as a model name)

**Retraction**:
The engine withdrawing a derived Published `Item` because its unit is no longer ready — typically because an input was
deleted. The item is deleted (its files follow, ADR 0032), the `DerivationRun` parks as `not_ready`, and the attempt
records outcome `retracted`. A derived item exists only while its unit is ready (ADR 0041).
_Avoid_: unpublish, invalidate (invalidation re-runs a unit; retraction is one possible result of that re-run)

### Derivation engine

**Derivation Engine**:
The generic, domain-agnostic orchestrator in the `processing` app — the write-side counterpart of the Loader. Owns
the run loop: enumerate units → resolve inputs → check readiness → compute → write asset → register Published
items/assets → write DerivationLinks → emit events → idempotency/versioning. Knows nothing about climate semantics
(seasons, baselines, indices). It runs one thing only, a **Derived product** (`run(product, selector)`), whether a
unit is queued by an arrival, a closed run, a sweep or a person (ADR 0066).
_Avoid_: processing engine, pipeline engine

**Process**:
One operator a workflow calls by id — `reduce_dimension`, `slot_anomaly`, `threshold_areas`. A standard openEO
operator keeps openEO's description, with GeoRiva's own implementation; GeoRiva's own are registered with the
`@process` decorator, which reads a label, a group, what it accepts and produces, unit rules and a `version` from the
function. A process computes and has no side effects: only the engine writes. Core ships the library; a plugin may
add processes from its `processes` module (ADR 0066 §2–§5).
_Avoid_: operator (alone), recipe (removed), UDF (`run_udf` is never registered)

**Workflow**:
An openEO process graph — the chain of **Processes** a **Derived product** runs, as JSON. A workflow file in core
or a plugin is template material only; each product owns its own copy, so editing one product rebuilds no other.
There is no shared, named workflow object (ADR 0066 §4).
_Avoid_: pipeline, chain (that is the order products read each other in), recipe

**Derived product** (`processing.DerivedProduct`):
A **Workflow** plus its bound arguments, **Run mode**, **Variants** and outputs, configured by a user and owned by
an organisation — not by a feed or a catalog. It reads Published collections its organisation can see, from any
feed. Its output Collections are provisioned when it is published; each is written by this product only, and is
marked with it (**Provenance**). Editing a live product makes a draft; the live version runs until the draft is
published or discarded. Its **digest** (canonical graph, fixed arguments, each process's id and `version`) decides
what is stale. Engine-side it is named `product:<pk>` (its `engine_type`), the value runs and links carry
(ADR 0066 §7–§14).
_Avoid_: recipe, Derived Product Definition (both removed), DerivedCollection (a product is not a collection)

**Product template**:
A ready-made **Derived product** a plugin (its `product_templates` module) or core offers. Accepting one copies it
into a product the user owns; a template never runs, and changing one changes no product made from it. A template
may name others it needs (a normal before its anomaly), which the wizard offers to make first. Domain-specific
templates live in the plugin of their source (ADR 0066 §1, §5, §6).
_Avoid_: product definition, blueprint, recipe

**Run mode**:
What a **Derived product**'s unit is, and when one runs. Each unit makes exactly one output Item.
`fixed`: the product's fixed range (a 1991–2020 baseline), run when published or by hand. `per_run`: one closed
forecast run × one forecast window, run when the run closes. `per_arrival`: one new period of an input (with an
optional lookback window of periods), run when the period arrives (ADR 0066 §9).
_Avoid_: trigger mode (the removed definitions' `event | scheduled | manual`), schedule

**Held back**:
What a live **Derived product** is while a product it matches period to slot (an SPI to its fit) is published with
another lookback than its own: its units are not run and its outputs stand, until both have one lookback again. Then it
catches up with what it missed. Not a state anyone sets, unlike paused: it is worked out each time (ADR 0066 §9).
_Avoid_: paused, blocked, on hold

**Variant**:
A list-valued argument of a **Derived product** that multiplies its units — one unit per value. A variant that decides
the output's time (a calendar slot, a forecast window) makes Items in one collection; any other (absolute and relative
anomaly) makes a separate collection per value, named `<slug>-<value>`. The product records which; the wizard decides.
A list of levels for one output (thresholds) is an argument, not a variant (ADR 0066 §10).
_Avoid_: dimension, parameter sweep

**Origin** (`DerivationRun.origin`):
An opaque, nullable, indexed grouping key stamped on each `DerivationRun` with the **Derived product** that queued it
(`product:<pk>`). The engine stores and indexes it but never interprets it; a product's Runs tab and the Failures
page join product → runs by it. An engine-internal re-run (sweep, invalidation) passes no origin, so it never clobbers
the product's stamp.
_Avoid_: a hard `FK(DerivationRun → DerivedProduct)`

**Production Unit**:
The atomic, opaque, hashable coordinate the engine iterates over — one unit produces one output Item. Its
**semantics are owned by the Derived product's Run mode and Variants**, not the engine (`{product, run, window}`,
`{product, period, …variant values}`); the product maps a unit onto its output Collection and Item time; the engine
treats it only as an idempotency key.
_Avoid_: target slice, slice, tile (as the model name)

**DerivationRun**:
The per-Production-Unit tracking record for one engine execution — the write-side analogue of `FileIngestion`. Serves
three roles: distributed **lock** (prevents two workers computing the same unit), **state machine** (`pending → running
→ completed / failed / skipped / not_ready`, the only record of a failed/in-progress unit since those produce no
Published item; `skipped` is an idempotent no-op, `not_ready` a unit whose inputs are not there yet), and **monitoring**
surface. Carries the product's engine type and digest (`engine_type`, `digest`), serialized `unit_key`, `input_hash`,
timing, error, and an FK to the produced item. A unit whose worker is lost three times in a row ends `failed` (ADR 0071). Lives in the `processing` (engine) app, **not** the data layer — it is engine bookkeeping, while `DerivationLink` and Items survive.
_Avoid_: DerivationLog, RecipeRun, ProcessingRun

### Pipeline phases

**Fetch**:
Pulling data from an external source into MinIO. The DataFeed/Loader is responsible for this phase.
_Avoid_: ingest (for this phase), harvest (that copies an index, not bytes — see **Harvest**)

**Ingestion**:
Processing a file already in MinIO into STAC items and assets. The IngestionService is responsible for this phase.
_Avoid_: processing, import, fetch (for this phase)

### Forecast time

**Run hour**:
The initialisation hour of a forecast model cycle (00/06/12/18Z). A feed selects which run hours to fetch.
_Avoid_: cycle (in code), run_time (for the hour alone)

**Step**:
Forecast lead time in hours from the run hour; a step's valid time = run time + step. Step spacing may be
non-uniform across the forecast range (e.g. ECMWF IFS: 3-hourly to 144h, 6-hourly beyond).
_Avoid_: forecast_hour (in new code), timestep (for lead time)

**Time statistic**:
What one value of a Variable is over time, declared on the Variable (ADR 0051): the statistic —
`instant` (the field at its time), or a `sum`, `mean`, `max` or `min` — and, for a statistic, its window: since the
run started (`run_start`, a running total such as ECMWF `tp` or AIFS `*_run_total_*`), over the interval before
each step (`preceding_interval`, such as CHIRPS daily rainfall), or since its last reset (`since_reset`, a total that
starts again every `statistic_reset_hours` of the run, as NOAA's GFS and GEFS write rain every 6 h). A source that
names a statistic and not its window is asked about, never guessed. A statistic's window is empty
at its run's first step, so **a non-instant Variable has no lead-0 step**: it is never written, by a harvest or an
ingestion, and is not expected for a run to close. The rule applies only to a step of a run. The source sets it when
the Variable is created — a store array's `step_type`, GRIB's `stepType`, NetCDF's `cell_methods`, a plugin's
collection definition — and after that the operator's value wins; a source that disagrees is logged, naming the
Variable. Default `instant`.
_Avoid_: step type, accumulation flag, cell method (for the Variable's own declaration)

### Pipeline records

**FetchRun**:
The record of one collection's share of an automated DataFeed execution. Created at the start of the run — before any
files are fetched — to enable real-time monitoring. One `FetchRun` per `(feed execution, collection)`: `LoaderJobType`
loops the feed's collections and `Loader.run()` runs each inside its own `FetchRun`. The run's lifecycle (begin, stop,
finish, retry, events) belongs to the run-tracking spine, not to the loop that runs inside it: the Loader's file loop,
or a Harvest's (ADR 0042). It carries a `collection` FK, which scopes its retry; the FK is null on runs that
predate it or whose collection was since deleted. A per-file re-fetch — the only thing that needs it — then recovers
the collection from `FetchedFile.file_path`'s third segment; a run's own retry does no such recovery.
Status: `running → completed / failed / cancelled / interrupted` (`interrupted`: its worker was stopped mid-run, or
crash recovery found it gone). `completed` means the run walked its whole plan, however many files failed, or as much of it as its time
limit allowed; `failed` means it **stopped
early** — on a `source` failure, on `GEORIVA_FETCH_CIRCUIT_BREAKER_THRESHOLD` consecutive `transient` ones, or on an
exception — with `error_message` `Stopped: <reason>` (ADR 0031). `cancelled` means an operator
cancelled it, or the job running it: it stopped at the next file, or a harvest's next item, what it had stored or indexed
stays (a harvest withdrew nothing), and it is not retried. While it has yet to hear, it is `running` with
`cancel_requested_at` set, shown as "Cancel asked for". When a run stops because the source cannot serve it,
the feed's other due collections that tick get a run that is `failed` at once, "not attempted", with no plan. Success
vs partial outcome is derived from `FetchedFile` children, not stored on the run itself.
_Avoid_: DataArrival, LoaderRun, DataFeedRun

**FetchedFile**:
Per-file acquisition record within a `FetchRun`. The run's whole plan is created up front, one row per request with its
`request_payload`, before any file is fetched; the Loader then walks each row. One row per file per run (enforced).
Status: `pending (shown as "Waiting") → fetching → stored / skipped / failed / not_published`. Skipped files (already
exist in storage) are their planned row marked `skipped`. A `not_published` row is a **Not published yet** file. No row outlives its run as `pending`, nor as `fetching` under a run that
stopped: those become `failed` ("not attempted" / "interrupted") and are retryable. (A `queued` fetch result still
leaves its row `fetching`; that path is unreachable today.) A `failed` row carries its **Failure scope**. Linked to
`FileIngestion` via `file_path` — there is no FK.
_Avoid_: FetchResult (that is a transient in-memory dataclass, not a model)

**Failure scope**:
What a failed fetch means for the rest of its run. `file`: definitive, and about this file only (a 404, a size
mismatch, a download that fails validation). `transient`: ambiguous (a timeout, a connection dropped mid-transfer, a
5xx that outlasted the HTTP retries); also any failure nobody classified. `source`: the source as a whole cannot serve
us (the host does not resolve, refuses the connection, answers 401/403/429 or a 503 with `Retry-After`), or our side
cannot accept the file (a storage write or local disk error). `not attempted`: on `FetchedFile` rows only, the run
ended before reaching it. Set by the fetch strategy on a failed `FetchResult` (with `retry_after` when the source sent
`Retry-After`), by the Loader for what fails after the download, and persisted as `FetchedFile.failure_scope`.
_Avoid_: error type, failure kind, severity

**Not published yet**:
A file a source failed to fetch, and says its upstream has not put out yet: before its release date, a 404 is the
upstream not having it, not anything being wrong (ADR 0070). The source says so through `BaseDataSource.not_published`,
asked for `file` failures only. Its `FetchedFile` row is `not_published`, counted in `FetchRun.files_not_published`; it
is not failed, not retried (the next run plans it again) and does not count against the feed's health. Past its release
date the source says nothing, and the same 404 is a failure.
_Avoid_: missing, unavailable, late (late is a failure)

**Retry lineage**:
The chain of `FetchRun`s that carry one run on, each linked to the one it retries by `resumed_from`. Any run that ended with failures (`failed`, `completed` with a `failed` row, or
`interrupted` when its worker died or was stopped; never a clean or `cancelled` one) is given `retry_due_at`: 5, 15, 45 and 120 minutes
after it finished by how many retries were used before it, with a source's `retry_after` as a floor. One recovery sweep dispatches each due run the
way its feed retries: for a file feed, a system job for that run's collection; for a harvest, its own `run_harvest`
task. The retry is a new run whose plan is the earlier run's `failed` rows, the same reference time and not whatever the
source now calls latest; with no plan, or a row lacking its `request_payload`, it asks the source again. A row whose
file a later run of the collection has fetched since is left out. Capped at
`GEORIVA_FETCH_RUN_MAX_RETRIES` (4), shared with crash recovery; the count starts again at a run cut at
`GEORIVA_FETCH_RUN_MAX_SECONDS` part way through its plan, whose unreached files (`not attempted`) its retry carries on
with. A file feed's retry is independent of the regular
schedule: neither holds back the other, and `skip_existing` settles any overlap. A harvest's retry repeats its whole
window, so one that a later completed harvest of the feed has superseded is dropped: no retry is due, and it is not
parked. So is the retry of a run whose collection was removed, or whose failed files were all re-fetched by hand. A
retry that finds nothing to fetch is still a run. Storage names predate the term: the link is the `resumed_from` field (reverse `resumes`) and a retry job carries
`resume_of_run`. They mean retry; renaming them would be a migration for no behaviour.
_Avoid_: auto-resume, resume

**Parked run**:
A run that ended with failures at the end of its **Retry lineage**: nothing retries it. Marked by `FetchRun.parked`; its
`retry_due_at` is empty, as a clean run's is, and that of a run whose retry was dropped. Its feed shows the **Gaps**
health chip for 48 hours, or until its failed files are re-fetched by hand.
_Avoid_: abandoned run, dead run

**Delivery**:
One file arriving into a push feed's area of the `incoming` bucket (ADR 0034). From a machine sender (matched by the
Bucket notification's `principalId`), from a person on the feed's page, or found by the Sweep. Status:
`received → accepted / rejected`. An accepted delivery hands off to ingestion and its outcome stays on the linked
`FileIngestion`; a rejected one carries its reason, and its file sits in the quarantine bucket until it is retried
or expires. Starts its own Correlation.
_Avoid_: upload, drop, UploadedFile, arrival

**UploadSession**:
A person's batch of deliveries on a push feed's page. Owned by `push_feed` + `user`. Status:
`active → completed / failed / cancelled`. Settles once none of its deliveries is still `received`: `completed` when any
was accepted, `failed` when none was. That their files arrived, not that they were ingested. Settling asks again whether
the model runs its files fed are complete.
_Avoid_: DataArrival, upload batch, upload job

**FileIngestion**:
The per-file record of processing a single file from MinIO into STAC items and assets. Owns the distributed lock,
state machine, and retry logic for that file. Created directly by the MinIO consumer (bucket event) or by the
sweep task — with no reference to any acquisition record. Carries a `collections` M2M populated immediately after
collection resolution (before per-collection processing begins), so failed runs are still collection-trackable even
when no Items are created. Summary fields populated on completion: `variables_discovered` (int),
`valid_time_start` (datetime), `valid_time_end` (datetime), `timestep_count` (int), `reference_time` (datetime).
One file is not one Item: a file of several steps fills several Items, and several files (one per variable) may fill
one. `Item.source_file` (`"{bucket}:{file_path}"`) names only the last file that wrote the Item. The data of a file is
the assets of the Variables it wrote in its run, each at the valid times it wrote it at (`WrittenVariable`, one row per
file and Variable; asked through `FileIngestion.live_items()`), even where a later file wrote the same ones over;
when a completed file has none left, it has **lost its data** (`lost_its_data`) and is ingested again, unless forecast
retention removed them. A file that rightly wrote nothing has lost nothing.
`completed` means the whole file was ingested. A file of which a step, a variable or a collection was lost is **partly
ingested**: `failed` with items to its name, its source kept, retried by the Sweep like any failure, and not yet
arrived in its model run (ADR 0026). What the file simply does not hold (one file per variable, no step 0 of an
average) is no loss: the file completes, and `not_held` lists it for the operator. A file holding nothing asked of it
fails.
A key written again after its file ended is one more ingestion of the same record: always after a failure, always for a
file sent to `incoming`, but for a file fetched into `sources` only when its content changed (`read_digest`); an
unchanged one is deleted from the bucket.
_Avoid_: IngestionLog

**RunIngestion**:
The per-run record of one model run arriving into one collection — one row per `(collection, reference_time)`, forecast
collections only (ADR 0026). Where `FileIngestion` is one *file* arriving, this is one *model run* arriving. Opens on
the first `FileIngestion` reaching `completed` for that key, from inside `mark_completed` (the sole writer of
`completed`, and a bulk `update()` that emits no `post_save`), or on a partly ingested one, which is not counted as
arrived. Status: `open → closed`, and **back to `open`** on any
later file for the same key, bumping `revision`. Closed by whichever signal its arrival route has, recorded in
`closed_by`: `declared_set` (a pull feed: every key the Loader planned and can still bring has arrived, asked when a file
arrives and when a **FetchRun** ends; a push feed: `files_per_run`
accepted deliveries from its machine **Senders** for the reference time have ingested; a person's upload never counts —
ADR 0034), `upload_session` (every feeding `UploadSession` is closed and all its accepted deliveries have ingested),
`quiet_period` (the safety net for whatever does not add up, and sweeps), `manual` (an operator closed it from the run's
page), `store_held` (a harvest of an **Upstream store**, which writes no `FileIngestion` and so opens the run itself on
its first **Held step**: every mapped Variable holds every step of the run's expected steps it has — all of them for an
`instant` one, all but the first for one whose **Time statistic** is a statistic (ADR 0051); a **Fixed field** at its
first Held step only; a vector where both its parts are. Which steps, not how many: a step held past the run's expected
length gets a row but cannot stand in for a missing one; a closed run is not asked about again until an operator's "Run
now" re-checks the window, and reopens if a step has gone — ADR 0044 §6). A store's run has no `last_file_at`, so quiet
never closes one with holes.
Exposes `version` = `ref_epoch_seconds × 100 + revision`. Emits `run_ingestion_closed` / `run_ingestion_reopened` from
`ingestion/domain_signals.py`.
_Avoid_: cycle, ModelRun, RunArrival, DataArrival

### Traceability

**Domain event**:
A durable, append-only, tenant-owned fact written at the moment a pipeline transition happens, in the same database
transaction as the state change it describes (ADR 0030). The truth for *history*; the run rows stay the truth for
*current state*.
_Avoid_: event (bare), audit log, activity, history row

**Shortfall** (`RunIngestion.shortfall`):
Why an open run is not whole: for each Variable that is short, the leads it is expected at and has no row for. A
store harvest records it for every run it judges (ADR 0062); empty once the run is whole, or once every step of it is
past where past forecasts are not kept. A run closed by hand while short keeps it.
_Avoid_: missing files, gap report

**Stuck run**:
An open store run that still has a **Shortfall** once a newer run of its collection has begun. Upstream has moved on,
so waiting will not close it: a Variable is expected at a step the store does not hold (a wrong **Time statistic**),
or a step never came or has gone upstream. The newest run is never Stuck.
Its Feeds card and rhythm band say so and link to its page, which shows why (ADR 0062).
_Avoid_: stalled run, hung run

**Run row**:
A tracking record that is a lock and state machine — `FileIngestion`, `RunIngestion`, `FetchRun`, `DerivationRun` —
overwritten in place. Authoritative for current state where it and an event disagree.
_Avoid_: event, log

**Correlation**:
The id shared by everything one arrival set in motion. The first event of a chain sets it; downstream events copy it.
_Avoid_: trace id, request id, chain id (in code)

**Caused-by**:
The pointer from a Domain event to the event that directly triggered it. Gives causality within a Correlation.
_Avoid_: parent, trigger (for the pointer)

**Actor**:
Who or what caused the event: `user:<id>`, `celery`, `sweep:<name>` or `system:<name>`.
_Avoid_: user (when it may be automation), source, author

**Domain signal**:
A Django signal other apps subscribe to for a pipeline transition (`run_ingestion_closed`, `unit_completed`). Fires after
commit and carries the Domain event just written.
_Avoid_: event, hook

**Live update**:
An ephemeral message published to the Redis channel behind the SSE activity stream. Never persisted. (Module
`ingestion/live_updates.py`.)
_Avoid_: event, SSE event, ingestion event

**Bucket notification**:
The object-storage message MinIO pushes onto a Redis list when an object lands, consumed by `minio-consumer`.
_Avoid_: MinIO event, webhook, event (bare)

### Triggers

**Feed**:
A catalog's single route in: a **pull feed** or a **push feed**, never both, and at most one (ADR 0034). Nothing
reaches a catalog except through its feed. The admin lists every feed on one **Feeds** page, each tagged Pull, Push
or Harvest; the kind is chosen only when a feed is added, on the Add Data chooser (#939).
_Avoid_: source, channel, route (for the record)

**Feed page**:
A feed's own page in the admin, one shell whatever its kind (ADR 0060). It has a header that says what the feed's
card on the Feeds listing says, and why its health is what it is. Below that is a strip of tabs, each with its own
address. Four tabs are common: Activity (Runs, or Deliveries for a push feed), Collections, Derived products and
Settings. After Activity sit the tabs only one kind has: Ingestions, or Upload and Senders; a Harvest feed, which fetches no files,
has no Ingestions tab. The Collections tab shows the collections the feed fills, not a derived product's output in the
same catalog, and changes nothing; they are changed on the Collections step of its Settings (ADR 0061). The page opens on its Activity tab.
_Avoid_: feed dashboard, feed detail (for the whole page)

**DataFeed** (pull feed):
A configured automated data source — what to fetch, how often, and from where. Creates `FetchRun` records on a
schedule via the Loader. Called a *pull feed* in the UI; the code keeps `DataFeed`.
_Avoid_: data source, loader config, plugin (when referring to the configured instance), PullFeed (in code)

**PushFeed** (push feed):
A catalog's "files are sent to us" route (ADR 0034). Describes one file shape — `is_forecast`, `valid_time_format`,
`files_per_run` (default 1), and for a forecast its **Run time source** — and an optional `expected_interval`. Its files
arrive as **Deliveries** from its **Senders**. **Overdue** once its last accepted delivery is older than
`expected_interval` — or, with no delivery yet, once that long has passed since the interval was set.
_Avoid_: drop zone, manual upload, upload config, inbox

**Run time source** (`PushFeed.reference_time_source`):
Where a forecast push feed's files state their model run time when a file's name carries no `GR--` prefix: `auto`
(the format plugin's own checks), `attribute:<name>`, `variable:<name>` or `filename:<pattern>`. The first that
says one wins — the prefix, then the feed's source — and a source the feed names is never followed by `auto`. A
forecast file that states no run time is **refused**, naming everything that was tried (ADR 0056).
_Avoid_: reference time format, run time guess

**Sender**:
Who may deliver to a push feed. A **machine sender** is a MinIO user GeoRiva creates for the feed, allowed only
`PutObject` under `incoming/<org>/<catalog>/*`, uploading over the S3 API; its secret is shown once. A **person**
uploads on the feed's page. Managing machine senders needs `manage_push_senders`.
_Avoid_: uploader, client, credential (for the sender itself)

**Quarantine**:
The bucket rejected deliveries move to, under the same key, where the Sweep never sees them. A **Retry** moves the
file back to `incoming`; quarantined files expire after 30 days.
_Avoid_: dead letter, rejected folder

**Sweep**:
A periodic safety-net task that finds files in MinIO that have no corresponding `FileIngestion` record and
registers them for processing. Sweep is not an acquisition event — it creates `FileIngestion` records directly,
without a `FetchRun` or `UploadSession`. In `incoming`, what it finds becomes a Delivery marked "found by sweep",
unless one is still waiting for that file (a person's upload, or a Retry): then that one is accepted. It also finds a
file written again since its ingestion completed or failed, when the notification was lost.
_Avoid_: sweep arrival, sweep ingestion

### Remote collections

**Upstream**:
An external STAC catalog or API whose holdings a harvest feed indexes, and the object hosts its assets live on.
Anonymously readable, always (ADR 0042).
_Avoid_: remote source, provider, origin

**Upstream store**:
An Upstream collection published as one data cube rather than as items: every run, step and variable in a single
store (ADR 0044). A **virtual** upstream store holds no pixels of its own; its chunks are references into the
producer's original files. Not a **Timeseries store**, which is our own copy of our own assets.
_Avoid_: dataset, cube, Zarr source, remote Zarr

**Streamable**:
An Upstream shape is Streamable for a read plane when one request on that plane reads upstream bytes in proportion
to the request, not to the archive: a map tile at most the field at one step, a point time series at most the
chunks holding the point. The admission test for every shape a harvest accepts; a collection is harvested only when
it is Streamable for maps (ADR 0052).
_Avoid_: cloud-native (names a format, not what a request costs), cheap, fast

**Store shape**:
How an Upstream store's chunking divides its data, which decides the read planes it is **Streamable** for.
**Map-shaped**: a chunk is one whole field at one step.
**Series-shaped**: a chunk is a small area over many steps. The shape decides which read planes the collection
offers; only map-shaped stores are harvested. The survey also names what is neither: **tiled** (each field cut
into tiles within one step), **not a grid** (cells that are no rows and columns, such as an icosahedral mesh) and
**unknown** (nothing in the store or its collection says). Read from the store's own metadata; the collection's datacube
description is a fallback for a store that cannot be opened (ADR 0052). An array of a map-shaped store that keeps
several steps in one file (a **shard**) is not offered: which of them have arrived cannot be told by file.
_Avoid_: time-optimised / map-optimised (the Upstream's words), store type, layout

**Store placement**:
Where one readable store sits in an Upstream's catalog: **per collection** (one store holds the collection, as on
dynamical.org), **per item** (each item is a whole dataset), or **per item per variable** (each item keeps a store
for each variable). Only per collection is harvested (ADR 0052).
_Avoid_: layout, structure, flavour

**Store format**:
The kind of store an Upstream store is: **Icechunk** or **plain Zarr**. A NetCDF, HDF or GRIB file is a file, not a
store. Only Icechunk is read; a plain Zarr store's metadata is read by the survey to judge it (ADR 0052).
_Avoid_: container, engine, backend

**Store access**:
Whether an Upstream store, and every place its data is declared to live, can be read anonymously: **anonymous**,
**not read** (its place is refused, or it would not open) or **kept elsewhere** (it opened, but declares its data
in a kind of place we do not read from). The fourth thing the Upstream survey judges, after placement, shape and
format.
_Avoid_: permissions, auth (for a store)

**Held step**:
A step of a run for which an Upstream store actually holds data for a given array. A store allocates its
coordinates ahead of its data, so a step can be listed and not yet held. Only a held step gets a row — and only a
step its Variable has: a Variable whose **Time statistic** is a statistic has no step at the run's start, so what a
store holds there gets no row. Which steps an array is held at says nothing of its kind: a statistic over the
interval before each step (a GFS average) is not held at the run's first step, while a running total since the
run started (an AIFS `*_run_total_*` array) is held there as a field of zeros. A **Fixed field** is held at nothing
but the first step.
_Avoid_: available step, present timestep, filled chunk

**Fixed field**:
An array of an Upstream store that is held at its run's first step only — a time-invariant field such as orography
or a land–sea mask — though it sits on the run's whole step axis. A run expects it at that step alone. The store does
not say which arrays are fixed, so the operator declares it on the Variable mapping row; the Harvest Feed Wizard
proposes it from the run it samples (ADR 0044 §6). Only an instantaneous field can be one: a statistic has no value
at a run's first step (ADR 0051), so its runs would be expected at no step and never close, and it is refused.
_Avoid_: static field, constant, invariant (alone)

**Harvest**:
Copying an Upstream's index, never its pixels, into Published rows whose assets point upstream. A pipeline phase of
its own beside Fetch and Ingestion: it writes rows, not objects (ADR 0042).
_Avoid_: fetch, sync, import, federation (for this phase)

**Harvest feed**:
A pull feed (`DataFeed`) of the harvesting kind: an Upstream collection, a time window, a cadence, a Variable mapping
and an Asset host allowlist. Still the catalog's one Feed. Its runs are `FetchRun`s with no `FetchedFile` rows.
Created by the Harvest Feed Wizard only; its Upstream, upstream collection and the shape it was created for (items
of COGs, or an Upstream store) are fixed from then on.
_Avoid_: harvester profile, remote feed, STAC source

**Harvest Feed Wizard**:
The multi-step Wagtail admin flow that creates a Harvest feed from an Upstream's root address: (1) the address,
(2) pick a collection, (3) the Upstream survey's verdict, (4) pick raster assets as Variables and confirm where the
files live — for an Upstream store, pick arrays, confirm each place its data lives, and read one field of each with
those places only — (5) window (a Rolling window for a forecast store), cadence, review and save. A fixed window's last day is shown whole, to 23:59:59 UTC. Provisioning is atomic and creates the Catalog, Collection,
Variables, Variable mapping and feed together. A session holds one wizard: a page sent from a
tab the wizard has moved on from is refused, never saved as another collection's. Parallel to the New Push Feed Wizard; reached from the Add Data Front
Door.
_Avoid_: STAC wizard, remote wizard, import wizard

**Upstream survey**:
What the Harvest Feed Wizard learns about an Upstream collection before a feed exists: how its items are organised
(the **shape**), which raster asset keys they carry, and where the files live. Two shapes can be harvested: "one COG
per time step per asset key", and a map-shaped Upstream store whose codecs we can decode. For a store, it says
which Store placement, Store shape, Store format and Store access it found, read from the store itself, and names
the one that stops any other (ADR 0052). Re-run from the feed's page by "Re-check upstream".
_Avoid_: probe, discovery, crawl, validation

**Upstream refusal** (`HarvestFeed.upstream_refusal`):
Why a Harvest feed's Upstream store can no longer be used, set by a re-check that found it so. While it is set,
every harvest of the feed stops with that reason and leaves its rows as they are; the Feed page says "Harvests
stopped: …". A later re-check that finds the store usable, and is saved, clears it. Only a verdict reached by reading
the Upstream is one: a catalog, collection or store that did not answer, or a store that did not open, records nothing.
_Avoid_: broken feed, disabled feed (the feed stays active)

**Sample item**:
An upstream item the Upstream survey reads to prefill Variables — title, unit, nodata, and a value range lifted from
upstream statistics or estimated from its asset's coarsest overview. The Harvest counterpart of the Sample File.
Never indexed by the survey. For an Upstream store, which has no items, the survey reads one field of the newest
closed run per chosen array instead.
_Avoid_: test item, preview item

**Pinned location**:
A place an Upstream's files live that an operator confirmed for one Harvest feed: an `https` host, or an `s3://`
bucket with the public `https` host its hrefs are translated to at harvest time. Proposed by the Upstream survey,
never typed. An asset anywhere else is rejected. For a virtual Upstream store, the buckets its chunks point into are
Pinned locations too — an `s3://` or a `gs://` bucket, or a folder of an `https` host (a web place), read as it is
and never translated — and a chunk anywhere else is not read.
_Avoid_: bucket mapping, rewrite rule, trusted bucket

**Web place**:
A folder of an `https` host that a virtual Upstream store's data may be pinned in (ADR 0044 §11), as opposed to a
bucket. Taken only spelled as the store's reader will match it, its host judged as a COG's file host is, and one file
of it asked for, with no redirect followed, before it is read: at the sample read and at every harvest (#828).
_Avoid_: http place, URL bucket, HTTP container

**Variable mapping**:
A Harvest feed's explicit table of upstream name → curated `Variable`: an asset key, or for an Upstream store the
array's path in the store. An unmapped name is not indexed. Mapping a Variable to another name re-points what was
harvested before too, at the next harvest.
_Avoid_: asset mapping, auto-discovery, band mapping

**Remote asset**:
A Published `Asset` whose `href` is an Upstream URL rather than a key in our storage. Served on every read plane by
range-reading upstream (ADR 0043). Its statistics may be null.
_Avoid_: virtual asset, external asset, linked asset

**Store asset**:
A Remote asset whose `href` is an Upstream store. Every asset of the collection carries the same href; which slice
one means is its Item's reference time and valid time, the array it was mapped from, and that array's **Selection**
where it has one (ADR 0044).
_Avoid_: Zarr asset (that is a format), slice asset, chunk asset

**Selection**:
The value of each extra axis — an ensemble member, a statistic, a pressure level — at which a store array with such
axes is read, e.g. `{"statistic": "mean"}`. Each selected map is one Variable, and one array may be mapped more than
once at different Selections. It names the value, not an index: every reader finds the value among the store's own
coordinate when it opens the store, and a value that is gone is a misdescribed store, never a blank map. A
**Vector Variable**'s u and v share one (ADR 0044 §8).
_Avoid_: slice (that is a step), level (one kind of axis), member index, filter

**Vector Variable** (of a store collection):
A Variable computed when read from two of its store's mapped arrays — a wind's eastward (`u`) and northward (`v`)
parts — as their magnitude (speed) or the bearing the wind blows from (direction). Declared by `transform_type` and
`u_component` / `v_component` sources naming array paths — with their **Selection** after them, where they have one; it
has a Store asset, naming no array, wherever both parts are held. Nothing computed is stored (ADR 0048).
_Avoid_: derived Variable (that is a Derived product's output), wind Variable (it need not be wind)

**Drawable asset**:
An asset Titiler can draw: a COG, local or Remote, or a Store asset. Every surface that offers a map, a thumbnail or
a preview offers exactly these; one rule decides it (`AssetLocation.is_drawable` / `drawable_q`, #686). Being
drawable is not being downloadable: a Store asset is drawn but is not a file.
_Avoid_: COG asset (when a Store asset is meant too), visual asset (that is a PNG/WebP/JPEG)

**Mixed collection**:
A Collection holding both local and Remote assets, typically a local hot window over a remote deep archive. A
first-class state, not a migration in progress.
_Avoid_: hybrid collection, partially hydrated collection

**Mirror**:
What a completed Harvest is to its feed's window: authoritative. Items gone upstream lose their rows here; items
whose upstream `updated` changed are re-synced. Acts only after the whole window was listed. Under a Rolling window
it also removes the rows of runs that have aged out. Last, it removes what the collection's forecast settings (*Keep
past forecasts*, *Keep the latest run only*) do not keep, which core's own cleanup never does here (ADR 0042 §14).
_Avoid_: sync (as a noun), reconcile

**Rolling window**:
A Harvest feed's window over a forecast Upstream store: runs initialised in the last *N* days, moving forward on its
own. It is on run time, so a run inside it keeps all its steps however far ahead their valid times reach. It is the
most a harvested forecast holds: the collection's forecast settings may keep less, never more.
_Avoid_: retention, keep-runs, sliding window

**Jurisdiction**:
The rows a Mirror may delete or rewrite: assets bearing its own feed's **Provenance** that are still Remote. Both
conditions, always; never inferred from the href alone.
_Avoid_: ownership (that is the Organisation's), scope

**Provenance** (harvest):
The durable mark on a harvested row naming the Harvest feed that created it. Survives Materialization as history.
_Avoid_: source tag, origin, lineage (that is Derivation's)

**Provenance** (derivation):
The durable mark on a Collection naming the **Derived product** whose output it was created to hold
(`derived_by`, holding the product's `product:<pk>`), set once when the product's outputs are provisioned.
With harvest Provenance, it is how a collection says its Variables are not read from files, so they need no sources.
_Avoid_: lineage (per-Item, that is the DerivationLink's), derived flag

**Materialize**:
Fetching a window of a Remote collection's bytes into local storage, on the same feed. Each run of a Harvest feed
sends the Remote COGs of its Jurisdiction inside its **materialization window** to the ingestion queue, newest
first and one at a time — the feed's lane, each passing it on to the next, so a window never sits in front of a
fresh file; each is fetched past the Asset host allowlist and written by ingestion's own write step, in place: the
same Asset, now local, its Provenance kept — and, like its Remote neighbours, not clipped to the catalog's
boundary. A file packed with a scale and an offset is saved as the values it stands for (ADR 0042 §8). It leaves the
Mirror's Jurisdiction for good, and stays local when the window moves. A paused feed makes no local copies; they
carry on once it is active again. Not for an Upstream
store: a Store asset is not a file.
_Avoid_: hydrate (in code), cache, download, mirror (for copying bytes)

**Asset host allowlist**:
The hosts a Harvest feed's asset hrefs may name: the Upstream catalog's own and the feed's Pinned locations. An
asset elsewhere, not on `https` after translation (plain `http` passes only where the feed's `allow_http` is set), or
resolving to a private address is **rejected**: skipped and
counted on the run.
_Avoid_: trusted hosts, CORS list

**Upstream catalog client**:
The one seam through which a Harvest sees an Upstream (list collections; list items with assets in a window; for an
Upstream store, describe its arrays, read one field of it through a feed's Pinned locations alone, and list the
Held steps in a window). All remoteness lives behind it, and it is the only thing faked in tests.
_Avoid_: STAC client (generic), harvester client

### Push feed setup

**Data Menu**:
The single Wagtail admin sidebar group holding every data surface, in order: "Add Data" (the Add Data Front Door),
"Catalogs", "Feeds" (the Feeds listing, every kind on one page) and "Download access" (the Download access page). None
of these exist as separate top-level sidebar items. Derived products are not in the menu: they have their own
listing, and a feed's Products tab lists the products reading its data.
_Avoid_: data submenu, sources menu

**Settings Menu**:
Wagtail's Settings, sorted by who uses each entry: "Organisation" (the org admin's: Settings, Members), "Maps &
styling" (the reference libraries a map is drawn with: Color Ramps, Style Templates, Boundaries, Towns), "Website"
(the public portal's configuration: GeoRiva Settings, Topics, Sites, Redirects, Media folders) and "Instance" (how
this deployment runs: Users, Groups, Unattributed events). Core and plugins register into a group's hook
(`core/menus.py`); Wagtail's own entries are placed by the address they link to. An entry nobody places stays loose
at the top level. A person's API keys are not a setting: they are reached from the Account page. Page moderation
workflows are off, so Wagtail's Workflows entries are absent.
_Avoid_: admin settings (for one group), config menu

**Media folders**:
Wagtail's "Collections" — folders that sort uploaded images and documents — as the Settings Menu names them, so
they are never taken for a GeoRiva Collection.
_Avoid_: collections (for these)

**Publications Menu**:
The top-level admin group for what goes *out*, after the Data Menu, which is what comes in. Core owns it and knows
none of its children: each publisher plugin registers its own entry (`core/menus.py`). Absent when no publisher is
installed.
_Avoid_: outputs menu, exports menu

**Apps Menu**:
The top-level admin group for the apps this instance serves beside its catalog — the same word the public portal's
navbar uses. Core owns it and knows none of its children: each app's plugin registers its own submenu (for the
forecast viewer: Open app, Quantities, Sources, Settings). Its "Open app" item is core's, because the address an
app is served at is the operator's choice. Absent when no plugin has registered anything.
_Avoid_: plugins menu, tools menu

**Add Data Front Door**:
The single entry point for defining new data, at the top of the Data Menu. One screen asking "How does this data
arrive?" with three cards — "Pull feed: fetched automatically from a provider" (routes to the DataFeed setup wizard),
"Push feed: sent to GeoRiva" (routes to the New Push Feed Wizard) and "Already published in an online catalog", shown
without being copied (routes to the Harvest Feed Wizard). Copy uses the data manager's language; "plugin", "config",
"STAC" and "S3" never appear on it.
_Avoid_: add data wizard, data entry screen

**New Push Feed Wizard**:
A multi-step Wagtail admin flow that creates a `PushFeed`. Steps: (1) select/create Catalog, (2) the feed's settings —
name, `files_per_run`, `expected_interval`, (3) upload a Sample File, select variables and say how its files are timed —
`valid_time_format`, `is_forecast` and whether past forecasts are kept, (4) define Collections and per-variable display
name, unit, and value range, (5) review and save. Provisioning is atomic and creates, alongside the feed: any new
Catalog/Collections, a core `Variable` per assignment (passthrough transform with primary source = the file's variable
name, or wind speed or direction computed from two of the file's variables; source unit, served unit, water flag, value
range and declared Time statistic — via `get_or_create` so existing hand-tuned Variables are never clobbered), and any
`Unit` chosen via the "Create unit" dropdown option. Machine senders are added afterwards on the feed's page, never
mid-wizard. Parallel to the DataFeed setup wizard.
_Avoid_: upload wizard, config wizard, Manual Upload Setup Wizard

**Sample File**:
A representative file uploaded during the New Push Feed Wizard solely to extract variable metadata via
`list_variables()` plus a per-variable data min/max estimate from a thinned read (at most `SCAN_MAX_POINTS` values,
via `open_variable()`). Refused over `SAMPLE_MAX_BYTES` (500 MB). Discarded immediately after extraction — never
ingested.
_Avoid_: seed file, template file

**Upload Page**:
The admin page on a push feed where a person submits files, with multi-file upload (like Wagtail's
images/multiple/add interface). Each submission creates one `UploadSession` with one `Delivery` per file, written to
`incoming`. The browser sends the files one at a time, each straight to MinIO on a presigned URL GeoRiva signs as its
turn comes, then reports completion, which starts ingestion; a backend with nothing to sign for falls back to posting
the files to GeoRiva. The page follows each file until it is ingested, fails or is rejected, and its summary names
every file that failed, on the way or in ingestion. Machine senders write to MinIO with their own
credentials.
_Avoid_: upload form, upload interface

**Time Extraction**:
The process of determining `reference_time` and `valid_time` from an incoming file before it is processed. Attempted in
order: (1) parse the filename using universal conventions + the push feed's `valid_time_format`, (2) read file content
(GRIB/NetCDF only). Universal filename conventions: `GR--{reftime}--` prefix extracts `reference_time`; the whole
filename stem (what follows the prefix, without the extension) must be the `valid_time` exactly in the push feed's
format, whose `CONTENT` choice says to read it from the file instead and is not offered for a GeoTIFF, which has none.
For a GeoTIFF the time so read is also the one the file is stored at. A date typed on the Upload Page that the name does
not give travels in the stored name, as a `VT--{validtime}--` prefix. A forecast's run time that the name does not state is read
during ingestion from the feed's **Run time source**, and the file refused if none is found (ADR 0056). On the Upload
Page, success pre-fills the time fields and failure shows manual entry fields; a machine delivery whose time cannot be
extracted is rejected.
_Avoid_: time parsing, date detection

### Looking at and changing catalog objects

**Catalogs index**:
The admin page listing an organisation's Catalogs, Collections and Variables as one tree, three levels deep, rendered
whole with a filter box over it. It changes nothing itself: a Catalog row opens and closes and holds the Catalog's
Settings and Delete, a Collection's name opens its Collection page, a Variable's name opens its Settings. Every
branch starts closed, nothing is remembered between visits, and the address can name the row to open at. It is the same tree as the Download access page's — one shared look and behaviour — without the ticking, the bulk
actions and the detail pane, which are the Download access page's own; download access is not shown on it (ADR 0059 §2).
_Avoid_: catalog accordion, catalog list, catalog listing

**Collection page**:
The one admin page for looking at a Collection and its Variables: a single scrolling page of read-only panels —
details, variables, timeseries store, items, history. Every Collection has it, whatever fills it (a pull feed, a
push feed, a harvest feed or a Derived product). It is where the fields with no form are read (slug, catalog, CRS, bounds,
the forecast flag, and the time resolution once it is set) and where the Collection's Settings are opened from, by one
"Settings" button. It is not tabbed, and nothing is changed on it but the deletion of items (ADR 0053, ADR 0059).
_Avoid_: collection items page, items list, collection detail page, collection edit form

**Settings tab**:
One concern of a Catalog, Collection or Variable, as a page of its own: one short form in the data manager's
language, one Save, one address (ADR 0059). An object's tabs are joined by a tab strip, which is navigation only — a
tab saves its own fields and no others. A tab that does not apply to an object is absent from its strip. The only
way to change these objects in the admin besides the styling surface, correct-source-unit, the Download access page and
the feed's page for what the feed owns; a field on no tab cannot be changed. Not Wagtail's tabbed interface, which
is one form with one Save.
_Avoid_: edit form, settings form, settings page (for one tab), tabbed form

### Operator-facing monitoring surfaces

**Feed health panel**:
The Wagtail admin home panel saying how the active organisation's feeds are doing *now* (ADR 0064). Five groups,
each a count and a square per feed — Needs attention, Healthy, Running, New, Inactive — then the feeds needing
attention, worst first, each with why. Read from the Feeds listing's own rows; a group links to the listing
filtered to it. "All feeds" leads to the Feeds listing and "Failure history" to the Failures page. The home page
itself lists no events.
_Avoid_: Collection Health Panel, Failures panel, Recent failures (all retired), ingestion dashboard

**Feed health**:
The one state a feed's card, page header and Feed health panel square show. A pull feed's, in the order they are
tested: Inactive, Running, Retrying, Failed, Ingestion failing (a file its run brought did not make it in), Gaps (a
**Parked run** in the last 48 hours), Stuck (a **Stuck run**), Partial, Derivation failing (a product's latest
attempt failed), Never run, Overdue, No completed run (it only had cancelled ones), OK. A push
feed's: Rejections, Ingestion failing, Overdue, No deliveries, OK. Every state worse than Running — Retrying included — counts as Needs attention.
_Avoid_: feed status (that is a run's), collection health

**Ingestion Feed**:
A dedicated admin page showing a live, chronologically-ordered feed of `FileIngestion` records with inline per-job
step-by-step progress and summary fields (variables discovered, valid time range, timestep count). Updated in real time
via SSE. Covers files from any route — a pull feed's fetch, a push feed's delivery, or a sweep. Titled "Ingestion
Activity" and reached from the Feeds listing's "Ingestion activity" button — there is no sidebar menu entry (ADR-0019).
_Avoid_: live feed, ingestion log, activity dashboard, Ingestion Activity Feed

**Failure group**:
What a failed or refused Domain event is filed under: its event type plus the thing an operator would fix — a Data Feed
(`feed:<id>`), a push feed (`push-feed:<id>`), a Collection (`collection:<catalog>/<collection>`), a Derived product
(`product:<id>`), or, by default, the event type alone. Declared per event type by `failure_group_key()` and
stored as `EventIndex.failure_group_key` when the event is recorded. It no longer rolls anything up on the home page
(ADR 0064): it is the key the Failures page's `?type=&group=` narrows by. Not to be confused with **Failure scope**,
which classifies one failed fetch.
_Avoid_: incident, failure category, error group

**Failures page**:
The admin page listing the active organisation's failed and refused Domain events of the last
`GEORIVA_FAILURES_PANEL_DAYS`, paginated, optionally narrowed to one Failure group. History, not current state: what
failed in the window, whether or not it has since recovered (ADR 0064 §4). The one deliberate org-wide listing
(ADR 0030); reached from the Feed health panel's "Failure history" link only — no sidebar entry.
_Avoid_: failure log, monitoring page

Acquisition monitoring (`FetchRun` / `FetchedFile`) is per-feed: each pull feed's **Feed page** lists its runs and
ingestions on its Runs and Ingestions tabs. The former org-wide live "Acquisition Feed" page was retired (ADR-0019); "is
anything failing to fetch" is answered by the **Feed health** chips on the Feeds listing and the Feed health panel. Push
feed monitoring is per-feed too: each push feed's page lists its deliveries, accepted and rejected, and its card carries
the **Overdue** chip. An overdue spell records one `PushFeedOverdue` event, and each rejection a `DeliveryRejected`
event, so both reach the Failures page (ADR 0034). The Upload Page streams its own in-flight progress.

### Jobs

**FileIngestionJob**:
A task-ferry job providing real-time status of a single `FileIngestion` run. One job is created per
`process_incoming_file` invocation, so retries and re-ingests produce multiple jobs pointing at the same
`FileIngestion` (FK, not one-to-one).
_Avoid_: IngestionJob

**LoaderJob**:
A task-ferry job carrying one execution of a pull feed's Loader, optionally scoped to one collection. A retry's job
carries `resume_of_run`, the `FetchRun` it retries (see **Retry lineage**).
_Avoid_: DataFeedJob, FetchJob

### Tenancy

**Organisation**:
An institution (NMHS or regional centre) occupying one tenant of a shared GeoRiva instance. Created only by the
instance admin (provisioned tenancy — no self-service signup). Identified by an immutable, strictly lowercase slug
that enters public URLs and storage paths. Carries contact/identity settings and default provider metadata that
prefill new catalogs; carries no branding or boundary.
_Avoid_: tenant (as a model name), workspace, institution (as a model name)

**Organisation Membership**:
The row linking a user to an Organisation with a role of Admin or Member. A membership always means the person
belongs to that institution. Users can belong to multiple Organisations. Members are onboarded by direct account
creation (an org admin or the instance admin creates the account) — no email invitations.
_Avoid_: OrganizationUser, workspace user, invite

**Instance admin**:
The Django superuser. Not a separate concept or flag. Creates Organisations and their first org admins, bypasses
membership checks entirely, and may enter any Organisation without holding a membership row.
_Avoid_: platform admin, staff (as a synonym)

**Organisations Menu**:
The single Wagtail admin sidebar group holding the Instance admin's tenancy surfaces, in order: "Organisations" (the
`Organisation` list) and "Organisation members" (the `OrganisationMembership` list). Neither exists as a separate
top-level sidebar item. Superuser-only, and it hides itself whole rather than showing entries that would turn a
member away. Distinct from the "Organisation" group in the Settings menu, which is one Organisation's own admins
editing their own institution.
_Avoid_: org menu, tenancy menu

**Active organisation**:
The Organisation a request is operating in, derived from its Host and nothing else: hostname → Wagtail Site →
Organisation. There is no session-org state — the subdomain *is* the switcher. Membership is re-read on every
request and access fails closed; an unknown hostname is a 404, never a fallback to some default organisation.
Carried on the request as `active_org` (with `active_org_role`), and all admin-plane scoping derives from it.
_Avoid_: current tenant, session org, default org

**Org-hopper**:
The workspace block at the top of the admin sidebar: the Organisation's name and host, always visible, with a
popover listing the Organisations the signed-in user may cross to. Wayfinding only — each entry is a plain
cross-host link to that Organisation's `/admin/`, and clicking one is an ordinary navigation whose Host resolves the
Active organisation as usual. It holds no state of its own; there is no "last organisation" memory to go stale. A
member is listed the Organisations they hold a membership row in, the instance admin all of them, and a user in
exactly one gets a static badge with nothing to open.
_Avoid_: org switcher, workspace switcher, tenant picker

**Central organisation**:
The Organisation bootstrapped on Wagtail's default Site at the base domain during first setup. Entirely ordinary —
same storage prefix, same membership rules, no fallback status — so that a single-institution install never has to
think about tenancy.
_Avoid_: default org, root org, main tenant

**Shared reference data**:
Instance-global records that no Organisation owns and every Organisation reads: topics, units, and administrative
boundaries (with the zonal-stats geometries beneath them). Curated by the instance admin — `Topic`'s admin is
superuser-only — and deliberately exempt from org scoping: an unscoped chooser over reference data is by design, not
a missed guard. Boundaries are the clearest case for the exemption: a regional centre clips against several
countries, and the model is a third party's, so per-org curation (if ever needed) would be a mapping table, not an
FK on someone else's model.
_Avoid_: system data, common data

**Lost boundary** (`Catalog.lost_boundary`):
The boundary a Catalog was clipped to, once it has been deleted: its country, level and own code. Files such a Catalog
would clip fail until a load brings a boundary with the same codes, which links it again, or someone chooses another or
"No clipping". Not a Catalog that never chose a boundary, whose data is stored whole. See ADR 0038.
_Avoid_: missing boundary, orphaned catalog

**Global tier**:
The ownerless rows of a model that *is* org-owned — a nullable organisation FK where null means "the instance's,
readable by every Organisation and writable only by the instance admin". Color ramps, Style templates and **Towns** are
the cases: an institution draws on the shipped library and adds its own beside it, and a chooser offers both tiers
together. Declared by `ORGANISATION_GLOBAL_TIER` alongside the usual `ORGANISATION_LOOKUP`, which is what makes reads
widen to include the ownerless rows while writes stay narrow. Distinct from **Shared reference data**, which no
organisation can own at all.
_Avoid_: default palette, system palette, public row

**Town**:
A named place a forecast is told for: a point and a label, nothing more. A gazetteer imported per country into the
**Global tier** (`import_towns`) and extended by each Organisation with the places it misses. An import switches off
a town GeoNames no longer lists and switches it back on when it is listed again; a town the instance admin switched
off stays off. Listed under the Settings Menu's "Maps & styling".
_Avoid_: city, place (as the model name), location

**Org page tree**:
The portal an Organisation authors, being everything under the root page of its Wagtail Site. Pages are org-owned
through that link rather than through a field, so their scoping is a tree question and not an FK filter: on an
organisation's host the explorer, the page chooser, page search and every page-id admin URL are confined to its own
root. Wagtail's per-org page-permission group is the capability half of this; the host scoping is the tenancy half,
and it is what a user who belongs to two institutions — or a superuser, who effectively belongs to all of them —
runs into.
_Avoid_: site tree (ambiguous with Wagtail Site), portal pages

**Org-owned model**:
A model whose rows belong to exactly one Organisation, reached through the FK chain rooted at `Catalog` rather than
an organisation FK of its own. Says so by declaring `ORGANISATION_LOOKUP` — the ORM path from itself to
`Organisation`. A model that declares none cannot be scoped at all: scoping it raises rather than returning every
row, so an undeclared model is a loud error instead of a quiet leak.
_Avoid_: tenant model, scoped model, owned model

**Visibility tier**:
What audience a Published `Collection` is served to, and the only thing that decides it: `public` to anyone,
`private` to authenticated members of the owning Organisation and to holders of a **Download grant** reaching it
(ADR 0057), `internal` to nobody — a derivation intermediate,
read by the engine as an input and served on no plane. `private` is *not* a smaller `public` and `internal` is not a
smaller `private`; the three are separate audiences, so widening one never publishes another by accident. Defined
once as `Collection.objects.visible_to(request)` and reached by every serving surface through it. A caller who may
not see a `private` collection is not told it exists: it is absent from listings and search, and a fetch by name is
the same 404 a misspelling gets. Holds on the machine plane too since the **Tile gateway** — the raster and the
choropleth are gated as the collection is, so the tier is a security boundary and not only a listing filter.
See ADR 0014 and ADR 0015.
_Avoid_: private as "restricted public", access level, permission level

**API key**:
A per-user credential (`grv_`-prefixed, hash-only at rest, shown once at creation) that lets a script — QGIS,
`pystac-client`, a notebook, a cron job — read what its holder can already see, without a browser session. Named,
individually revocable, with an optional expiry and a `last_used_at`. Carries **no** Organisation: it establishes
*who* is asking and nothing else, and what that reaches is then decided per request by the access choke point
against the host's Organisation. Presented as `Authorization: Bearer grv_…`, as `X-API-Key: grv_…` (the one for QGIS, rasterio and
other GDAL tools), or as `?api_key=grv_…` for clients that can only take a URL. Lives in the `accounts` app, because it belongs to a person rather than to an institution.
_Avoid_: token, service account, org key, scoped key

**Access choke point**:
`organisations/access.py` — the single module every surface goes through to reach tenant rows, admin and public
plane alike (`scoped_queryset`, `get_org_object_or_404`, `require_org_object`, `require_org_member`,
`require_org_admin`, `may_see_private`). Membership itself is `resolve_org_role`, read live from the database and
shared by the middleware and the serving planes — the latter cannot use the middleware's answer, because an API-key
request is still anonymous when the middleware runs. One implementation so there is one place to audit, and one that guard tests walking the admin
and the public API can hold the instance to. Distinct from Wagtail's model permissions, which stay the *capability*
layer: what a user may do, not whose rows they may do it to.
_Avoid_: permission manager chain, scoping middleware, tenancy filter

**Per-org API root**:
One Organisation's whole public service, served at its own host: `<org-host>/api/stac/`, `/api/edr/`,
`/api/analysis/`, `/api/datasets/`, `/api/runs/`, `/api/downloads/`, and whatever a plugin contributes under `/api/`
(ADR 0028). Self-contained — conformance, search, queryables and every self/root/child link
resolve on the host they were requested from, and no root ever names or reaches another Organisation's rows. Ids
stay bare (`Catalog.slug`, `Collection.slug`) and may collide across Organisations; the Organisation lives in the
hostname, never in a path segment or query parameter. One qualification: a collection slug is unique only within its
catalog, so an **EDR collection id** is `{catalog}.{collection}` (ADR 0045) and a **STAC Collection id**
`{catalog}/{collection}/{variable}` (ADR 0072). Two deliberate exceptions: `/api/jobs/` is mounted on every
host and org-agnostic, guarded by unguessable job ids rather than tenancy; and the **machine plane** below, which
has no hostname to read and so carries the Organisation in the path instead.
_Avoid_: org path prefix, namespaced STAC id, tenant-qualified id

**Machine plane**:
The services that answer without a resolvable Host — Titiler and Martin — plus the two Django endpoints Titiler calls
back on (`/api/tile-config/{org}/…` and `/api/wmts/{org}/WMTSCapabilities.xml`). They read object storage and the
database directly, so nothing resolves an Organisation from a hostname there and nothing tries: the Organisation travels
in the address instead (`/titiler/{org}/{catalog}/{collection}/{variable}/…`, `/titiler/{org}/wmts`, Martin's required
`org`/`catalog`/`collection`/`variable` params, `georiva:palette:{org}:…`). This is the *only* place a path names the tenant, and
for the one reason that justifies it — there is no Host to disagree with. Django decides which Organisation and writes
every such URL through `core/machine_plane/addresses.py`, from a row it already resolved from the Host; Titiler and
Martin concatenate and join. Guarded by the **Tile gateway** below, which is what makes the Visibility tier mean
anything here. See ADR 0013.
_Avoid_: tile plane, internal API, server-to-server tenancy

**Data version**:
Which data a drawable Asset holds: a short hash of its row's `modified` and `checksum`, new each time the data is
written again, though the file keeps its key. It is the second half of a preview's or texture's `v=`, and Django
publishes it for each timestep in Redis (`core/machine_plane/data_versions.py`), where Titiler sees that a COG it has
read was rewritten and reads it again (ADR 0021, #1080).
_Avoid_: etag, cache buster, revision

**Tile gateway**:
The nginx `auth_request` that decides whether a machine-plane request may be proxied at all. Before serving a
Titiler or Martin URL, nginx subrequests Django's internal `/internal/tile-auth/` endpoint with the original
request line and the caller's own credentials (session cookie, `Authorization`, `X-API-Key`, `?api_key=`); Django reads the
address through `machine_plane.scope_of` — the inverse of the URL builders beside it — checks the org segment
against the Host, and answers from the same `public()` / `visible_to()` vocabulary every other serving plane uses.
Every Variable the address draws from must also be active: one switched off is refused, stored pictures included.
Titiler and Martin gain no tenancy logic, which is the property it exists to preserve. Denials are 403 on the wire
(all `auth_request` understands) and 404 to the caller; a broken key stays 401. Both carry an OWS
ExceptionReport body on the WMTS KVP endpoint alone, whose clients parse nothing else, and nginx's own error page
everywhere else. Cached ~60s per variable-and-credential, so revocation lags on tiles and nowhere else.
See ADR 0015.
_Avoid_: tile auth middleware, tile permission check, signed tile URL

### Download access

**Download access**:
Whether a catalog's, collection's or variable's *files* may be taken by anyone who can see them (`open`) or only
by members of the owning Organisation and holders of a **Download grant** (`restricted`). It is a separate axis
from the **Visibility tier**: visibility decides who sees that the data exists; download access decides who takes
its files. A level that says nothing inherits from the one above, and the most specific wins in either direction.
Derived variables do not inherit it from their inputs. It governs files only; viewing on a map, point queries,
EDR and analysis follow visibility alone, so a restricted collection's values are still visible to anyone who can
see it. See ADR 0057.
_Avoid_: private (that is a Visibility tier), locked, protected collection, access level

**Download grant**:
Permission for one **Data user**, member or **Access group** to download what is restricted beneath one catalog,
collection or variable, including what is added later. May end on a date and may be confined to a window of valid
times. Created only by org admins. Also lets its holder see a `private` collection it reaches.
_Avoid_: share, licence, ACL entry, token

**Data user**:
A person given access to an Organisation's restricted data without belonging to it: an account with no
**Organisation Membership**, which holds Download grants and nothing else. One account per person across the
instance, whichever Organisations grant to it. Signs in outside the admin and keeps their own **API keys** there.
_Avoid_: guest, external member, partner account

**Access group**:
A named set of people an Organisation grants to as one, so adding or removing someone changes their access to
everything the group holds. Owned by one Organisation. Unrelated to Wagtail's permission groups, which govern
what admins may do.
_Avoid_: team, role, Wagtail group

**Download access page**:
The one admin page where an Organisation decides who takes its files: the last item of the Data Menu. Five tabs —
Datasets (the shared Catalog → Collection → Variable tree, with ticking, bulk actions and a detail pane), Data users,
Access groups, All grants and Download log. Every member opens it; only org admins change anything on it. The only
place **Download access** is set. Its addresses stay under `/admin/data-access/`. See ADR 0057 §9.
_Avoid_: Data access page, access page

**Download gate**:
The URL every restricted asset's `href` and download button point at. It decides whether the caller may take
the file, records the request in the **Download log**, and redirects to a short-lived signed address the file is
fetched from.
_Avoid_: download proxy, signed URL (that is what it hands out)

**Download log**:
What the Download gate let through. One row is one caller's requests for one file within an hour of the first, with how
many there were and when the last came; a caller is an API key, a person's browsers, or everyone anonymous together.
The count is of requests, not downloads: a map or GDAL asks several times to read one file. See ADR 0057 §5.
_Avoid_: access log, audit log

### Values and units

**Source unit** (`Variable.source_unit`):
The unit a Variable's bytes hold, for every kind of asset — ingested, Remote, Store, materialized, derived. Every
number stored about its values (asset and zonal statistics, value range, style stops) is in it too. Required, and
locked once the Variable has an asset; changed only by **Correct source unit**, which converts nothing. See ADR 0046.
_Avoid_: stored unit, raw unit, native unit

**Served unit** (`Variable.unit`):
The unit every reader returns by default and every surface shows. A display choice: changing it rewrites nothing.
See ADR 0046.
_Avoid_: output unit, target unit, display unit

**Scale and offset** (`Variable.scale`, `Variable.offset`):
The positive affine conversion from source unit to served unit, computed with pint when the Variable is saved, so
readers outside Django convert by arithmetic. A conversion that is not positive and affine is refused. A factor in a
unit (`0.1 mm`) is part of its scale. See ADR 0046.

**Water flag**:
A Variable's statement that its `kg m-2` is water, which allows `kg m-2 ↔ mm`. Proposed by a wizard, confirmed by an
operator. See ADR 0046.
_Avoid_: precipitation flag

**In-unit** (`in_unit`):
The unit a reader names when it has a contract of its own, in place of the served unit. Required of every `load_collection` in a Derived product's workflow.
See ADR 0046.

**Reading session** (`values.session`):
One batch of value reads — a publish, a production unit, a request — that opens each store once and reads one
snapshot of it throughout. See ADR 0046.
_Avoid_: reader cache, store pool

### Timeseries

**Timeseries route** (`Collection.timeseries_route`):
A Collection's choice of how its timeseries are answered: *Direct* (the default) or *Full Zarr*, the labels the admin
shows. *Full Zarr* keeps a **Timeseries store** for the Collection; either way, what its store has not committed is
answered by **Direct read**, so the route changes speed, never the answer. See ADR 0058.
_Avoid_: timeseries mode, zarr mode, materialized timeseries

**Direct read**:
A timeseries answered by reading each asset in the requested window through `core.values`, one read per timestep,
with no index and nothing built beforehand, so it is always current. The default for every Collection, and how a
*Full Zarr* Collection fills whatever its store has not committed. Capped in how many timesteps one request may read.
See ADR 0058.
_Avoid_: COG read, raw read, live read

**Timeseries store**:
The time-chunked copy of a *Full Zarr* Collection's values, kept beside its COGs and serving timeseries only: one
array per Variable that has not opted out, each chunk one forecast run or one calendar period, written only once that
run has closed or that period has ended. A derived copy: the COGs stay the source of truth. See ADR 0058.
_Avoid_: time-series Zarr, Zarr archive, Upstream store (another thing: an Upstream's own store)

### Area statistics

**Area statistics** (`BoundaryZonalStats`):
A field summarised over every administrative boundary of a level: mean, min, max, sum, spread and cell count, stored
in the source unit. One row per Item, Variable and boundary. An area too small to hold a grid cell's centre has the
value of the one cell it lies in, a cell count of 0 and no sum (#985, ADR 0065 §13). The admin's name for zonal statistics over boundaries;
an area drawn by a user is an area timeseries instead.
_Avoid_: boundary aggregates, district stats

**On view** / **On arrival**:
A Collection's choice of when its area statistics are computed, the third being *Off*. *On view*, the admin's "When
someone views it", computes one asset at one level the first time it is asked for, and saves it: a viewer picks that
level, or whoever styles the Variable previews the area map there or fits its range, which asks for every level offered
(#993). A virtual forecast's is read from its Upstream store, every level at once, and only ever *on view* (#984).
*On arrival*, "As data arrives", computes every COG as it is saved; what it is missing is still filled on view.
Both leave out a Variable without an **Area map**. See ADR 0065.
_Avoid_: lazy, on demand, precomputed

**Area map**:
A Variable's area statistics drawn over the boundaries of one level, on the public item page. Each Variable has one or
not (`Variable.has_area_map`, the admin's "Show an area map"), ticked on its Collection's Area statistics tab; every
Variable starts with one, and the Collection decides when it is computed and for which levels. Turned off, nothing is
computed for it and what it had is kept. See ADR 0065 (#995).
_Avoid_: choropleth, boundary map

### Styling

**Color ramp** (`ColorRamp`):
A catalog entry of pure aesthetics — ordered colors with optional 0–1 positions and a type
(sequential/diverging/qualitative), carrying **no values**. Tiered like other shared reference data (global tier +
org-owned); the instance seeds a curated set under matplotlib-compatible names. What "reusable" means for color:
the ramp is reused, never the values. See ADR 0022.
_Avoid_: palette (for the value-free thing), colormap (that's the rendered 256-entry output, the **Colour table**)

**Style template** (`StyleTemplate`):
A reusable, **value-anchored** set of band levels (n+1 ascending boundaries) and band colours (one per band) that
declares its unit, its under/over behaviour and a recommended encoding curve. Stepped only. Where a Color ramp is
value-free, a template is values: it is applied into a Variable style as a stops snapshot converted into the source
unit, never live-linked. Tiered like Color ramps; a template with an `origin` (e.g. `earthkit-plots`) was shipped by
GeoRiva and is read-only to everyone, the instance admin included — "Copy to my organisation" makes an editable copy.
See #784.
_Avoid_: style preset, palette template

**Variable style** (`VariableStyle`):
The applied, per-variable result: a named row (one-to-many from `Variable`, exactly one `is_default`) holding the
ramp it came from, step count/mode, and the materialized absolute value→color **stops snapshot**. Applying a ramp
over the variable's range generates stops; the operator fine-tunes them, including pinning physical thresholds.
Each records its **style origin**. See ADR 0022.
_Avoid_: ColorPalette (retired model), style preset

**Area style** (`AreaStyle`):
The style a Variable's area map has of its own, at most one, used in place of the default Variable style. Its stops
follow a Variable style's rules (**style origin**, **stops snapshot**, under/over) but over a range of its own, so it
never touches the Variable's range or encoding curve, and it colours the mean, minimum and maximum. Beside them, and
kept apart, the ramp and direction chosen for a sum, which is stretched to each map. Not a Variable style, and never
published: tiles, WMTS, STAC and tile-config do not know of it. Set in the Styling surface's Area map view, where
its range can be fitted to the previewed Item's areas and unsaved changes are previewed on them (#993). See ADR 0022
(#992).
_Avoid_: choropleth style, boundary style, area palette

**Style origin** (`VariableStyle.origin`, `AreaStyle.origin`):
How a Variable style was made, and so what drives its stops: `template` (its template's bands; only a template picked
in place in its editor changes them), `ramp` (always its ramp, mode, steps and reverse over the range; every save regenerates them) or `custom`
(the operator's own stops — the only ones fine-tuned by hand). Set when the style is made; "Customise stops" turns a
template or ramp style into a custom one, keeping its stops and its link as history only; "Start over" remakes the
same style by any path (#807). See ADR 0022 (#806).
_Avoid_: hand-tuned flag, style type

**Stops snapshot**:
The concrete value→color entries a style holds. **Snapshot semantics**: a later range edit never silently rewrites
stops — a ramp style is laid over the new range when it is next saved, and a template or custom style keeps its stops.
Not live-linked. See ADR 0022.
_Avoid_: dynamic stops, linked stops

**Colour table**:
A style's 256 RGBA entries, one per encoded code: the one answer to which colour a code gets. Built in one place
(`core/machine_plane/colour_table.py`) by decoding each code to the value it stands for and interpolating the stops
snapshot in value space; stepped styles keep hard edges through their doubled boundary stops. Every renderer takes
it from there — Titiler colours tiles and WMTS with it, the browser map colours the encoded texture with it in code
space (identity unscale), STAC renders and EDR's `colour_table` carry it — so a pixel has the same colour everywhere.
Legends and the boundary choropleth read the stops, which agree with the table by construction. Replaces "colormap"
as the term; `colormap` survives only as a wire key (Titiler's palette payload, the STAC Render extension). See #784.
_Avoid_: colormap (except as that wire key), palette (for the table)

**Encoding curve**:
The function from a value to one of the 256 codes, chosen by the Variable's `scale_type`: `code = int(255 · f(t))`
with `t` the value's place in the range clipped to 0–1, and `f` the identity (`linear`, and `diverging`, which stays
symmetric), `√t` (`sqrt`) or `log(v/vmin) / log(vmax/vmin)` (`log`, which needs a stored minimum above zero). Applied
wherever values become codes — Titiler's tiles, WMTS GetTile and the encoded texture — and inverted to build the
**Colour table** and to decode the browser's hover readout. A steep curve gives a narrow low band enough codes to be
seen. The texture names it in `X-Image-Curve`. See ADR 0049.
_Avoid_: scale (that is the unit conversion's factor), stretch

**Under / over** (`VariableStyle.under` / `.over`, `OutOfRange`):
What a style does with values below its first stop (under) or above its last (over): **clamp**, drawn in the end
colour (the default, and every style's behaviour before #788), or **transparent**, not drawn, so the basemap shows
through. Carried into the **Colour table** as alpha-0 entries, so tiles, WMTS, STAC renders and the browser map
agree. The table's end codes also hold every value clipped beyond the Variable's range, so a transparent under hides
code 0 whenever the stops start at or above the range's bottom (and likewise over and code 255). Each Variable style
and each Style template carries both; set on the Styling surface. See #784.
_Avoid_: out-of-range colour, extend (matplotlib's term), nodata (that is no value at all, not a value beyond the stops)

**Seed vs. tune**:
The write policy for ranges and styling. Provisioning surfaces (source setup, upload wizard, a Derived
product's provisioned outputs, plugin declarations) may **seed** — create-only, never overwriting what exists. Only the styling surface
**tunes**. Plugin seed precedence: `palette_stops` > `style_template` (Style template slug) > `palette` (ramp
name) > grayscale; explicit stops derive the range, and a Style template sets the range and curve. See ADR 0022, #792.
_Avoid_: sync, refresh (for re-provision behavior on styling)

**Styling surface**:
The one editing UI for ranges and styles: a collection-level Styling page (swatch + range per variable) drilling
into the single canonical per-variable form (range, scale type, ramp picker, steps, stop fine-tuning, legend
preview, style-set management). That form has two views, each with its own address and preview and nothing of the
other's: **Raster**, the styles and range, and **Area map**, the statistic and area style. All other admin surfaces
show styling read-only with a link. See ADR 0022.
_Avoid_: visualization settings, palette editor (for the per-variable act)

**Style selector**:
The optional `?style=<slug>` query param on machine-plane URLs; omission means the default style. Style is a
rendering parameter, not an addressable resource — no tenancy, no route changes; URLs still built only through
`addresses.py`. Colorized outputs carry a per-style version token extending ADR 0021's scheme; the Redis key gains
a style segment with the styleless key as the default's alias. The name `default` is never unknown: it is the style
with that slug, or the default style where there is none. Discovery via the tile-config `styles` index and the
STAC Render extension (`renders`): the default style's render entry carries a vendor `georiva:default: true` marker —
the Render spec has no vocabulary for "served when unnamed" — and items reference render names without repeating the
collection's colormaps. See ADR 0023.
_Avoid_: style endpoint, style URL segment

### Publication

**Publication**:
GeoRiva's data re-exported in a foreign reader's own format — the same data, laid out for a service that knows
nothing about STAC, COGs or tiles. Not a tier and not a Derivation: nothing new is computed and no `Item` is
produced, so it does not appear in any catalog. Lives on the `georiva-publications` bucket, normally under
`{org}/{publication-slug}/` — a root that is also the tenancy boundary, because the reader is pointed at one
organisation's prefix and cannot resolve outside it. A reader built to serve several organisations from one
process is rooted instead at an **instance-wide** `{root}/` shared by every organisation, in which case the root
is not a boundary and whatever answers requests owns that check. Written through `core.publishing.PublicationSink`;
what a publication contains belongs to the plugin that publishes it, never to core. See ADR 0027 and its amendment.
_Avoid_: export (as a model name), Published (that is the served STAC tier), publish (as a verb for a Derivation)

**Area key**:
The name one publication answers to under an instance-wide publication root: `{org}.{slug}`, **one path segment**,
the owning organisation carried in the name rather than in the path. Dot-separated because a nested key fails
silently — met.no Forti's `GetGridInfo` splits every key on `/` and skips anything that is not exactly four parts,
so `{org}/{slug}/{version}/{grid}/` loads a dataset with no grids and no error. The dot is also what keeps an area
from colliding with the documents beside it under the same root: every area key contains one and `latest`, `config`
and `status` do not. Because the key is a segment of every object written for that publication, renaming either half
of it after a publish orphans everything already on the bucket — which is why a publication's slug is immutable once
published. See ADR 0027's amendment.
_Avoid_: area name, prefix (for the key alone), publication path

**Model** (public forecast model):
The name a consumer asks a point forecast by: `GET /api/forecast/{model}/?lat=&lon=`. It is `FortiPublication.slug`,
prefilled from the catalog's slug — a `Catalog` is "a data source that produces multiple collections" (GFS, CHIRPS,
ERA5) and its slug is already unique per organisation, which is exactly the scope a public model name needs. One
model is one publication is one collection × one window; two are never blended, and a request names exactly one.
Immutable once published, for the same reason `Organisation.slug` is: it is a segment of every storage key *and* the
name a consumer's client has hard-coded. A model the caller may not see is absent from the listing and 404s on its
own URL, so the endpoint cannot enumerate what a tenant publishes.
_Avoid_: dataset, product, area (that is the storage-side name for the same thing), collection slug

**Completion marker**:
The object whose existence tells a foreign reader that a publication is ready, and the only signal it has —
object stores have no transaction, and a listing mid-write looks like a listing of something small. **The engine
writes markers last and the writer never writes them**: a marker that lands before its bytes is a reader loading a
partial dataset with nothing anywhere reporting an error. Order matters between markers too — a dataset's own
manifest before the pointer naming it as current. Enforced by the sink, not by the writer's discipline:
`write()` refuses a declared marker path and `publish_markers()` refuses everything else. See ADR 0027.
_Avoid_: ready file, sentinel, done marker

**Build discipline**:
The shared machinery for anything rebuilt from data that keeps arriving — a Timeseries store over a collection's
runs or periods, a publication over a collection's run. Seven states (`pending → building → ready`, plus `stale`, `failed`,
`no_data`, `blocked`), a lock claimed **at dispatch** in the same conditional UPDATE that decides to queue the build, a
claim token that travels with the task so a copy whose claim was recycled stands down, an input fingerprint that skips
an unchanged build, and a durable per-attempt log with retention. An attempt is recorded from its start — a `running`
row, completed in place — and is linked to its chain by the Correlation it ran in (ADR 0055). It carries the
**phases** its builder names, each with a status, a duration and its counters, saved as the build moves — on each phase
change and at most every few seconds within one, outside the build's own transaction — so a running build can be
watched. It keeps the warnings and errors logged in its context (capped, with a count of the rest) and a failure's full
traceback — from the root logger and from `georiva` loggers that do not propagate, and from threads only when work is
handed to them in the build's context (`contextvars.copy_context().run`); any other non-propagating logger, or a thread
started bare, is not captured. An attempt is aged out by retention however it ended, a `running` one included. A record that cannot
build until its configuration changes is **blocked**, not failed: the model's `blocked_reason()` — a function its app
registers in `build_discipline.hooks` — is asked before every claim and on every sweep, a build can refuse with
`BuildBlocked`, and the app hears of each change into blocked through the `build_blocked` signal. A build with nothing to
build from raises `BuildNoData` and ends `no_data`, its attempt too. `failed` is retried with backoff (5 min, 15 min,
then hourly), reset by a re-queue, a configuration save or new inputs. New inputs that arrive while a build runs leave its
record `stale` when it ends, so it is built again. Crash recovery depends on the claim: a
**started** claim (`celery-…`) is kept alive by its build's progress save — that save is the heartbeat; only a builder
that names no phases gets a tick that saves for it — and is abandoned after about two minutes of silence, its `running` attempt completed as a
failure, "worker lost", with the phases it reached, and should that build end after all it settles nothing, the record being its replacement's; a **queued** claim keeps the 30-minute lock expiry; a task that fails before its build starts releases its
claim (`ChainedBuildTask`), its attempt carrying the chain's Correlation, and sends `build_task_failed` for its app to record. Lives in `core.build_discipline` as abstract models (`BuildDisciplinedModel`,
`BuildAttemptLog`) plus `dispatch_build` / `sweep_builds`; grain-free, so a per-`Variable` and a per-`Collection`
builder use the same base. Deliberately **not** a writer abstraction — no `BasePublisher`, no registry. See
ADR 0027, ADR 0054, ADR 0055, ADR 0058.
_Avoid_: publisher framework, build pipeline, BasePublisher

### Apps

**App**:
An application that helps people use GeoRiva's data for a purpose, such as following a forecast or monitoring drought.
Lives in its own repository beside GeoRiva, never in core, and reaches GeoRiva's data through its public interfaces. An
app that needs its own backend ships it as a plugin in that same repository. See ADR 0036.
_Avoid_: module, client (for an app the project maintains or lists; a client is anything calling the API)

**Page route**:
A user-facing path a plugin contributes, outside `/api/`, that serves its built bundle's entry document and falls back
to it for unknown sub-paths. Lives under a prefix reserved for plugin pages (`/app/` by default), so it can take
neither a path core answers nor a page slug an editor chose. Declared as data — a `WebApp` in the plugin's `web_app`
module — never as a `urlpatterns` list, because the serving behaviour belongs to the mechanism. See ADR 0039.
_Avoid_: page URL, SPA route, frontend route

**Mount**:
The address a page route is served at: the reserved prefix plus one **label**. The plugin declares a default label and
the operator chooses the real one (`GEORIVA_WEB_APP_MOUNTS`), because what an organisation tells its users to visit is
the organisation's to pick. A label can be claimed by one plugin only.
_Avoid_: slug (the field's name, not the concept), mount point, install path

**App link**:
A place an **App** opens at one Variable — the forecast viewer at the model and quantity it binds that Variable to.
The app answers which Variables it shows, from what it already holds (`WebApp.links_for`), and builds the link's
query; core joins it to the app's **Mount** and never reads it. A Variable an app does not answer for has no link to
it. The **Connect panel** offers a Variable's links as chips in its "View in" strip, and the dataset page marks the
Variables an app shows in its sidebar. See ADR 0063.
_Avoid_: deep link (the mechanism, not the concept), app binding, integration

**Explorer**:
The built-in surface for browsing datasets and inspecting their data, with a detail page for each item. Generic to any
dataset and part of core. It shows what data exists and that it is correct; helping people act on it is an **App**'s job.
_Avoid_: viewer (a viewer is an app), portal

**Connect panel**:
The card on an **Explorer** dataset page that says every way to reach the active Variable from outside that page:
for a program, its service endpoints (STAC, WMTS, XYZ tiles, EDR), behind the Connect toggle; for a person, the
**App links** that open it in an **App**, in the "View in" strip. Its header names the Variable. A name for the code
and the docs; the page's own words stay "Connect" and "View in". See #580, ADR 0063.
_Avoid_: access panel (**Download access** is who may download), integrations, API panel (it holds the apps too)
