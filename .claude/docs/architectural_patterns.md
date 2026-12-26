# GeoRiva Architectural Patterns

Patterns and conventions observed across multiple files in the codebase.

## 1. Registry Pattern (Plugin Discovery)

Two registries share the same structure: a class with `register()`, `get()`, and a module-level singleton
instance.

| Registry           | File                                      | Class                     | Singleton                     |
|--------------------|-------------------------------------------|---------------------------|-------------------------------|
| Format plugins     | `georiva/src/georiva/formats/registry.py` | `FormatRegistry`          | `format_registry`             |
| Data feed viewsets | `georiva/src/georiva/sources/registry.py` | `DataFeedViewSetRegistry` | `data_feed_viewset_registry`  |

**FormatRegistry** uses a class-method decorator (`@FormatRegistry.register`) that auto-indexes by name and
file extension. Lookup supports name, extension, or file-path-based detection with fallback (`get_for_file()`).

> **Note:** There is **no** analysis operator registry. The `analysis/` app ships two concrete,
> directly-wired modules (`timeseries/`, `zonal_stats/`) — not a generic `OperatorRegistry`. Any
> earlier reference to `analysis/registry.py` is stale; that file does not exist.

**Convention**: Always access registries via the module-level singleton, never instantiate directly.

## 2. Abstract Base Class + Protocol Pattern

Extensibility points use ABC with required class attributes and optional hook methods.

### Format Plugins

- **Base**: `formats/base.py` — `BaseFormatPlugin(ABC)`
- **Required class attrs**: `name`, `display_name`, `extensions`
- **Abstract methods**: `can_handle()`, `list_variables()`, `get_timestamps()`, `open_variable()`
- **Default implementations**: `extract_variable()`, `get_metadata_for_variable()`
- **Implementations**: `formats/grib.py`, `formats/netcdf.py`, `formats/geotiff.py`

### Data Sources

- **Protocol**: `sources/source.py` — `DataSource(Protocol)` defines the interface
- **Base**: `sources/source.py` — `BaseDataSource(ABC)` provides common functionality
- **Required class attrs**: `type`, `label`
- **Constructor validation**: Raises `ValueError` if `type`, `label`, or `fetch_strategy` missing
- **Template methods**: `get_time_window()` calls overridable `get_default_start_date()`,
  `advance_start_from_latest()`

**Convention**: New plugins subclass the base, set class attributes, implement abstract methods. The base handles
logging, config, and common helpers.

> **What a plugin declares:** a `DataFeed` subclass lists its collections and variables through
> `get_collection_definitions()`, which the wizard
> provisions. See `docs/architecture/plugin-parameter-contract.md`. `sources/parameters.py` also defines a
> `ParameterManifest` dataclass, but nothing reads it and there is no `describe_parameters()` hook.

## 3. Singleton Pattern

Module-level singleton instances used for cross-cutting services:

| Instance                     | File                      | Purpose                      |
|------------------------------|---------------------------|------------------------------|
| `storage`                    | `core/storage/manager.py` | Multi-bucket storage manager |
| `format_registry`            | `formats/registry.py`     | Format plugin lookup         |
| `data_feed_viewset_registry` | `sources/registry.py`     | Data feed viewset lookup     |
| `app`                        | `config/celery.py`        | Celery application           |

Access via import: `from georiva.core.storage import storage`

## 4. Multi-Bucket Storage Architecture

`core/storage/manager.py` — `StorageManager` wraps Django's storage backends with named bucket accessors.

**Bucket types** (`BucketType`): `INCOMING`, `SOURCES`, `ARCHIVE`, `ASSETS`, `ZARR`, `PUBLICATIONS`,
`QUARANTINE`, `PREVIEWS`

- `INCOMING` (`georiva-incoming`) and `SOURCES` (`georiva-sources`) carry `s3:ObjectCreated:*`
  notifications that trigger ingestion. There is no staging bucket: every feed ingests straight to published
  (ADR 0066 §8).
- `ARCHIVE` (`georiva-archive`) preserves raw inputs; `ASSETS` (`georiva-assets`) serves processed COGs and is
  public-read except under Restricted, non-public and inactive prefixes (ADR 0057); `ZARR` (`georiva-zarr`) holds Timeseries stores
  (ADR 0058); `PUBLICATIONS` holds what publisher plugins write through `PublicationSink` (ADR 0027);
  `QUARANTINE` holds refused push deliveries (ADR 0034); `PREVIEWS` (`georiva-previews`) a derived product's
  previews, expiring after a day (ADR 0066 §25, `processing/previews.py`).

**Flow**: `incoming`/`sources` → process → `assets` (with raw copy to `archive`); published Items → derivation → `assets`

**Key patterns**:

- Lazy bucket initialization via `@property` + `_get_bucket()` (e.g. the `zarr` property)
- Cross-bucket operations with S3 server-side copy optimization + local fallback (`transfer()`)
- Org-first, time-partitioned asset paths:
  `{org}/{catalog}/{collection}/{variable}/{year}/{month}/{day}/{filename}` — `build_asset_path()` takes a
  **required** `org`, so no caller can write outside an organisation's prefix. The first segment of every key on
  every bucket is the org slug; `Catalog.storage_prefix` is the one place `{org}/{catalog}` is spelled out.
  `core/storage/path_resolution.resolve_org_catalog()` is the only place a path's leading segments become a `Catalog`,
  and it never falls back to a default organisation
- The one exception, and it is a process boundary rather than a second opinion: the machine plane re-spells the
  same grammar where the ORM cannot reach. `core/machine_plane/addresses.py` builds Titiler/Martin URLs from it on the Django
  side, and `titiler-app/app/dependencies.build_cog_url()` reconstructs the key inside Titiler, which has no
  Django. Both are conventional restatements of `Catalog.storage_prefix`; a change to the grammar must touch all
  three. See ADR 0013
- Bucket configuration from Django settings (`GEORIVA_BUCKETS` in `config/settings/base.py`)
- **Where an asset's bytes are** (ADR 0043): an `Asset.href` is a bucket key or, for a Remote asset (ADR 0042),
  an upstream URL. `core/storage/asset_location.py` is the only place that tells them apart — read it through
  `asset.location` (`is_remote`, `key`, `public_url()`, `open_raster()`) or filter with `local_q()` / `remote_q()`;
  never test the href string yourself. Whole-asset readers open by range (`Bucket.open_raster`, an fsspec opener
  for GDAL), never `read_bytes`, and read in a `with`: its end raises what a failed read met (#1104)
- **A Store asset** (ADR 0044 §3) is a Remote asset whose href is a whole Upstream store: `format=ZARR`, the same
  href on every asset of the collection, the array's path in `Asset.store_array`, and the slice in its Item's
  reference time and valid time. Ask `asset.location.is_store` or filter with `store_q()`; `open_raster()` refuses
  one. Zonal statistics are computed over one only when someone views its area map
  (ADR 0065 §12): what computes them as data arrives, recovers them or backfills them selects `format=COG`. A time
  series reads one through `values.session()`, at most `GEORIVA_TIMESERIES_MAX_STORE_STEPS` steps a request
- **A vector Store asset** (ADR 0048) is a store collection's wind speed or direction: its Variable has a vector
  `transform_type` and `u_component` / `v_component` sources naming two mapped arrays, and its asset has an empty
  `store_array`. Ask `asset.store_vector` (a `VectorComponents`, or `None`) — never test `store_array` yourself. It
  is computed when read, by `core/values/store.py` and by `titiler-app/app/store.py` (the same arithmetic as
  `geoprocessing.wind`, restated across the process boundary; each side pins the same values). Its published entry
  names `vector: {u, v, transform}` in place of `array`, and STAC names `georiva:vector`
- **Where Titiler finds a Remote asset** (ADR 0043 §3): Titiler derives a local COG's URL from the request path and
  consults no row, so a Remote asset's href is published to it. `core/machine_plane/remote_assets.py` writes one
  Redis hash per Variable (timestep → href, plus a `published` marker), for every visibility tier; the tile-config
  callback answers `?time=` with `remote_href` as the miss path, `public`-only. A Store asset's value is instead
  `store_entry` as JSON — store, array, and the harvesting feed's `pinned_chunk_locations` — answered on the miss
  path as `remote_store`; Titiler selects the run and step by value among the store's coordinates (ADR 0044 §9)
- **Which data a timestep holds** (ADR 0021's last amendment, #1080): a rewritten COG keeps its key, so Django publishes a
  data version per timestep (`core/machine_plane/data_versions.py`) and Titiler makes GDAL forget the address when it
  changed (`titiler-app/app/freshness.py`). `AssetMaterializer.write_cog` marks the timestep before it overwrites, and
  an `Asset` save publishes on commit; code that writes Asset rows with `update` calls `data_versions.publish_drawn_assets`,
  which publishes the Remote assets too.
  A picture's `v=` is `{render token}-{data version}`, spelled by `addresses.py` and checked by
  `titiler-app/app/middleware.py`: change both together
- **A switched-off Variable is told to Titiler by silence** (#1080): `warm_variable` and `publish_remote_assets`
  read `is_active` from the row and drop its palette keys and its remote-assets hash when it is off, and the callback
  answers 404. Publish through those two, never by writing a key yourself. Its data versions are kept: they draw nothing
  without a render config, and are right when it is switched back on
- **Titiler reads a store itself** (`titiler-app/app/store.py`, ADR 0044 §9, §11): it discards the repository's own
  virtual chunk containers and builds anonymous ones for the pinned `s3://`/`gs://` prefixes only. This restates
  core across the process boundary — `store.open_repository` ↔ `harvest/upstream.open_repository`,
  `store.place_kind` ↔ `harvest/asset_hosts.chunk_place`, and Titiler's field decoding (`store._decoded`, its
  grid and axes) ↔ core's one store decoder, `core/values/store.py` (`store_coordinate`, `_decoded`, `_grid`,
  `_axes`, `repository_storage`, `refused_place`), which `harvest/upstream.py` also reads stores through — and a
  change to one must touch the other; tests on each side assert the container override. A harvest republishes its
  mapped Variables at the end of a run; an `Asset` save or delete updates its one field. Anything else that
  rewrites hrefs with `.update()` must call `publish_drawn_assets`. Timeseries read local and Remote assets alike by
  Direct read through the read module (`core/values/`: `session.point_series` / `area_series`, ADR 0046 §10,
  ADR 0058)

## 5. Service Layer Pattern

`ingestion/service.py` — `IngestionService` encapsulates all business logic for file processing.

**Characteristics**:

- Stateless orchestrator (`__init__` holds only a logger and a `SourceFileManager`)
- Single public entry point: `process_file()`
- Composes multiple collaborators: format plugins, clipper, asset writer (a COG only; textures are encoded on
  demand, ADR 0021)
- Returns a rich result object: `IngestionResult` dataclass (`ingestion/result.py`)

Other stateless services follow the same shape: `analysis/timeseries/service.py` (`TimeseriesService`)
and the `analysis/zonal_stats/service.py` functions.

**Convention**: Views/tasks call the service; the service calls models and utilities. Models never call services.

## 6. Distributed Lock Pattern

`ingestion/models.py` — `FileIngestion` implements atomic locking with crash recovery.

**State machine**: `pending` → `processing` (locked) → `completed` | `failed`

**Key methods**:

- `acquire()`: Atomic lock via `filter().update()` — only one worker wins
- `mark_completed()` / `mark_partial()` / `mark_failed()`: State transitions; given `locked_by`, they apply only while
  that worker holds the lock and return whether they did
- `beat()`: The worker's heartbeat, per timestep and variable; False once the lock is another's (`LockLost`)
- `is_stale` property: Detects crashed workers: no heartbeat for `LOCK_TIMEOUT` (30 min), however long the run
- `reset_stale_locks()`: Reclaims stale locks for retry
- `updated_at`: when the row last changed. `FileIngestionQuerySet.update()` moves it, so no transition sets it; a
  heartbeat alone does not. A pending file is overdue, a finished one is pruned, and lists are ordered by it

A Collection's recorded extent is widened only through `Collection.widen_extent()`: one conditional `UPDATE` with
`LEAST`/`GREATEST`, because every writer holds an instance another may have overtaken. Whatever adds an Item calls it
after the Item is written. It narrows only through `Collection.recalculate_extent()`, from the Items that remain: any ORM
delete of Items asks for one per transaction (`core/extent_recalculation.py`, task `recalculate_extents`; by hand, the
command of that name). What an Item says of its Assets' grids and area is written by `core/grids.py`'s `settle(row, asset)`
only, called under the Item's lock after an Asset is written; ask `Asset.grid` and `Asset.extent` where cells are. Code that replaces an existing Item's `bounds` calls `item_moved(item, was)` after it, in the same
transaction: `update()` sends no signal, and it asks only where the Item left an edge of the recorded extent. A writer locks the row `FOR KEY SHARE`, which writers share, and a recalculation `FOR UPDATE`
before it reads the Items: without that, one could narrow the row after a writer found it wide enough and before that
writer's Item was committed.

The same locking + sweep pattern, for derived artefacts, is `core/build_discipline/` — `BuildDisciplinedModel`
(`pending → building → ready → stale → failed`, `LOCK_TIMEOUT`, claim at dispatch, `sweep_builds`; ADR 0027).

**Convention**: Ingestion tasks do not use Celery retries (`max_retries=0` in `ingestion/tasks.py`). Recovery is
handled by the `sweep_unprocessed` periodic task which resets stale locks, scans for untracked files, and
retries failures.

## 7. Celery Task Conventions

**Queue routing** — four queues, each with its own worker, split by *what waits on the task*, not by how heavy
it is (ADR 0025, ADR 0037):

- `georiva-default`: Lightweight tasks (sweeps, cleanup, scheduling) and harvests (ADR 0042 §11)
- `georiva-ingestion`: Fetch and extraction — and nothing else. One pool process by default, so this queue is a
  strict FIFO and anything on it delays every file behind it. The admitted set is closed and asserted in
  `ingestion/tests/test_queue_routing.py`
- `georiva-processing`: Derived work something waits on — derivation units and publishes
- `georiva-bookkeeping`: Per-asset bookkeeping nothing waits on — zonal stats and a Timeseries store's update
  (ADR 0058). Its own worker, so a fan-out cannot sit in front of a publish; sweep-recoverable
- `georiva-previews`: A product's preview, which a person at its page waits on, and nothing else. Its own worker,
  so a preview never waits behind a product's backfill of hundreds of units on `georiva-processing` (ADR 0066 §25)

Declare the queue on the task and dispatch with `delay(...)`. `apply_async(queue=...)` silently overrides the
declaration, so the same test walks the package AST and fails if any dispatch site names a queue. A task that declares
none runs on `georiva-default` (`CELERY_TASK_DEFAULT_QUEUE`); core's own must each declare one.

**Task patterns** (seen in `ingestion/tasks.py` and `core/tasks.py`):

- `bind=True` for access to `self.request.id` (worker ID for locking)
- `acks_late=True` — message acknowledged only after completion. A task whose process is killed then goes back to the
  head of its queue, without limit: one that can exhaust the worker's memory and holds no lock sets
  `reject_on_worker_lost=False`, and a fetch is acknowledged as it starts, as its sweep recovers it (ADR 0071)
- A worker asked to stop gives its tasks `GEORIVA_CELERY_WORKER_STOP_SECONDS` (240), then hands them back to the queue
  (`config/celery.py`); the compose files' `stop_grace_period` must stay longer (ADR 0071)
- Late imports inside task body to avoid circular imports
- `sync` parameter on sweep tasks for testability: `dispatch = task.delay if not sync else task.run`

**Retries**: Ingestion tasks use `max_retries=0` (recovery via `sweep_unprocessed`). Newer, idempotent tasks use
bounded retries instead — e.g. `analysis/zonal_stats/tasks.py` (`compute_boundary_zonal_stats`, `max_retries=3`).
A derived product's unit is retried by `sweep_derivations`, with backoff kept on its row (`DerivationRun.retry_due`).

**Periodic task registration** via an `@app.on_after_finalize.connect` receiver that hands a list of
`PeriodicSpec`s to `register_periodic_tasks` (`utils/periodic.py`), which creates the schedule records.

## 8. Lazy-First Data Access

`formats/base.py` (module docstring) — Data is accessed lazily by default, materialized only when needed.

**Pattern**:

1. `open_variable()` → context manager yielding `VariableInfo` with dask-backed `xr.DataArray`
2. `extract_variable()` → convenience that calls `open_variable()` + `.compute()`
3. `get_metadata_for_variable()` → reads bounds/CRS without touching pixel data

**Data carriers**:

- `VariableInfo`: Lazy data + spatial metadata, with `.compute()` method
- `ExtractedVariable`: Materialized numpy array + metadata

## 9. Partial Failure Handling

`ingestion/service.py` — Multi-level try/catch that allows partial success.

**Levels** (from outer to inner):

1. File-level: Catches all exceptions, records in `IngestionResult.errors`
2. Collection- and timestep-level: each failure is recorded with `IngestionResult.add_loss`, which sets `incomplete`
3. Variable-level: Individual variable failures tracked in `failed_variables` list
4. Asset-level: Per-asset save operations independently guarded

**Convention**: Errors are captured and logged at each level without re-raising. Processing continues for remaining
items. `IngestionResult.success` means the whole file went in. A file of which anything was lost is recorded
`failed` through `FileIngestion.mark_partial` (`is_partial`, event outcome `partial`): its source is kept, the Sweep
retries it up to `MAX_RETRIES`, and it opens its model run without counting as arrived. The source is archived and
deleted (`SourceFileManager.settle`) only after `completed` is recorded; until that is done the row is
`source_unsettled`, and the Sweep finishes it.

A key written again after its row ended goes through `ingestion/rewrites.py`: `unread_write` says whether the last
attempt read what is stored (`FileIngestion.read_version`), and `take_up_fetched_again` decides for `sources`, where only
changed content is ingested and an unchanged copy is deleted. Compare content by ETag or `read_digest`, never by version.

What the file does not hold (a variable, or one at some steps) is not a failure: `IngestionResult.add_not_held` notes
it, `FileIngestion.not_held` keeps it for the file's page, and the file completes. So a format plugin raises for what
it cannot read and answers "no times" only for what is not there. A file holding none of what is asked of it fails.

## 10. Wagtail Hook Integration

Multiple apps register Wagtail admin customizations via `wagtail_hooks.py` files:

| App             | File                                    | Hooks used                                                                                              |
|-----------------|-----------------------------------------|---------------------------------------------------------------------------------------------------------|
| core            | `core/wagtail_hooks.py`                 | `register_admin_urls`, `register_admin_menu_item`, `register_admin_viewset`, `construct_main_menu`, `register_icons`, `construct_homepage_panels`, `construct_homepage_summary_items`, `construct_settings_menu`, `register_settings_menu_item`, `insert_global_admin_css`, `register_log_actions`, `before_bulk_action`, and core's own Maps & styling menu hook |
| organisations   | `organisations/wagtail_hooks.py`        | `register_admin_urls`, `register_admin_viewset`, `register_settings_menu_item`, `construct_homepage_panels`, `construct_explorer_page_queryset`, `construct_page_chooser_queryset`, `construct_admin_api`, `insert_global_admin_css`, `insert_global_admin_js` |
| sources         | `sources/wagtail_hooks.py`              | `register_admin_urls`, `register_admin_viewset`, `register_permissions`                                 |
| ingestion       | `ingestion/wagtail_hooks.py`            | `register_admin_urls`, `register_permissions`                                                           |
| events          | `events/wagtail_hooks.py`               | `register_admin_urls`, `insert_global_admin_css`, core's Instance settings-group hook                   |
| accounts        | `accounts/wagtail_hooks.py`             | `register_admin_urls`, `register_account_menu_item`                                                     |
| downloads, harvest, processing, timeseries_store, visualization | each app's `wagtail_hooks.py` | `register_admin_urls` only                                              |
| zonal_stats     | `analysis/zonal_stats/wagtail_hooks.py` | `GEORIVA_AFTER_SAVE_ASSET` — not an admin hook: it enqueues zonal stats when an asset is saved, for a Collection that computes them as data arrives |

**Convention**: Each app owns its admin integration. ViewSets are registered via hooks, not in `INSTALLED_APPS`. Menu
items use FontAwesome SVG icons via `wagtailfontawesomesvg`.

## 11. STAC-Aligned Data Model

Core models mirror the STAC specification hierarchy:

```
Topic (thematic tag) ──M2M──→ Catalog ──1:N──→ Collection ──1:N──→ Variable
                                                  Collection ──1:N──→ Item ──1:N──→ Asset ──N:1──→ Variable
```

- **Catalog** (`core/models/catalog.py`): Top container, maps to STAC Catalog. Owns file_format, boundary, clip_mode.
  Ask `core/boundaries.py`'s `boundary_to_clip_to(catalog)` what to cut its data to, never `catalog.boundary`: it raises
  `BoundaryLost` where the boundary was deleted (ADR 0038).
- **Collection** (`core/models/collection.py`): Dataset within catalog. Owns temporal config (time_resolution, forecast
  settings), `boundary_stats_timing` (when area statistics are computed: Off for a new one, ADR 0065) and
  `boundary_stats_levels`. It carries no link to what feeds it: a feed (`DataFeed`, `PushFeed`,
  `HarvestFeed`) points at its Catalog.
- **Variable** (`core/models/variable.py`): Measured quantity. Maps raw source bands via a `sources` StreamField
  (`primary` / `u_component` / `v_component` `SourceBlock`s) plus a `transform_type` (`PASSTHROUGH`,
  `VECTOR_MAGNITUDE`, `VECTOR_DIRECTION`) — i.e. it supports both passthrough and derived (vector) variables.
  `has_area_map` off: no area map, and nothing computes its area statistics (ADR 0065).
- **Item** (`core/models/item.py`): Single spatiotemporal granule. A plain table with `PRIMARY KEY (id)` — not a
  hypertable (ADR 0047) — with `time` (valid_time) and `reference_time` for forecasts. The foreign keys to it are real
  constraints; only `BoundaryZonalStats` is a hypertable.
- **Asset** (`core/models/item.py`): One Variable's data for one Item — a COG, or a Store asset (`format=ZARR`,
  ADR 0044); unique on `(item, variable, format)`. An Item belongs to a Collection, not to a Variable.

**Convention**: Models split into separate files under `core/models/`, re-exported from `__init__.py`.

## 12. Settings Split Pattern

`config/settings/base.py` → `dev.py` → `production.py`

- **base.py**: All shared config, reads `.env` with `env` from `config/env.py`: blank means
  the default, and so does a value it cannot read, with a line in the log (see CLAUDE.md, Configuration)
- **dev.py**: Imports `from .base import *`, sets `DEBUG=True`, permissive CORS
- **production.py**: Production-only overrides (security headers, etc.)

**Environment variables**: All prefixed with `GEORIVA_` for app-specific settings. Standard `AWS_*` prefix for S3/MinIO.
`CELERY_*` prefix auto-namespaced by Celery.

**Storage backends**: Dynamically registered per-bucket in a loop over `GEORIVA_BUCKETS`, supporting both S3 and local
filesystem.

## 13. URL Routing Convention

Hierarchical `include()` pattern:

```
config/urls.py  →  api/urls.py  →  stac/urls.py
                                →  edr/urls.py
                                →  analysis/urls.py → analysis/timeseries/urls.py
                                →  wmts/urls.py, downloads/urls.py, pages/datasets/urls.py
                                →  task_ferry (jobs) / tile-config / runs / upload-sessions
                                →  each plugin's `api_urls` (after core's; ADR 0028)
```

- API apps define `app_name` for namespacing (e.g. `stac/urls.py`); `analysis/urls.py` does not
- RESTful nesting for STAC
- Wagtail catch-all at the end of `config/urls.py`
- Bucket notifications (MinIO events) are **not** an HTTP route — they arrive via a Redis list consumed by `minio-consumer`.

## 14. Result Dataclass Pattern

Multiple subsystems return structured result objects instead of raw tuples:

| Dataclass           | File                  | Purpose                                     |
|---------------------|-----------------------|---------------------------------------------|
| `IngestionResult`   | `ingestion/result.py` | File processing outcome with error tracking |
| `VariableInfo`      | `formats/base.py`     | Lazy data + spatial metadata                |
| `ExtractedVariable` | `formats/base.py`     | Materialized array + metadata               |

**Convention**: Use `@dataclass` with `field(default_factory=list)` for mutable defaults. Include computed properties
for derived values (e.g., `size_reduction_percent` in `ingestion/result.py`).
