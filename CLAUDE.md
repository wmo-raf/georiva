# GeoRiva

Geospatial Raster Ingestion, Visualization & Analysis platform. Ingests gridded raster data (GRIB, NetCDF, GeoTIFF) from
source plugins and push feeds, harvests upstream STAC catalogs and stores in place, processes into cloud-optimized
COGs, indexes as STAC-compliant catalogs, and serves via STAC API, EDR API, WMTS, and the Titiler/Martin tile servers.

Target domain: spatio-temporal environmental data, such as weather, climate, and ocean models, for African National
Meteorological Services.

## Tech Stack

- **Framework**: Django 6.x + Wagtail 7.x (CMS/admin)
- **Database**: PostgreSQL 18 + TimescaleDB + PostGIS (TimescaleDB HA image), fronted by PgBouncer
- **Object Storage**: MinIO (S3-compatible), multi-bucket (incoming, sources, archive, assets, zarr, publications,
  quarantine, previews)
- **Task Queue**: Celery + Redis (five queues: `georiva-default`, `georiva-ingestion`, `georiva-processing`, `georiva-bookkeeping`,
  `georiva-previews`)
- **Event Bus**: MinIO bucket notifications → Redis list → `minio-consumer` (no MQTT/Mosquitto)
- **Tile Servers**: Titiler (raster, FastAPI, `titiler-app/`); Martin (vector/MVT from PostGIS)
- **Data Libraries**: xarray, rasterio, cfgrib, dask, geopandas; icechunk + zarr
- **API**: Django REST Framework + drf-spectacular (OpenAPI)
- **Frontend**: STAC Browser (Radiant Earth); core ships no Vue — a plugin's web app brings its own bundle
- **Container**: Docker Compose (17 services: 16 long-running + the one-shot `georiva-plugins` installer), Nginx
  reverse proxy + tile auth gateway (`georiva-web-proxy`)
- **Package Manager**: uv — core is a standalone project (`georiva/pyproject.toml` + `georiva/uv.lock`), and so is
  the tile server (`titiler-app/pyproject.toml` + `titiler-app/uv.lock`); repo-root `pyproject.toml` is a dev
  workspace overlay that ties in plugins
- **Python**: 3.12+

## Project Structure

```
georiva/src/georiva/          # Main Django application
├── config/                   # Django settings, URLs, Celery, WSGI/ASGI
│   └── settings/             # base.py, dev.py, production.py
├── core/                     # STAC-aligned data models (Catalog, Collection, Variable, Item, Asset)
│   ├── models/               # Split per-entity: catalog.py, collection.py, item.py, variable.py
│   ├── storage/              # Objects in buckets and the keys naming them
│   │                         #   manager.py (Bucket + StorageManager singleton),
│   │                         #   path_resolution.py, filename.py, asset_cleanup.py
│   │                         #   raster_opener.py — never hand rasterio an `opener` any other way: a read that
│   │                         #   raises inside one can abort the process (#1104)
│   ├── menus.py              # The admin menus core owns and plugins register into: Publications and Apps
│   │                         #   (top level), and Settings' groups Maps & styling, Website, Instance — one hook
│   │                         #   each; `open_web_app_item(plugin)` links to where a plugin's app is served
│   ├── machine_plane/        # Where the tenant travels in the address (ADR 0013/0015)
│   │                         #   addresses.py, auth_view.py, config_view.py, palette_cache.py,
│   │                         #   data_versions.py (which data each timestep holds: whoever writes an Asset's row with a
│   │                         #   queryset `update` publishes it, #1080),
│   │                         #   remote_assets.py (where Titiler finds a Remote asset, ADR 0043, or a Store
│   │                         #   asset's store, array and pins, ADR 0044 §9)
│   ├── lead_times.py         # A lead time written out exactly: `lead_label` ("+1h30min"; an Item's own is `item.lead_label`)
│   │                         #   and `iso_duration` ("PT1H30M") — never round one to hours
│   ├── raster_crs.py         # The CRS a collection's rasters are in, asked of its Items; `Collection.crs` is the extent's
│   ├── extent_recalculation.py # After Items are deleted, asks once per commit for the extent of what is left
│   ├── grids.py              # The grid is each Asset's (`Asset.grid`, `Asset.extent`); `settle` makes the Item say
│   │                         #   what is true of all its Assets. Never read a grid off an Item for one of its Assets,
│   │                         #   and set one beside values read through `core.values` as `asset.grid.as_read` (ADR 0046 §10)
│   ├── concurrency.py        # `held` and `a_slot`: Redis limits on what runs at once across the instance
│   ├── values/               # What values an asset holds (ADR 0046 §10): `values.session()` reads a field,
│   │                         #   window, point or series of a local or Remote COG, north-up float32 / NaN;
│   │                         #   `values.readable(assets)` narrows a queryset to the assets it can read (COG
│   │                         #   or Store asset) — callers ask it, never filter on `format` themselves (the one exception:
│   │                         #   zonal statistics computed as data arrives are COG-only and select `format=COG`);
│   │                         #   store.py reads a Store asset: its store opened once per session at one
│   │                         #   snapshot (or kept by the process for a session given `stores_opened_since`, #984), with its feed's Pinned locations only (ADR 0044 §11, ADR 0046 §12);
│   │                         #   a vector Store asset (`asset.store_vector`) is computed from its u and v (ADR 0048).
│   │                         #   longitudes.py lays a 0..360 grid out from 180 west (Titiler's copy: `app/longitudes.py`);
│   │                         #   Every value reader goes through it; core/tests/test_values_guard.py fails
│   │                         #   any other rasterio.open / xarray.open_* / read_bytes outside its allow-list
│   ├── build_discipline/     # Shared build discipline (ADR 0027/0054/0055): states, dispatch, heartbeat, sweep
│   ├── publishing/           # `PublicationSink` (sink.py) and completion markers — how a plugin writes objects (ADR 0027)
│   ├── style_catalogue/      # Bundled style-template catalogues (earthkit-plots, Magics; ADR 0050)
│   ├── conditional_fields.py # A field shown only for what another holds: `ConditionalFieldsMixin`, `ShownWhen`; the rules
│   │                         #   are "Conditional fields" in `.claude/docs/ui_patterns.md`
│   ├── secret_fields.py      # `SecretFieldsMixin`: a form's `PasswordInput` fields never send a saved key back to the page
│   ├── boundaries.py         # What a catalog's data is cut to (`boundary_to_clip_to`), and catalogs kept clipped when
│   │                         #   boundaries are loaded again or deleted (`Catalog.lost_boundary`, ADR 0038)
│   ├── web_apps.py           # Plugin page routes: `WebApp`, mounts, app links (ADR 0039/0063)
│   ├── views/                # Wagtail admin surface. A Catalog, Collection or Variable is created by a wizard
│   │                         #   and changed one Settings tab at a time; none has an add or edit form (ADR 0059).
│   │                         #   admin.py — the Catalogs index and the Collection page (read-only panels, one
│   │                         #   "Settings" button). The index is one tree of Catalog → Collection → Variable
│   │                         #   (catalog_tree.py builds its rows; `index_url(node)` opens it at a row), changing
│   │                         #   nothing itself. Its look and behaviour are the shared tree's — static/core/css/tree.css,
│   │                         #   static/core/js/tree.js, templates/core/tree/ — which the Download access page uses too;
│   │                         #   its badges are the shared ones the Feeds listing uses too — badges.py, static/core/css/badges.css,
│   │                         #   templates/core/badges/; cards.py is the card listing (`CardListingMixin`, `CardRow`, `ChipGroup`)
│   │                         #   with templates/core/cards/, static/core/css/cards.css and the status chip
│   │                         #   (templates/core/status/_chip.html, status.css); feeds.py is the Feeds listing, built
│   │                         #   on it, and feed_history.py reads each card's strip of recent runs or deliveries, in a
│   │                         #   fixed number of queries;
│   │                         #   month_calendar.py is the month calendar (a square a day, coloured by how it went,
│   │                         #   strengthened by how busy against its schedule); feed_calendar.py reads a feed's runs
│   │                         #   or deliveries into it, for the Runs and Deliveries tabs' Calendar view;
│   │                         #   feed_health.py is the home page's Feed health panel (ADR 0064), read from the
│   │                         #   listing's own rows: five groups of feeds, then those needing attention, with why;
│   │                         #   object_page.py is what every Object page shares (header, tabs, activity list;
│   │                         #   templates/core/object_page/, static/core/css/object_page.css);
│   │                         #   feed_page.py is a feed's page, one shell whatever its kind (ADR 0060): the card's
│   │                         #   header as a panel (static/core/css/panel.css, the Collection page's too) with a rhythm band
│   │                         #   (last runs or deliveries, the last one, what happens next), then a strip of tabs, each
│   │                         #   kind's tabs declared there; every tab, and every page under one,
│   │                         #   extends templates/core/feeds/page/base.html with `shell_context`;
│   │                         #   feed_collections.py is its Collections tab: the collections it fills
│   │                         #   (`feed.filled_collections()`, never a derived product's output), to look at only;
│   │                         #   feed_settings.py is a feed's Settings tab (ADR 0061): a strip of steps that
│   │                         #   follow its wizard (`steps()`), each a page extending templates/core/feeds/settings/
│   │                         #   base.html with `settings_context`; its Catalog, Collections and Variables are
│   │                         #   changed there, their own SettingsTabs served under the feed (`FeedFrame`), and
│   │                         #   their Download access too;
│   │                         #   viewsets.py — Catalog keeps its index and delete, Collection its delete, Item and
│   │                         #   Asset their listings; closed_forms.py (`NoDefaultFormsViewSetMixin`) takes the
│   │                         #   add and edit routes out, and core/tests/test_no_default_forms.py fails if one
│   │                         #   resolves again for any of the five models, a plugin's registration included;
│   │                         #   settings_tabs.py — a `SettingsTab` is one concern with its own address, form and
│   │                         #   Save; a `SettingsArea` is one kind of object's tabs, permission and tenancy;
│   │                         #   catalog_settings.py, collection_settings.py, variable_settings.py declare them;
│   │                         #   summary_items.py
│   └── tests/                # One module per subject
├── ingestion/                # Data ingestion pipeline
│   ├── service.py            # Main IngestionService (orchestrates full pipeline)
│   ├── tasks.py              # Celery tasks (process_incoming_file, sweep_unprocessed)
│   ├── models.py             # FileIngestion (distributed locking, state machine), WrittenVariable (the times a file
│   │                         #   wrote each Variable at, by which its data is told from another file's), RunIngestion, PushFeed, Delivery
│   ├── rewrites.py           # A key written again after its file ended: a fetched file is ingested only if its content
│   │                         #   changed, else its copy is deleted; anything sent over a failed file is ingested
│   ├── extractor.py          # Data extraction
│   ├── asset_writer.py       # COG asset writer (encoded textures on-demand, ADR 0021)
│   └── clipper.py            # Boundary clipping (clip_mode none/bbox/mask; `display` crops only the map, ADR 0038)
├── formats/                  # Format handler plugins (GRIB, NetCDF, GeoTIFF)
│   ├── base.py               # BaseFormatPlugin ABC
│   ├── field_name.py         # A field named with what tells it apart: `t (isobaricInhPa=850)`, `tp (run_start)`
│   └── registry.py           # FormatRegistry (decorator-based registration)
├── sources/                  # Data source plugin framework
│   ├── source.py             # DataSource protocol + BaseDataSource ABC
│   ├── loader.py             # Loader orchestrates fetch → store
│   ├── fetch_run_spine.py    # FetchRun lifecycle around a pluggable loop (ADR 0031/0042)
│   ├── feed_tick.py          # A feed's tick, one collection per task on georiva-ingestion (ADR 0068)
│   ├── run_heartbeat.py      # A running FetchRun's heartbeat thread; the recovery sweep interrupts one gone quiet (ADR 0031 §9)
│   │                         #   A run's loop names its stages on `result.progress` (core/phases.py, the tracker
│   │                         #   builds use too), saved to `FetchRun.phases` and shown on its run page (ADR 0031 §10)
│   └── registry.py           # DataFeedViewSetRegistry
├── harvest/                  # Harvest — indexes an Upstream STAC catalog as rows whose assets point upstream (ADR 0042)
│   ├── models.py             # HarvestFeed (a DataFeed species) + VariableMapping
│   ├── wizard_views.py       # Harvest Feed Wizard (address → collection → verdict → images and files → save) + Re-check upstream;
│   │                         #   for an Upstream store, step 4 picks arrays and confirms each place its data lives (ADR 0044)
│   ├── setup.py              # Provisions catalog, feed, collection, Variables and mapping together or not at all
│   ├── forms.py              # The admin form, edit-only: window, cadence, mapping rows (keys the survey saw)
│   ├── upstream.py           # Upstream catalog client seam — the only place remoteness lives; StacApiClient (an API, or a
│   │                         #   catalog of plain files), the probe that opens an Upstream store, `open_repository`:
│   │                         #   a store's data is followed into the confirmed places only (ADR 0044 §11), and
│   │                         #   `list_held_steps`: which steps of the runs in a window a store holds, asked by key
│   ├── asset_hosts.py        # Asset host allowlist: https, allowed host, public address; pinned s3:// buckets (ADR 0042 §9);
│   │                         #   `chunk_place`: the kinds of place a store's data may be pinned in (ADR 0044 §11)
│   ├── survey.py             # Upstream survey: a collection's shape, raster assets and file locations, before a feed exists;
│   │                         #   the verdict on an Upstream store (map-shaped and decodable, or why not) and which of
│   │                         #   its arrays can become Variables
│   ├── runs.py               # A store harvest's model runs: opened, closed as `store_held`, settled runs not asked
│   │                         #   again, reopened by a re-check ("Run now"), forgotten once aged out or replaced (ADR 0044 §6, §7)
│   ├── drops.py              # What a harvest dropped by its collection's settings or its window (`HarvestDrop`), noted as it
│   │                         #   goes: how a product tells a dropped input from a lost one (ADR 0042 §14)
│   ├── harvester.py          # The harvest loop, on the run-tracking spine; no FetchedFile rows. `_listed` is the one
│   │                         #   place it asks which shape its Upstream is: a store's Held steps become items, each
│   │                         #   with a Store asset (`format=ZARR`, `store_array`) per array held there (ADR 0044 §6),
│   │                         #   and one, naming no array, per vector Variable whose u and v are both held (ADR 0048)
│   ├── materialize.py        # A feed's materialization window: each harvest sends its in-window Remote COGs to
│   │                         #   `georiva-ingestion`, which fetches them past the allowlist and rewrites the same
│   │                         #   Asset local via `AssetMaterializer`; it leaves the Jurisdiction (ADR 0042 §8)
│   └── testing.py            # FakeUpstream — the fake upstream client; `become_store` makes it an Upstream store,
│                             #   and `hold` / `release` say which steps it holds. LocalStore — a real Icechunk store
│                             #   on disk that `core.values` reads in place of a store's address, and `harvest()`
│                             #   indexes as a store feed's rows, for a test that needs values (ADR 0042 §13)
├── processing/               # Derivation engine — the write-side counterpart of the Loader (ADR 0005)
│   ├── engine.py             # Generic run loop: enumerate → resolve → readiness → compute → register; it runs
│   │                         #   derived products only (there are no recipes, ADR 0066 §1)
│   ├── units.py              # What the engine passes around: ProductionUnit, ResolvedInput, OutputItem/OutputAsset,
│   │                         #   unit_hash, compute_input_hash
│   ├── staleness.py          # Whether a unit's inputs changed since its output was made, or only aged out (`input_state`):
│   │                         #   the engine and the sweep ask here, never compare a run's `input_hash` themselves
│   ├── invocation.py         # The sweeps and redispatch of known units: stale inputs, stale locks, parked and
│   │                         #   failed units, forward invalidation through DerivationLink
│   ├── models.py             # DerivationRun, DerivationLink (lineage: derived Item ← source Item),
│   │                         #   DerivedProduct, ProductOutputPublished / ProductOutputRetracted (ADR 0066)
│   ├── products/             # Derived products, one module per concern, all imported from `processing.products`:
│   │                         #   create.py (new_product fills each load's unit, from_template), checks.py
│   │                         #   (validate), lifecycle.py (plan/publish: rebuild on a digest change, only
│   │                         #   add/retract units on a variant change; process versions followed; pause/resume,
│   │                         #   `delete(keep_outputs=)`), drafts.py (draft beside live, ADR 0066 §12: `edit`,
│   │                         #   `edited`, `discard_draft`), reading.py (inputs/readers_of/producer_of),
│   │                         #   unit_list.py (units, `run_units`, product_units by engine type `product:<pk>`),
│   │                         #   run_modes.py (what fixed/per_run/per_arrival decide), forecast_runs.py (the runs a
│   │                         #   per-run product is run for, of a forecast or of another product's output),
│   │                         #   forecast_windows.py (whether a run holds a whole window), arrivals.py, signals.py,
│   │                         #   engine_adapter.py (`ProductUnits`: a product as the engine sees it), events.py,
│   │                         #   level_styles.py (the colour and name each level of areas is shown with: beside the
│   │                         #   arguments, never in them, so a change rebuilds nothing, ADR 0067 §4)
│   ├── previews.py           # One unit up to any step, on georiva-processing, into the `previews` bucket
│   │                         #   (expires after a day): no Item, no lineage; cached by digest, arguments, unit
│   ├── workflows/            # openEO graphs: processes.py (`@process`, `process_registry`, its catalogue;
│   │                         #   plugins' `processes` modules discovered), standard.py, load.py
│   │                         #   (`load_collection`), run.py (`run_graph`, `digest`), templates.py
│   │                         #   (`ProductTemplate`, `template_catalogue`: core's product_templates.py and each
│   │                         #   plugin's `product_templates` module)
│   ├── views/                # Derived products in the admin (ADR 0066 §21): listing.py (Card listing),
│   │                         #   product_page.py (Object page; permissions view/add/change/publish/delete/
│   │                         #   view_json), settings.py (Settings steps), wizard.py (from a template),
│   │                         #   preview.py (the preview page, MapLibre), forms.py, steps.py
│   └── product_templates.py  # Core's generic templates (climatologies); domain ones live in their plugin
├── geoprocessing/            # Pure compute library — no Django, no storage, no request layer
│                             #   algebra.py, calendar.py, geojson.py (`read_geometry`: a client's GeoJSON geometry, read or
│                             #   refused with a ValueError), placement.py (a raster's extent in longitude and
│                             #   latitude; its own edges are never cut; `is_lon_lat`, never rasterio's `is_geographic`, says
│                             #   whether a CRS is in them — Titiler's copy: `app/longitudes.py`, change both together),
│                             #   regrid.py, temporal.py, wind.py, zonal.py
├── organisations/            # Multi-tenancy (ADR 0011–0018)
│   ├── ownership.py          # scope_rows / belongs_to_active_org — the tenancy choke point
│   ├── access.py             # may_see_private, require_active_org
│   ├── scoping.py            # OrgScopedViewSetMixin and the viewset seams; the guard on routes naming any model
│   ├── bulk_actions.py       # Wagtail's one bulk-action route, pages and snippets alike, on this org's rows only
│   ├── claimed_routes.py     # as_wagtail_serves_it: wraps a view that takes over one of Wagtail's admin routes
│   ├── pages_api.py          # The admin's pages API, inside the org's tree
│   └── pages.py              # Closes Wagtail's own pk-taking page views (ADR 0016)
├── stac/                     # STAC API (views, serializers, URLs)
│                             #   filters.py is the one reader of an items listing's and a search's parameters, by GET and
│                             #   POST: one that cannot be read is a 400 naming it, never dropped; paging.py pages them
├── edr/                      # EDR API — metadata plane only (data queries not yet implemented)
├── analysis/                 # Analysis modules: timeseries/ + zonal_stats/ (no operator registry);
│                             #   timeseries reads each asset in the window by Direct read, local or Remote (ADR 0058)
├── timeseries_store/         # Timeseries store (ADR 0058): a Full Zarr Collection's Icechunk repo on the zarr bucket,
│                             #   one chunk per run; a closing run rebuilds it on `georiva-bookkeeping`, a beat sweep backs it up;
│                             #   switching to Full Zarr backfills it one run per task, back to Direct blocks it until an
│                             #   admin confirms deleting it (views.py); a store holds one grid, and refusals.py says which runs
│                             #   are left out, for theirs or for a file that cannot be read, and when they are tried again
├── wmts/                     # WMTS capabilities (per-org); GetTile lives in titiler-app/app/wmts.py
├── visualization/            # The admin's item preview page; viz itself is tile-config/Titiler/Martin
├── accounts/                 # Per-user identity: API keys (grv_…) + DRF auth + account panel; emails.py keeps one
│                             #   account per email, and finds a person by exact email (`find_account`)
├── downloads/                # Download access (ADR 0057): access.py is the one resolver (`effective_download_access`,
│                             #   `is_restricted`, `may_download`, `asset_public_url`, `download_gate_path`); views.py is
│                             #   the Download gate; models.py the DownloadLog. Never decide access from a `download_access` field — it is one
│                             #   object's own setting, and the answer is inherited; reading it to show that setting is fine
│                             #   bucket_policy.py generates and puts the storage policy that makes it real; applied_policy.py
│                             #   says where storage does not follow the settings yet
│                             #   display.py is the display address of Shapes (a GeoJSON a page draws itself, ADR 0067):
│                             #   visibility only, no Download access, no log; build it with `display_path`
├── pages/                    # Wagtail CMS pages (home, datasets)
├── api/                      # The `/api/` URL conf (urls.py): core's routes, then each plugin's `api_urls`
├── events/                   # Domain events beside run rows (ADR 0030): recording, context, the Failures page
├── site_plugins/             # The `install-plugins` installer: source plugins into the shared volume (ADR 0035)
└── utils/                    # Shared utilities
```

**Other top-level directories:**

- `titiler-app/` — Custom Titiler tile server (FastAPI); `app/assets.py` reads our own COGs over `/vsis3/`, signed
  with the service's MinIO keys, so a Restricted prefix still draws (ADR 0057 §6); `app/store.py` reads a Store asset's field from its
  Upstream store, following only the feed's pinned places (ADR 0044 §9, §11), and computes a vector one from its
  u and v (ADR 0048); `app/warm.py` opens each published
  store as a worker starts, in the background (#684; `GEORIVA_STORE_WARM`); `app/longitudes.py` has a 0..360 raster
  read from 180 west, by the same rule as `core/values/longitudes.py` — change both together
- `source-plugin-boilerplate/` — Cookiecutter template for new source plugins
- `tools/map-tester/` — Dev tool: draws a layer's Connect-panel URLs (XYZ, WMTS KVP/REST) in Leaflet, MapLibre and
  OpenLayers side by side; check it after changing those URLs, the how-to snippets, the WMTS shim or the tile gate
- `docs/` — Architecture docs, plugin guides, data model guide
- `deploy/` — Nginx config, plugin installation scripts

## Build & Run

Dev tasks are `just` recipes (run `just` to list them). The app runs entirely in Docker. Production uses plain
`docker compose`.

```bash
# Development
just build                         # Build dev images
just up                            # Start with hot-reload (`just up -d` to detach)
just down                          # Stop
just logs                          # All service logs
just logs app                      # One service (app, default, ingestion, processing, bookkeeping, previews, beat, titiler, or any compose name)
just shell                         # Shell into app container (`just shell ingestion` for another)
just migrate                       # Run migrations
just makemigrations                # Create migrations
just test georiva.ingestion.tests  # Django tests in the container, in parallel (extra args pass through)
just test --parallel 1 georiva.ingestion.tests  # serially, e.g. for pdb or a test that fails only in parallel
just test-worktree 1 georiva.stac.tests  # Django tests from a git worktree, slot 1 (see below)
just titiler-test                  # Titiler tests, on the host
just admin-js-test                 # Tests of the admin's and public pages' scripts (<app>/tests/js), in a Node container
just stac-browser-test             # STAC Browser config tests, in a Node container

# Production (plain compose, no just)
docker compose build && docker compose up -d
docker compose logs -f
docker compose exec georiva bash
```

**Inside container**: `georiva` is the management command (alias for `python manage.py`).

**Parallel tests**: `just test` and `just test-worktree` run `GEORIVA_TEST_WORKERS` workers (`.env`; unset = half
the cores). Each worker has its own Postgres clone and Redis database, but Redis pub/sub channels are server-wide —
a test that publishes or subscribes must use a channel of its own. A test that fails only in parallel is fixed, not
run serially. Dev Redis runs with 256 databases (`docker-compose.dev.yml`); a Redis started before that needs
`just up -d georiva-redis` once, or tests fail with "DB index is out of range".

**In a git worktree**: run Django tests with `just test-worktree <slot> <labels>`, never `just test` — that one
tests the main checkout's code, whatever folder it is run from. Each worktree keeps one slot (1–9) for its lifetime
and no two share one; if you were not told your slot, ask. `just format`, `just lint`, `just titiler-test` and
the two Node test recipes work in a worktree as usual. Every other Docker command belongs to the main checkout, and the running app serves its code
only.

**Docker entry points** (see `docker-entrypoint.sh`):

- `django-dev` — Dev server with auto-setup
- `celery-{default,ingestion,processing,bookkeeping,previews}-worker-dev` — Workers with auto-reload (drop `-dev` for production)
- `celery-beat`, `minio-consumer` — Scheduler and the bucket-event consumer
- `gunicorn` (ASGI) / `gunicorn-wsgi` — Production servers
- `install-plugins` — The one-shot plugin installer (`georiva-plugins` service)

## Configuration

Environment variables in `.env` (see `.env.sample` for all options):

- `GEORIVA_STORAGE_BACKEND` — `s3` or `local`
- `GEORIVA_LOG_LEVEL` — Logging level
- `AWS_*` / `MINIO_*` — S3/MinIO connection
- `GEORIVA_CELERY_*_WORKER_CONCURRENCY` — Worker scaling
- `TIME_ZONE` / `LANGUAGE_CODE` — what the admin starts in (`config/admin_locale.py`); Django's own settings stay UTC
  and `en-us`. An admin template showing when data is of, or when a run, delivery or event happened, writes
  `{{ time|utc|date:"Y-m-d H:i e" }}`, whose `e` prints "UTC"; only times about accounts and access (API keys, grants, the
  download log) follow the reader's zone. A number that is not only read by
  people — in an `<input>`'s value, a `data-` or `style` attribute, an inline script — takes `|unlocalize`: French
  writes 1.5 as `1,5`, which a number input shows as blank. A Django form's own widgets need nothing

A setting is read with `env` from `config/env.py` (blank or unreadable means the default; where blank means something
else, as in `GEORIVA_WEB_APP_PATH_PREFIX`, read `os.environ` and say so there), passed in both compose files
and listed in `.env.sample`; `.github/scripts/check-compose-drift.sh` fails when compose does not use a listed one, or
passes one no code reads.

Settings split: `config/settings/base.py` (shared) → `dev.py` / `production.py` (overrides).

## API Endpoints

Defined in `api/urls.py`:

- `/api/stac/` — STAC API (collections, items, search, queryables)
- `/api/edr/` — Environmental Data Retrieval API (metadata plane only so far)
- `/api/wmts/<org>/WMTSCapabilities.xml` — WMTS capabilities; `GetTile` is the KVP shim in `titiler-app`
  at `/titiler/<org>/wmts?REQUEST=GetTile` (gated by nginx like every other tile route)
- `/api/jobs/` — Async job status (task_ferry)
- `/api/runs/<catalog>/<collection>/` — a collection's model runs and `latest_complete` (closed = complete; a reopened
  run is incomplete until it closes again; ADR 0026). `?valid_times=1` adds each run's valid times and
  `?reference_time=<iso>` narrows the listing to one run — the bounded answer EDR's windowed `x-georiva.runs` points at.
  `?variable=<slug>` narrows each run's times to the steps holding a drawable asset for that variable (an
  accumulation has no step 0; #896) — a timeline per layer, not per run — and adds `data_versions`, one for each of
  `valid_times`, which a client writing its own texture address puts in `v=` after the render token (#1080)
- `/api/analysis/` — Analysis API (e.g. `timeseries/point`, `timeseries/area`); `POST area-statistics/` has one asset's
  zonal statistics at one boundary level computed for the item page's area map, if they are not there yet (ADR 0065),
  and answers with what to draw: the statistic the Variable's Styling page chose, its stops and its legend
  (`analysis/zonal_stats/area_map.py`) — the page decides no colour itself
- `/api/tile-config/<org>/<catalog>/<collection>/<variable>/` — Tile/render config (machine plane; see ADR 0013)
- `/api/datasets/` — Dataset pages API
- `/api/downloads/<catalog>/<collection>/<stac item id>/<stac asset key>/` — the Download gate (ADR 0057): a
  restricted asset's href; logs and redirects to a short-lived presigned URL. Build it with `download_gate_path`
- `/api/display/<catalog>/<collection>/<stac item id>/<stac asset key>/` — Shapes (a product's GeoJSON) for a page
  to draw (ADR 0067): answered to whoever can see the collection, whatever its Download access. Build it with
  `display_path`. `/api/display/<catalog>/<collection>/?reference_time=<iso>` lists a run's Shapes, each with its window
  and display address; `/api/runs/` cannot, as a derived collection has no run records
- `/api/upload-sessions/<id>/status/` — an upload session's status, polled by the Upload page
- `/admin/` — Wagtail CMS admin (mounted in `config/urls.py`; the prefix is `GEORIVA_ADMIN_PATH_PREFIX`)
- `/internal/tile-auth/` — the nginx `auth_request` target (ADR 0015); `/health/`; `/account/` (data-user sign-in)

> Bucket notifications arrive via a Redis list consumed by `minio-consumer`, **not** an HTTP webhook
> endpoint. Vector tiles for zonal stats are served by Martin at `/martin/boundary_stats/{z}/{x}/{y}`,
> which requires `org`, `catalog`, `collection`, `variable` and `time` query params. Titiler raster tiles live
> under `/titiler/<org>/<catalog>/<collection>/<variable>/…`. Build every such URL through
> `core/machine_plane/addresses.py` — never by hand (ADR 0013).

## Key Conventions

- **Models**: Split into separate files under `core/models/`, re-exported from `__init__.py`
- **Plugins**: Register via decorator (`@FormatRegistry.register`) or programmatic `registry.register()`
- **Plugin routes**: a plugin publishes an `api_urls` module for routes under `/api/` (ADR 0028) and a `web_app`
  module — one `WebApp(slug, index, name)` — for a page route serving its built bundle, mounted under
  `GEORIVA_WEB_APP_PATH_PREFIX` (`/app/` by default) and renameable by the operator (ADR 0039). Both conventions are
  discovery-only: no registry, no settings list of what is routed. Core's routes are matched first and the Wagtail
  page tree last; `core/web_apps.py` holds the page half
- **Catalog objects in the admin**: never link to, or register, an add or edit form for a Catalog, Collection,
  Variable, Item or Asset — there is none, for the instance admin too (ADR 0059). Link to the Collection page
  (`collection_items_list`) to look, or to a Settings tab to change (`collection_settings.tab_url(obj, slug)`, shown
  only when `collection_settings.may_change(user)`; likewise `catalog_settings`, `variable_settings`). A new field on
  one of these models is not editable until it is put on a tab. Download access is set only through
  `DatasetTree.propose` — on the Download access page, or a feed's Download access step
- **Feed permissions**: a feed view that changes something asks `core/feed_permissions.py` (`may_add`, `may_change`,
  `may_delete`, `may_delete_collections`), and so does the link or button leading to it; `register_admin_urls` checks
  admin access only. `core/tests/test_feed_permissions.py` posts to every feed route as a member holding no permission
- **Feeds in the admin**: everything a feed's wizard set up is changed from the feed's Settings (ADR 0061), whose steps
  follow the wizard — a new wizard question gets a place on its step, and a Catalog, Collection or Variable reached
  from a feed is linked with `feed_settings.collection_url(feed, obj)` (likewise `catalog_url`, `variable_url`), not
  its own settings page
- **Plugins against core**: `.github/workflows/plugins.yml` runs each known plugin's tests against every core PR
  that changes code, without blocking it (ADR 0069). What a plugin may rely on is `docs/plugins/what-a-plugin-may-rely-on.md`: a change to
  anything listed there says so in its PR and gets a PR in the plugin too
- **Singletons**: `storage`, `format_registry`, `data_feed_viewset_registry` — import from their modules
- **Celery tasks**: Late imports inside task body to avoid circular imports; `bind=True` + `acks_late=True`,
  except a pull feed's fetch, which is acknowledged as it starts (`RECOVERED_BY_SWEEP`) because the recovery sweep
  retries it. A stopping worker raises `SystemExit` in its task: a `finally` must not read that as success (ADR 0071)
- **Celery queues**: split by what waits on the task, not by weight (ADR 0025). `georiva-ingestion` carries fetch
  and extraction *and nothing else* — it runs one pool process, so anything on it delays every file behind it;
  the admitted set is closed and asserted in `ingestion/tests/test_queue_routing.py`. Derived work something
  waits on (derivation units, publishes) goes to `georiva-processing`; per-asset bookkeeping nothing waits on
  (zonal stats) to `georiva-bookkeeping`, which has its own worker so a fan-out cannot sit
  in front of a publish (ADR 0037); a product's preview, which a person at its page waits on, to `georiva-previews`,
  which has its own worker so it never waits behind a product's backfill (ADR 0066 §25); sweeps, cleanup, scheduling
  and harvests (ADR 0042 §11) to `georiva-default`. Declare the queue on the task and dispatch with `delay(...)` — never
  `apply_async(queue=...)`, which silently overrides the declaration
- **Celery retries**: ingestion tasks use `max_retries=0` (recovery via the `sweep_unprocessed` periodic task); some
  newer tasks (e.g. `zonal_stats`) use bounded `max_retries`. A product's unit is retried by the derivations sweep, not
  by Celery, and is dispatched only through `engine.run` or `invocation._dispatch_unit`, which note it as queued
  (`DerivationRun.queued_at`), so that no sweep queues it again while it waits
- **Wagtail hooks**: Each app owns its admin integration via `wagtail_hooks.py`
- **Serving visibility**: never filter `visibility` by hand — go through `Collection.objects.visible_to(request)`
  (or `visible_q(request, prefix=...)` across a relation). `public` → anyone, `private` → members of the
  host's org and holders of a live Download grant reaching into it (ADR 0057 §3), `internal` → nobody. Membership
  is `organisations.access.may_see_private` (ADR 0014); grants are `downloads.models.DownloadGrant`. Titiler and
  Martin are gated at the proxy instead, by the nginx `auth_request` into `core/machine_plane/auth_view.py` (ADR 0015) —
  never add tenancy logic to either tile server. The one exception is `core/machine_plane/config_view.py`: Titiler forwards
  no credential on that callback, so there is nobody to ask and it stays `public`-only
- **Tenancy declarations**: every model says where it stands via `ORGANISATION_LOOKUP` — an ORM path, or one of
  `SHARED_REFERENCE_DATA` / `ORGANISATION_SELF` / `PAGE_TREE` / `NOT_ORM_SCOPABLE` / `via_related(path)` /
  `via_content_object(ct_field, id_field)`; a model that declares nothing cannot be scoped and raises.
  `ORGANISATION_GLOBAL_TIER` beside a nullable path means null = the instance-wide tier — read by every org,
  written only by the instance admin (ADR 0011). Scope through the dispatcher — `organisations/ownership.py`'s
  `scope_rows` for a queryset, `belongs_to_active_org` for an object in hand — never by reading declarations
  yourself. Wagtail pages are org-owned through the Site → root-page link; the dispatcher scopes them, and
  Wagtail's own pk-taking page views are closed by `organisations/pages.py` (ADR 0016). Register a snippet only with a
  viewset that mixes in `OrgScopedViewSetMixin`: a bare `register_snippet` on a model an organisation owns is a 404
- **Storage paths**: Org-first, time-partitioned: `{org}/{catalog}/{collection}/{variable}/{year}/{month}/{day}/`
  — the first segment of every key on every bucket is the owning organisation's slug. One exception, on the
  `publications` bucket only: `PublicationSink.instance_wide(root)` roots a publication at `{root}/` for a foreign
  reader built to serve several organisations from one process. Such a root must be unspellable as an organisation
  slug (`_forti`, not `forti`), so it can never shadow a tenant's prefix — but it is not a tenancy boundary, and
  whatever answers requests from it owns that check (ADR 0027)
- **Dependencies**: managed with uv; core deps in `georiva/pyproject.toml` + `georiva/uv.lock` (no
  `requirements.txt`). Add via `just uv-add "..."`; `uv sync --all-packages` builds the local dev env. Titiler's
  deps are a separate lock: `cd titiler-app && uv add "pkg==x.y"`, commit both files, run `just titiler-test`
- **Source plugins**: flat PEP 621 packages (repo root = package, code under `src/<module>/`; no
  `setup.py`/`requirements/`). For dev, cloned into `dev-plugins/` (gitignored); discovery derives the Django app
  name from the package under `src/`, not the folder name

## Existing Documentation

- `docs/architecture/README.md` — Full system architecture design document
- `docs/georiva-data-model-guide.md` — Data model explanation
- `docs/format-plugins.md` — Format plugin development guide
- `docs/contributing.md` — Contribution guidelines
- `docs/plugins/` — Plugin-specific documentation

## Additional Documentation (Claude-specific)

Check these when working on related areas:

- `.claude/docs/architectural_patterns.md` — Registry pattern, plugin base classes, service layer, distributed locking,
  Celery conventions, storage architecture, partial failure handling, and other cross-cutting patterns, by file and
  symbol
- `.claude/docs/template_conventions.md` — **Read before writing or editing any HTML template.** Admin pages extend
  `wagtailadmin/generic/base.html` (slim header + breadcrumbs rendered from `breadcrumbs_items`; content in
  `{% block main_content %}` — never include `wagtailadmin/shared/header.html`), CSS/JS placement rules, and the
  `--w-color-*` / `--gr-*` CSS variable namespaces
  Also covers panel vs. card naming and when to copy markup from Wagtail's styleguide (`/admin/styleguide/`, dev only)
- `.claude/docs/ui_patterns.md` — **Read before designing or proposing any new admin page or screen**, and suggest
  one of its layouts rather than inventing one: **Object page** (one thing: header panel, tab strip, tabs — a feed's
  page), **Card listing**, **Tree**, **Settings tabs**, **Wizard**; when to use each and its reference page. Also
  **Conditional fields**: when a form may hide one, and how

## Adding new features or fixing bugs

**IMPORTANT**: When you work on a new feature or bug fix, create a git branch first. Then work on changes in that
branch for the reminder of the session

**IMPORTANT**: Run `just format` before committing Python changes — it sorts imports, applies ruff's safe fixes and
formats. CI runs `just lint` (the same checks, reporting only) and fails the PR on any difference. Rules live in
`ruff.toml` at the repo root and cover core and `titiler-app/` together; migrations and
`source-plugin-boilerplate/` are excluded.

## Agent skills

### Issue tracker

Issues live in GitHub Issues (`wmo-raf/georiva`). See `docs/agents/issue-tracker.md`.

### Triage labels

Using the five canonical default label strings. See `docs/agents/triage-labels.md`.

### Pull requests

Evidence for a change visible on a page goes in a pull request artifact. See `docs/agents/pull-requests.md`.

### Domain docs

Single-context repo: one `CONTEXT.md` + `docs/adr/` at the repo root. See `docs/agents/domain.md`.