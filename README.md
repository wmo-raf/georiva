# GeoRiva

> WARNING: This project is in active development and breaking changes may occur without backwards compatibility. Until
> we reach a stable release, we recommend treating the codebase as not production-ready. We welcome contributions and
> feedback on the architecture, but please be aware that APIs, data models, and plugin interfaces may change as we
> iterate.

**Geospatial Raster Ingestion, Visualization & Analysis**

GeoRiva is a geospatial backend for automated ingestion, processing, visualization, and analysis of gridded raster
data, built on Django/Wagtail with a plugin-driven architecture.

> **Status:** Active development — core ingestion, the two-tier STAC data model, the derivation engine, multi-tenancy,
> STAC API, tile serving (Titiler + Martin), WMTS, and the analysis modules are built; some areas (EDR data-retrieval
> plane, generic analysis-plugin framework) are still in progress. See
> the [Architecture Design Document](docs/architecture/README.md) for the as-built design and open discussion points.

---

## What It Does

- **Ingest** gridded data three ways: source plugins that fetch it, push feeds whose senders upload it, and harvest
  feeds that index an upstream STAC catalog or Zarr/Icechunk store in place
- **Process** data into cloud-optimized COGs through an async Celery pipeline
- **Index** everything as STAC-compliant Catalogs, Collections, and Items with time-series optimized storage
- **Serve** tiles and data through a STAC API, Titiler and Martin tile servers, and on-demand encoded textures for
  browser-side rendering
- **Derive** new products from ingested data — climatologies, anomalies, promotions — with declarative recipes run by
  a generic derivation engine
- **Analyze** data with the built-in time-series and zonal-statistics modules, on the Xarray-compatible scientific
  Python ecosystem
- **Visualize** data in a built-in explorer with a detail page for each item, powered by the tiles and encoded textures
  that any client can use

## Approach

**GeoRiva is a modular geospatial backend.** It fetches gridded data, processes it into cloud-ready formats, derives
products such as anomalies, and serves them through open standards. It's the foundation you build weather and climate
apps on.

**GeoRiva doesn't try to be the app.** A forecast viewer, a drought monitor and a national climate website all need the
same foundation but very different experiences. GeoRiva includes an explorer for browsing and inspecting its data; the
apps people use day to day are built on top.

**Each thing has one home:**

- **Core:** what any app needs
- **Plugins:** domain knowledge
- **Apps:** what users see, in their own repos, alongside GeoRiva

## Architecture at a Glance

[![GeoRiva at a glance](docs/images/georiva-architecture.svg)](docs/images/georiva-architecture.svg?raw=true)

Data comes in three ways, is described in one catalog, and goes out through one entry point.
[Open the diagram at full size](docs/images/georiva-architecture.svg?raw=true).

For the detailed architecture with diagrams, data model, and design decisions,
see [docs/architecture/README.md](docs/architecture/README.md).

---

## Tech Stack

| Component        | Technology                                            |
|------------------|-------------------------------------------------------|
| Core Framework   | Django 6.x + Wagtail 7.x                              |
| Database         | PostgreSQL 18 + TimescaleDB + PostGIS (via PgBouncer) |
| Object Storage   | MinIO (S3-compatible), multi-bucket                   |
| Task Queue       | Celery + Redis (four queues)                          |
| Tile Servers     | Titiler (raster COGs) + Martin (vector/MVT)           |
| Discovery APIs   | STAC API + OGC API – EDR                              |
| Data Formats     | COG; Upstream Zarr / Icechunk stores read in place    |
| Event Bus        | MinIO → Redis list → `minio-consumer`                 |
| Multi-tenancy    | Org-scoped rows, org-first storage paths, API keys    |
| Containerization | Docker Compose                                        |
| Package Manager  | uv (`pyproject.toml` + `uv.lock`)                     |

---

## Getting Started

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/) (v2+)
- Git

### Deploying to a server

Servers run the images CI publishes and keep only the `deploy/` folder: no source code, no builds, upgrades by
version. See **[deploy/README.md](deploy/README.md)** for install, upgrade and rollback.

### Quick Start (from source)

Builds the images locally, from a full clone — the way to run GeoRiva with plugins baked in (see
[Installing Plugins](#installing-plugins)).

1. **Clone the repository**

   ```bash
   git clone https://github.com/wmo-raf/georiva.git
   cd georiva
   ```

2. **Configure environment variables**

   ```bash
   cp .env.sample .env
   ```

   Edit `.env` and set the required values. At minimum, you need to set:

    - `SECRET_KEY` — Django secret key
    - `GEORIVA_DB_USER`, `GEORIVA_DB_NAME`, `GEORIVA_DB_PASSWORD` — database credentials
    - `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` — MinIO credentials
    - `GEORIVA_BASE_DOMAIN`, `MINIO_PUBLIC_ENDPOINT` — your domain and where senders upload; leave both blank
      for localhost
    - `GEORIVA_NETWORK_NAME` — the Docker network the stack joins. It is external, so create it once:
      `docker network create <name>`

   `ALLOWED_HOSTS` and `CSRF_TRUSTED_ORIGINS` are only needed if you serve other hostnames besides your domain.

   See `.env.sample` for the full list of options. (MinIO events are delivered to a Redis list and drained by the
   `minio-consumer` service — there is no webhook endpoint or token to configure.)

3. **Start the stack**

   ```bash
   touch deploy/plugins.toml   # bind-mounted by the plugin installer; Docker would create a directory if absent
   docker compose up -d
   ```

   On first run, the entrypoint automatically handles database migrations and static file collection.

4. **The central organisation**

   GeoRiva is multi-tenant: every row, and the first segment of every storage key, belongs to an organisation. The
   first `migrate` creates a central organisation on your base domain, claiming Wagtail's default Site, so there is
   nothing to do here. Only if you set `GEORIVA_BOOTSTRAP_CENTRAL_ORG=false` do you create it yourself:

   ```bash
   docker compose exec georiva python manage.py bootstrap_central_org
   ```

   The command is idempotent. Additional institutions get their own org (and their own hostname) via the
   `create_organisation` command.

5. **Access GeoRiva**

   Open [http://localhost](http://localhost) in your browser.

   Additional services:
    - **STAC Browser:** [http://localhost/stac-browser/](http://localhost/stac-browser/)

### Development Setup

The dev setup uses a compose override that mounts your source code for hot reloading.

1. **Follow steps 1–2 from Quick Start above.**

2. **Start with the dev override**

   ```bash
   docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d
   ```

   This gives you:

    - **Django dev server** with auto-reload on code changes
    - **Celery worker** with auto-reload
    - **Source code mounted** from `./georiva` into the container

   Or, with [just](https://just.systems) installed (optional; see
   [docs/contributing.md](docs/contributing.md#prerequisites)), `just up -d` runs the same command, adds
   `docker-compose.override.yml` when present, and `just` lists the other dev recipes (`logs`, `shell`, `migrate`,
   `test`, ...).

   Optionally, create a shortcut in your shell:

   ```bash
   alias dc-dev="docker compose -f docker-compose.yml -f docker-compose.dev.yml"
   ```

3. **Useful commands**

   ```bash
   # View logs
   docker compose logs -f georiva

   # Run management commands
   docker compose exec georiva python manage.py createsuperuser
   docker compose exec georiva python manage.py shell

   # Rebuild after dependency changes
   docker compose build georiva

   # Restart a single service
   docker compose restart georiva-celery-ingestion-worker
   ```

**Managing dependencies:** GeoRiva uses [uv](https://docs.astral.sh/uv/). Core dependencies live in
`georiva/pyproject.toml` and are locked in `georiva/uv.lock` (there is no `requirements.txt`). Add packages with
`just uv-add "<package>"`, then rebuild. For local IDE/test tooling outside Docker, run `uv sync --all-packages`
at the repo root. See [docs/contributing.md](docs/contributing.md#managing-python-dependencies-uv) for details.

### Installing Plugins

**Servers running the published images** — list plugins in `deploy/plugins.toml`; the one-shot `georiva-plugins`
service installs them into a shared volume. See the
[Plugin Installation Guide](docs/plugins/installation.md#servers-published-images).

**Your own image** — declare plugins in `plugins.toml` (copy `plugins.toml.sample` and edit), then build:

```bash
docker compose build georiva
```

**Local development** — clone plugin repos into `dev-plugins/` and run with the dev override
(`just up`, which picks up `docker-compose.override.yml` automatically); each subdirectory is auto-discovered and editable-installed. See the
[Plugin Installation Guide](docs/plugins/installation.md#local-development).

## Project Structure

```
georiva/src/georiva/      # Main Django/Wagtail application
├── config/               # Settings (base/dev/production), URLs, Celery, WSGI/ASGI
├── core/                 # Published STAC data models, multi-bucket storage, machine plane
├── staging/              # Staging tier — source-grained STAC models + DerivationLink lineage
├── organisations/        # Multi-tenancy: row-level scoping, membership, per-org page trees
├── accounts/             # Per-user API keys (grv_…) + DRF authentication
├── ingestion/            # Async ingestion pipeline, FileIngestion, push feeds, MinIO event consumer
├── formats/              # Format handler plugins (GRIB, NetCDF, GeoTIFF) + registry
├── sources/              # Source-plugin framework (DataSource, DataFeed, Loader, fetch strategies)
├── harvest/              # Harvest feeds — index an upstream STAC catalog or store in place
├── processing/           # Derivation engine, recipe registry, derivation tasks
├── geoprocessing/        # Pure compute library (algebra, regrid, temporal, zonal) — no Django
├── stac/                 # STAC API
├── edr/                  # OGC API – EDR (metadata plane)
├── wmts/                 # WMTS capabilities (GetTile is served by titiler-app)
├── analysis/             # Time-series + zonal-statistics modules
├── timeseries_store/     # A collection's optional time-chunked Zarr store for time series
├── downloads/            # Download access: restricted downloads, grants, the Download gate
├── events/               # Domain events and the Failures page
├── api/                  # The /api/ URL conf, core's routes then each plugin's
├── site_plugins/         # The server-side plugin installer
├── visualization/        # The admin's item preview page
└── pages/                # Wagtail CMS pages

titiler-app/              # Custom Titiler tile server (FastAPI)
source-plugin-boilerplate/# Cookiecutter template for new source plugins
deploy/                   # deploy.sh, the server compose file, Nginx, Martin, STAC Browser, plugin install scripts
docs/                     # Architecture, data model, plugin, and storage docs
```

For a deeper map of conventions and patterns, see [`docs/`](docs/README.md).

---

## Contributing

GeoRiva is in its early stages and contributions are welcome — especially feedback on the architecture.

**Where to start:**

1. Read the [Architecture Design Document](docs/architecture/README.md) to understand the system design
2. Check the [Open Questions](docs/architecture/README.md#11-open-questions--discussion-points) section for areas where
   input is needed
3. See [docs/contributing.md](docs/contributing.md) for development setup and guidelines

**Ways to contribute:**

- Review and comment on the architecture
- Build a source plugin for a data provider you know well
- Build an analysis module for your domain
- Improve documentation
- Report bugs and suggest features via issues

---

## Documentation

Start at the [documentation index](docs/README.md), which ties everything together. Key documents:

| Document                                                                         | Description                                                |
|----------------------------------------------------------------------------------|------------------------------------------------------------|
| [Documentation Index](docs/README.md)                                            | Map of all docs and a suggested reading order              |
| [Architecture Design Document](docs/architecture/README.md)                      | Full system architecture, data model, and design decisions |
| [Data Model Guide](docs/georiva-data-model-guide.md)                             | How to organize data into Catalogs, Collections, Variables |
| [Format Plugin System](docs/format-plugins.md)                                   | Reading GRIB/NetCDF/GeoTIFF; writing a new format plugin   |
| [Storage](docs/plugins/storage.md)                                               | Buckets, key layout, event-driven ingestion, FileIngestion |
| [Download Deduplication](docs/architecture/download-dedup.md)                    | Multi-collection feeds and download dedup                  |
| [Source Plugin Contract](docs/architecture/plugin-parameter-contract.md)         | CollectionDefinition contract and the setup wizard         |
| [Sending to a Push Feed](docs/push-feed-senders.md)                              | `georiva_push.py` setup, cron folder mode, push scenarios  |
| [Architecture Decision Records](docs/adr/)                                       | Every architectural decision, with the reasoning behind it |
| [Contributing Guide](docs/contributing.md)                                       | How to set up a dev environment and contribute             |

---

## License

MIT — see [LICENSE](LICENSE). Third-party notices are in [NOTICE](NOTICE) and [LICENSES/](LICENSES/).
