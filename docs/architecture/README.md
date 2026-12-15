# GeoRiva — Architecture Design Document

**Geospatial Raster Ingestion, Visualization & Analysis**

|             |                                         |
|-------------|-----------------------------------------|
| **Status**  | Living document — partially implemented |
| **Version** | 0.4                                     |
| **Date**    | 2026-12-14                              |
| **Author**  | Erick Otenyo, WMO Africa                |

> **Note:** This document began life as a pre-implementation RFC (v0.1, 2025-02-09). Most of the
> system is now built, and the sections describe the architecture as built; what is still aspirational
> is called out inline. v0.4 (2026-12-14) brought it back in line with the code: push feeds, harvest,
> model runs, downloads, the value-reading seam and the bucket list. Decisions live in
> [`docs/adr/`](../adr/). Related: [`runtime-flow.md`](./runtime-flow.md),
> [`plugin-parameter-contract.md`](./plugin-parameter-contract.md) and
> [`download-dedup.md`](./download-dedup.md).

---

## Table of Contents

- [1. Introduction](#1-introduction)
    - [1.1 Purpose & Scope](#11-purpose--scope)
    - [1.2 Design Principles](#12-design-principles)
    - [1.3 Intended Audience](#13-intended-audience)
- [2. System Architecture Overview](#2-system-architecture-overview)
    - [2.1 Layer Responsibilities](#21-layer-responsibilities)
- [3. Data Ingestion](#3-data-ingestion)
    - [3.1 Path A: Source Plugins](#31-path-a-source-plugins)
    - [3.2 Path B: Push Feeds](#32-path-b-push-feeds)
    - [3.3 Common Ingestion Pipeline](#33-common-ingestion-pipeline)
    - [3.4 Path C: Harvest](#34-path-c-harvest)
    - [3.5 Model Runs](#35-model-runs)
- [4. Data Model](#4-data-model)
    - [4.1 Entity Descriptions](#41-entity-descriptions)
    - [4.2 Key Design Decisions](#42-key-design-decisions)
- [5. Data Serving & Visualization](#5-data-serving--visualization)
    - [5.1 STAC API](#51-stac-api)
    - [5.1a EDR API](#51a-edr-api)
    - [5.2 Tile Serving with Titiler](#52-tile-serving-with-titiler)
    - [5.3 On-Demand Encoded Textures for Frontend Shading Libraries](#53-on-demand-encoded-textures-for-frontend-shading-libraries)
    - [5.4 STAC Browser](#54-stac-browser)
    - [5.5 WMTS for OGC Clients](#55-wmts-for-ogc-clients)
    - [5.6 Vector Tiles with Martin](#56-vector-tiles-with-martin)
    - [5.7 Downloads](#57-downloads)
- [6. Staging & Derivation](#6-staging--derivation)
    - [6.1 The Two Tiers](#61-the-two-tiers)
    - [6.2 The Derivation Engine](#62-the-derivation-engine)
    - [6.3 Recipes](#63-recipes)
    - [6.4 Derived Products & Pinned Bindings](#64-derived-products--pinned-bindings)
    - [6.5 Lineage](#65-lineage)
    - [6.6 Shared Geoprocessing](#66-shared-geoprocessing)
- [7. Analysis Layer](#7-analysis-layer)
    - [7.1 Core Analysis Capabilities](#71-core-analysis-capabilities)
    - [7.2 Pluggable Analysis Modules](#72-pluggable-analysis-modules)
    - [7.3 Integration with Existing Analysis Libraries](#73-integration-with-existing-analysis-libraries)
    - [7.4 Reading Values, and the Timeseries Store](#74-reading-values-and-the-timeseries-store)
    - [7.5 Mini-Dashboards](#75-mini-dashboards)
- [8. Multi-Tenancy & Access Control](#8-multi-tenancy--access-control)
    - [8.1 The Organisation](#81-the-organisation)
    - [8.2 Row-Level Scoping](#82-row-level-scoping)
    - [8.3 Visibility Tiers](#83-visibility-tiers)
    - [8.4 Identity](#84-identity)
    - [8.5 The Machine Plane](#85-the-machine-plane)
    - [8.6 Storage Paths](#86-storage-paths)
- [9. Infrastructure & Deployment](#9-infrastructure--deployment)
    - [9.1 Service Inventory](#91-service-inventory)
    - [9.2 Key Infrastructure Decisions](#92-key-infrastructure-decisions)
- [10. Technology Stack Summary](#10-technology-stack-summary)
- [11. Open Questions & Discussion Points](#11-open-questions--discussion-points)
    - [11.1 Read-Side Analysis Plugin Contract](#111-read-side-analysis-plugin-contract)
    - [11.2 EDR Data-Retrieval Plane](#112-edr-data-retrieval-plane)
    - [11.3 Derivation Backpressure](#113-derivation-backpressure)
    - [11.4 Analysis Library Integration Depth](#114-analysis-library-integration-depth)
    - [11.5 Zarr Beyond the Variable Level](#115-zarr-beyond-the-variable-level)
    - [11.6 Cross-Feed Derivation Inputs](#116-cross-feed-derivation-inputs)
- [12. Next Steps](#12-next-steps)

---

## 1. Introduction

This Architecture Design Document (ADD) lays out the technical vision, design principles, and system architecture for
GeoRiva — a geospatial backend platform for automated ingestion, visualization, and analysis of gridded raster data.

It is a living description of the system as built. What is still open is listed in §11, and decisions that have been
made are recorded in [`docs/adr/`](../adr/); contributors are invited to review and challenge both.

### 1.1 Purpose & Scope

GeoRiva is designed to serve as a general-purpose foundation for any system that needs to:

1. Pull gridded geospatial data from diverse sources
2. Process it for web-based visualization
3. Expose it through standards-compliant APIs
4. Enable analytical workflows — from simple time-series queries to complex domain-specific computations

The initial target domain is meteorological data for African National Meteorological Services, but the architecture is
intentionally domain-agnostic. Any field that works with gridded raster data (agriculture, hydrology, environmental
monitoring, etc.) should be able to build on GeoRiva.

### 1.2 Design Principles

- **STAC-first mental model:** We think in terms of Catalogs, Collections, and Items from the start, aligning our
  internal data model with the SpatioTemporal Asset Catalog (STAC) specification.
- **Plugin-driven extensibility:** Data sources and derivation recipes are implemented as plugins conforming to
  defined contracts, enabling community contributions without modifying the core engine. Read-side analysis is
  intended to follow the same pattern (§7.2).
- **Generic engines, declarative plugins:** The two engines — the Loader on the read-from-the-world side, the
  Derivation Engine on the write side — own their run loops entirely. Plugins *declare* (what to fetch, what to
  compute, what to emit) and never orchestrate. Nothing in either engine knows about climate semantics.
- **Compute once, share everywhere:** Numerical operations live in a pure, non-Django library (`geoprocessing/`) used
  identically by compute-on-write and compute-on-read, so "anomaly" has one implementation and one set of tests.
- **Modern, client-first visualization:** Prefer browser-side rendering of encoded data tiles — enabling smooth temporal
  animation, interactive value picking, client-side color ramps, and interpolation — over legacy server-styled WMS.
  Dynamically served tiles (Titiler for raster COGs, Martin for vector) remain available where server-side rendering is
  the better fit.
- **Cloud-optimized storage:** Cloud Optimized GeoTIFF (COG) as the format GeoRiva writes, with MinIO (S3-compatible)
  as the object store. Data that stays upstream is indexed where it is, not copied (§3.4).
- **Async-first processing:** All long-running operations (ingestion, derivation, analysis) run as Celery tasks on
  dedicated queues, keeping the web layer responsive and preventing any one workload from starving another.
- **Tenancy as an invariant, not a filter:** Several institutions share one deployment. Every model declares its
  owning organisation, all scoping goes through a single choke point, and every storage key begins with an org slug —
  so isolation is structural rather than something each query has to remember (§8).
- **One place to decide who sees what:** Tile servers and other general-purpose components hold no tenancy logic.
  Authorization happens at the proxy, in front of them.
- **Composable via Docker:** The entire stack is orchestrated via Docker Compose for consistent development and
  deployment.

### 1.3 Intended Audience

This document is intended for developers and contributors who will participate in building GeoRiva. It assumes
familiarity with Django, Docker, and basic geospatial concepts. Domain-specific terms (STAC, COG, Zarr) are explained
where they first appear.

---

## 2. System Architecture Overview

Data enters GeoRiva three ways. A source plugin fetches it (a pull feed), or a sender or a person delivers it (a push
feed); either way a file lands in object storage, and from there everything is driven by what arrives: an event bus
wakes the ingestion pipeline, which writes a STAC-aligned core. The third way, a harvest, copies nothing: it indexes
an upstream catalog or store as rows whose assets point upstream (§3.4). Configured derived products decide whether
anything further must be computed, and the serving layer reads the core without knowing or caring how any of it got
there.

[![GeoRiva at a glance](../images/georiva-architecture.svg)](../images/georiva-architecture.svg?raw=true)

*Figure 1: GeoRiva at a glance. Data comes in three ways, is described in one catalog, and goes out through one entry
point. The frame is what GeoRiva runs; the dashed box is planned rather than built.*
[Open the diagram at full size](../images/georiva-architecture.svg?raw=true).

The layers are deliberately loosely coupled. Ingestion knows nothing about visualization. The Derivation Engine knows
nothing about climate semantics. The tile servers know nothing about who is asking. Two properties cut across all of
them and cannot be opted out of:

- **Tenancy** (§8) — every row belongs to an organisation, every storage key begins with its slug, and every serving
  path is authorized before it reaches data.
- **The two tiers** (§6.1) — data is either *Staging* (source-grained, never served) or *Published* (product-grained,
  served). Which one a file lands in is computed from configuration, not chosen by hand.

### 2.1 Layer Responsibilities

| Layer                    | Responsibility                                                                                                                                            | Where                          |
|--------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------|
| **Data Ingestion**       | Source plugins fetch on a schedule; push feeds accept files from machine senders and from people uploading in the admin. Both land in object storage and raise the same event. A harvest indexes upstream data in place. | `sources/`, `ingestion/`, `harvest/` |
| **Ingestion Pipeline**   | Celery workers validate, extract, clip to boundaries, write COGs, and index STAC Items. Values are stored in the source unit; nothing is converted on the way in. Runs on `georiva-ingestion`. | `ingestion/`                   |
| **Storage & Data Core**  | The STAC-aligned models across two tiers, plus lineage and feed/product configuration. PostgreSQL + TimescaleDB + PostGIS; MinIO for binary assets.      | `core/`, `staging/`            |
| **Derivation**           | The generic engine that turns Staging (and Published) inputs into new Published products via declarative recipes. Runs on `georiva-processing`.          | `processing/`, `geoprocessing/`|
| **Data Serving**         | STAC API and EDR for discovery, Titiler for raster tiles and on-demand textures, Martin for vector tiles, WMTS for OGC clients, the Download gate, and the Wagtail frontend. | `stac/`, `edr/`, `wmts/`, `downloads/` |
| **Analysis**             | Compute-on-read: point and area time-series, read through `core/values`. Zonal statistics are computed when viewed, or per asset as it is saved where a Collection asks for it.                                      | `analysis/`, `core/values/`, `timeseries_store/` |
| **Tenancy & Access**     | Cuts across all of the above: org-scoped rows, org-first storage paths, visibility tiers, download access, and proxy-level authorization for the machine plane. | `organisations/`, `accounts/`, `downloads/` |

---

## 3. Data Ingestion

GeoRiva has three ways in. Two of them — a pull feed (§3.1) and a push feed (§3.2) — bring a file into object storage
and converge on a single processing pipeline (§3.3). The third, a harvest (§3.4), brings no file: it indexes data that
stays upstream. Figure 2 shows all three.

```mermaid
flowchart LR
    subgraph PULL["Pull feed"]
        direction LR
        pullSchedule(["Schedule"]) --> plugin["Source plugin<br/>says what to fetch"] --> loader["Loader<br/>fetches and stores the file"]
    end
    subgraph PUSH["Push feed"]
        direction LR
        sender(["Sender or operator"]) --> incoming[("incoming bucket")]
    end
    subgraph HARVEST["Harvest"]
        direction LR
        harvestSchedule(["Schedule"]) --> harvester["Harvester<br/>lists the upstream catalog or store"]
    end

    loader --> sources[("sources bucket")]
    loader -. "an input to a derived product" .-> staging[("staging bucket<br/>held for derivation")]
    sources -- "bucket event" --> consumer["Consumer<br/>admits the file or rejects it"]
    incoming -- "bucket event" --> consumer
    consumer -. "rejected" .-> quarantine[("quarantine bucket")]
    consumer -- "accepted" --> pipeline["Ingestion pipeline<br/>validate, extract, clip, write a COG"]
    pipeline --> assets[("assets bucket<br/>COGs")]
    pipeline --> catalog[("Catalog<br/>Items and Assets")]
    harvester -- "rows only: assets point upstream" --> catalog
```

*Figure 2: Data ingestion flow. Dotted lines are the two side exits: a rejected file is quarantined (§3.2), and a
file some derived product needs is held in the staging tier instead of being ingested (§6.1).*

### 3.1 Path A: Source Plugins

Source plugins are Wagtail apps that implement a defined base class (contract). Each plugin encapsulates the complete
logic for a specific data source:

- **What to fetch** — the file requests for a time window
- **How to fetch** — a fetch strategy (HTTP, FTP, or the plugin's own)
- **Pre-processing** — an optional per-file hook (decompression, format conversion, renaming)

The plugin declares; core's `Loader` owns the loop: scheduling, the temp directory, storage keys, deduplication, the
run record and the write to object storage. A plugin never triggers ingestion — the object landing in a bucket does
([`runtime-flow.md`](./runtime-flow.md)). New data sources can therefore be developed and distributed independently
of the core engine, and core generates each feed's admin pages from its model.

> **Plugin Contract (As-built):** A source plugin implements a `BaseDataSource`
> (`sources/source.py`) subclass — setting `type`/`label` and implementing `generate_requests()` —
> paired with a polymorphic **`DataFeed`** model (`sources/models.py`) that holds operator
> configuration and scheduling. A pluggable `FetchStrategy` performs the actual download. Each
> execution is a **`FetchRun`** per collection with one **`FetchedFile`** per planned request; a run
> stops when the source cannot serve it and retries its own plan
> ([ADR-0003](../adr/0003-acquisition-model-fetchrun-uploadsession.md),
> [ADR-0031](../adr/0031-fetch-runs-stop-on-source-failures-and-retry-their-own-plan.md)). The
> **collection definition contract** (`get_collection_definitions()`) lets a plugin declaratively
> describe every collection and variable (including derived products such as wind U/V components) so
> the `Catalog → Collection → Variable` hierarchy can be provisioned by the setup wizard. See
> [`plugin-parameter-contract.md`](./plugin-parameter-contract.md) for the full as-built contract.

### 3.2 Path B: Push Feeds

Where no plugin fetches the data, it is sent to GeoRiva. A **push feed** (`PushFeed`, `ingestion/models.py`) is a
catalog's way in for files that arrive from outside ([ADR-0034](../adr/0034-push-feeds-replace-manual-upload.md)). It
has two kinds of sender:

- **Machine senders** (`PushSender`) — each a MinIO user whose credentials may only `PutObject` under its own feed's
  prefix, uploading over the S3 API (§9.1.1, [Sending to a Push Feed](../push-feed-senders.md)).
- **People** — the feed's Upload page in the admin, tracked by an `UploadSession`.

Every file that arrives is a **`Delivery`**, accepted or rejected. Keys are org-first:

```
incoming/{org}/{catalog}/[{collection}/]filename
```

`incoming` is **not** an open drop zone. The consumer admits a file only if a known sender of that catalog's push feed
wrote it, or GeoRiva wrote it on a person's behalf (`_admit_incoming`, `ingestion/consumer.py`). Anything else — a key
naming no organisation or catalog, a catalog with no push feed, a writer that is not a sender, a GeoTIFF whose
filename carries no time — is moved to the **quarantine** bucket and, where the key names a push feed, shown as a
rejected Delivery that can be retried (`ingestion/quarantine.py`). A forecast feed's file must also state its model
run, or it is refused ([ADR-0056](../adr/0056-a-forecast-push-states-its-run-or-is-refused.md)).

**The event path** is shared with source plugins. MinIO publishes an `s3:ObjectCreated:*` event to a **Redis list**
using its built-in Redis notification target (`arn:minio:sqs::primary:redis`, list key `georiva:minio:events`).
Notifications are configured by the `setup_minio` management command on three buckets: `incoming` and `sources` feed
that list, and `staging` feeds a list of its own, drained by `georiva-staging-consumer` (§6.1). A dedicated consumer
process (`georiva-minio-consumer`, the `minio_event_consumer` command) blocks on the list (`BLPOP`), validates the
object key, registers a `FileIngestion`, and enqueues the `process_incoming_file` Celery task on the
`georiva-ingestion` queue.

> **As-built note:** The original design called for an MQTT broker (Mosquitto) to carry MinIO
> notifications. This was replaced by MinIO's native **Redis** event target consumed by
> `georiva-minio-consumer`; Mosquitto is no longer part of the stack. The `sweep_unprocessed`
> periodic task acts as a safety net for any events the consumer misses.

### 3.3 Common Ingestion Pipeline

Whichever of the two file paths it took, a file passes through the same Celery-powered pipeline:

1. **Queue:** A Celery task is created and queued for async execution.
2. **Validate:** The incoming file is parsed and validated against expected formats and metadata.
3. **Generate COG:** Each variable is extracted, clipped, and written as a Cloud Optimized GeoTIFF — the only format
   ingestion writes. Values stay in the variable's source unit; readers convert to the served unit
   ([ADR-0046](../adr/0046-values-are-stored-as-produced-and-converted-when-read.md)).
4. **Index as STAC Item:** One Item per collection and timestep is created in PostgreSQL.
5. **Store Assets:** Each COG is stored in MinIO and an Asset record links it to the Item and its Variable.

Visualization textures are *not* produced here. Encoded PNGs used to be baked at ingestion time, which made every
existing PNG numerically wrong the moment an operator edited a variable's render range; Titiler now derives them on
demand instead (see [ADR-0021](../adr/0021-on-demand-encoded-textures.md) and §5.3).

A file routed to the staging tier (§6.1) skips this pipeline: it is registered as a `StagingItem` and held as a
derivation input.

### 3.4 Path C: Harvest

A **harvest** (`harvest/`) indexes data that already lives somewhere else, without copying it
([ADR-0042](../adr/0042-remote-collections-are-harvested-and-the-mirror-governs-only-what-it-created.md)). A
`HarvestFeed` is a `DataFeed` species set up by its own wizard; its schedule fires `run_harvest` on `georiva-default`,
which runs on the same `FetchRun` spine as a pull feed but creates no `FetchedFile` or `FileIngestion` rows. It reads
two shapes of upstream:

- **An upstream STAC catalog** — each upstream item becomes an Item whose **Remote assets** keep the upstream `href`.
  The read plane reads an asset's bytes wherever its href points
  ([ADR-0043](../adr/0043-the-read-plane-reads-an-assets-bytes-wherever-its-href-points.md)), behind an asset host
  allowlist. A feed may set a materialization window: Remote COGs inside it are fetched and rewritten as local assets
  on `georiva-ingestion`.
- **An upstream store** (Icechunk/Zarr) — each step the store holds becomes an Item with one **Store asset**
  (`format=ZARR`, `store_array`) per array, and Titiler reads the field from the store itself, following only the
  places the feed confirmed
  ([ADR-0044](../adr/0044-an-upstream-store-is-harvested-step-by-step-and-titiler-reads-the-store.md),
  [ADR-0052](../adr/0052-stac-says-what-exists-a-store-says-how-it-is-laid-out.md)). A vector Variable is computed
  from its u and v when read
  ([ADR-0048](../adr/0048-a-store-collections-vector-variable-is-computed-from-its-u-and-v-when-read.md)).

So not every Asset is a COG in MinIO: an Asset is local, Remote, or a Store asset, and every reader asks `core/values`
(§7.4) or the machine plane where its bytes are.

### 3.5 Model Runs

A forecast's files belong to a **model run**. `RunIngestion` (`ingestion/models.py`) is the record of one run of one
collection: it opens when the run's first file arrives and closes when the run is complete — its declared
set has ingested (a pull feed's plan, or a push feed's `files_per_run` deliveries), a person's upload session
finished, a quiet period passed, a harvested store holds every expected step, or an operator closed it ([ADR-0026](../adr/0026-a-model-run-is-a-first-class-ingestion-record.md)). Closed means
complete: `/api/runs/{catalog}/{collection}/` lists a collection's runs and its `latest_complete`, which is what a
client should draw. A run that does not close says why
([ADR-0062](../adr/0062-a-run-that-does-not-close-says-why.md)).

---

## 4. Data Model

The core data model is loosely aligned with the STAC specification. This ensures that thinking in STAC terms is natural
from the start, and that exposing a STAC API requires minimal translation.

```mermaid
erDiagram
    Organisation ||--o{ Catalog : owns
    Topic }o--o{ Catalog : groups
    Catalog ||--o{ Collection : contains
    Collection ||--o{ Variable : defines
    Collection ||--o{ Item : contains
    Item ||--o{ Asset : has
    Variable ||--o{ Asset : "is held by"
    Catalog ||--o| PullFeed : "is filled by"
    Catalog ||--o| PushFeed : "is filled by"
    Catalog ||--o| HarvestFeed : "is filled by"
```

*Figure 3: STAC-aligned data model. A Catalog has at most one feed, of one of the three kinds; a pull feed is a
source plugin's `DataFeed`.*

The implemented hierarchy is:

```
Topic ──M2M──→ Catalog ──1:N──→ Collection ──1:N──→ Variable
                                     └──────1:N──→ Item ──1:N──→ Asset ──N:1──→ Variable
```

An Item belongs to a Collection, not to a Variable. Each of its Assets names the Variable it holds.

### 4.1 Entity Descriptions

**Topic** is a thematic tag (many-to-many with Catalog) used to group catalogs across domains for
discovery and navigation.

**Catalog** represents the top-level organizational container. A Catalog groups related Collections — for example by
thematic domain (weather forecasts, satellite observations, reanalysis products). It also owns
file-format, boundary, and clip-mode configuration.

**Collection** represents a coherent dataset within a Catalog. Collections share common spatial/temporal extents and
data characteristics. A Collection might represent "GFS Forecast Data" or "CHIRPS Rainfall Estimates."

**Variable** is a GeoRiva-specific extension to the STAC hierarchy. It represents a measured or computed quantity within
a Collection (e.g., temperature, precipitation, wind speed). The Variable model holds per-variable processing
configuration, visualization configuration (palette, value ranges, scale type), and the mapping to raw source bands. It
supports both **passthrough** variables (one source band, read directly) and **derived** variables — notably vector
products computed from U/V components (`VECTOR_MAGNITUDE` for wind speed, `VECTOR_DIRECTION` for wind direction) via the
`sources` StreamField and `transform_type`.

**Item** represents a single spatiotemporal data granule — one snapshot of a collection at one point in time, holding
every variable of that timestep. The Item model is a plain table keyed on `id`, with `time` (the valid time) and, for
forecast data, `reference_time` (the model run time); it is unique on `(collection, time)`, or on
`(collection, time, reference_time)` for a forecast. Its reads name a collection, so `(collection, time)` is its working index
([ADR-0047](../adr/0047-item-is-a-plain-table-only-zonal-stats-is-a-hypertable.md)). The foreign keys to it are real
constraints.

**Asset** represents a physical data object associated with an Item (following STAC conventions). It has a foreign key
to its Item and to its Variable, and is unique on `(item, variable, format)`. Ingestion writes one COG per variable per
timestep. Encoded textures are derived on demand rather than stored
([ADR-0021](../adr/0021-on-demand-encoded-textures.md)), and the JSON metadata sidecar was removed
([ADR-0024](../adr/0024-remove-the-json-metadata-sidecar.md)), so a freshly ingested Item carries one Asset per
variable. A harvested Item's assets are Remote or Store assets (§3.4).

**DataFeed** (a polymorphic model, `sources/models.py`) tracks a configured data source: its global
scheduling interval (`interval_minutes`), source-specific operator configuration, and aggregate run
statistics. A DataFeed owns one `Catalog` (OneToOne) and links to one or more Collections through
**DataFeedCollectionLink** — the M2M through-model that carries per-collection configuration (e.g.
period, start date) and a per-collection `interval_minutes` override that allows different collections
in the same feed to run at different cadences. Each execution is recorded as a **`FetchRun`** per
collection, with a **`FetchedFile`** per planned request; an operator's "Run now" is a **`LoaderJob`**
(`ingestion/models.py`) in the async job system, with live progress. `HarvestFeed` (§3.4) is a
`DataFeed` species; a **`PushFeed`** (§3.2) is a separate model with its own senders and deliveries.

### 4.2 Key Design Decisions

- **Item is a plain table; zonal stats is the hypertable:** Item is read by collection, not by time window, so a
  hypertable bought it nothing but planning cost and the loss of a primary key. `BoundaryZonalStats`, written per
  boundary per timestep, is the one TimescaleDB hypertable
  ([ADR-0047](../adr/0047-item-is-a-plain-table-only-zonal-stats-is-a-hypertable.md)).
- **Footprints are plain columns:** An Item's extent is `bounds` (a four-float array, west/south/east/north) and, for
  a non-rectangular footprint, `geometry` (GeoJSON in a JSON column). Neither is a PostGIS column; PostGIS serves the
  administrative boundaries used for clipping and zonal statistics.
- **JSONB for extensibility:** `extra_fields` and `properties` columns use PostgreSQL JSONB to accommodate STAC
  extensions and custom metadata without schema migrations.
- **Variable as a first-class entity:** Standard STAC does not have a Variable concept. GeoRiva introduces it to hold
  per-variable configuration that would otherwise be duplicated across Items or encoded in Collection-level metadata.

---

## 5. Data Serving & Visualization

The serving layer is designed around a key philosophy: move rendering to the browser and serve data in formats that
enable modern, interactive visualization experiences comparable to applications like Windy.com.

### 5.1 STAC API

GeoRiva exposes a standards-compliant STAC API (`/api/stac/`) for data discovery. This allows any STAC-compatible client
(including the bundled STAC Browser) to search, filter, and browse the data catalog. The API is generated from the
internal data model with minimal translation since the models are STAC-aligned by design.

### 5.1a EDR API

Alongside STAC, GeoRiva exposes an **Environmental Data Retrieval (EDR) API** (`/api/edr/`, OGC API – EDR 1.1). EDR is
purpose-built for spatio-temporal environmental data and provides query patterns — position, area, cube — that suit
point/time-series extraction from gridded fields far better than STAC item search. An async **Jobs API** (`/api/jobs/`)
exposes the status of long-running loader and processing jobs.

> **As-built status:** The EDR **metadata plane** is implemented: landing page, conformance
> (core, collections, oas30, html, geojson), collection list, and collection detail. The detail
> document is the GetCapabilities equivalent — it advertises spatial/temporal extents, the explicit
> timestep list, `parameter_names` with units and WeatherLayers palette hints (under an `x-georiva`
> extension), the advertised `data_queries`, and a canonical cross-link to the matching STAC
> collection. Collection ID = `{catalog}.{collection}`; a bare slug redirects to it while it names one
> collection, and is a 404 listing the ids when it names several
> ([ADR-0045](../adr/0045-an-edr-collection-id-is-catalog-dot-collection.md)).
>
> Both time lists in the document are bounded, because one item row exists per `(reference_time,
> time)`: `extent.temporal.values` is the latest run's valid times, and `x-georiva.runs` is the
> newest `runs_limit` runs (five by default, `?runs_limit=N` up to 20). A client that needs the
> runs beyond that window, or one run's valid times, follows the `related` link to
> `/api/runs/{catalog}/{collection}/` and asks there with `?reference_time=` and `?valid_times=1`
> ([ADR-0026](../adr/0026-a-model-run-is-a-first-class-ingestion-record.md)).
>
> **Gaps:** The EDR **data-retrieval plane is not yet implemented** — `position`, `area`, `locations`,
> `instances`, and `cube` endpoints are stubbed/commented out. CoverageJSON output is not yet offered
> (only JSON/GeoJSON). In the interim, equivalent point/area extraction is available through the
> Analysis API (§7.1), which is not yet wired under the EDR query paths.

### 5.2 Tile Serving with Titiler

Titiler serves map tiles from wherever an asset's bytes are: a COG in MinIO (`titiler-app/app/assets.py`), a Remote
COG at its upstream href, or a field of an upstream store (`titiler-app/app/store.py`; §3.4). It holds no database
connection of its own: render configuration, and where a Remote or Store asset lives, reach it through a Redis cache,
falling back to a Django callback (`/api/tile-config/{org}/{catalog}/{collection}/{variable}/`) on a miss.

Both tile strategies originally under discussion are now served, and the choice belongs to the caller:

- **Styled tiles:** Titiler applies a color ramp server-side and returns pre-styled image tiles. Ramps and per-variable
  styles are configured in the admin ([ADR-0022](../adr/0022-two-layer-styling-ramps-and-variable-styles.md)), and a
  variable may expose several ([ADR-0023](../adr/0023-style-multiplicity-on-the-machine-plane.md)).
- **Encoded textures:** Titiler returns raw data-encoded pixels that the frontend shading library interprets and styles
  itself — see §5.3.

Titiler carries no tenancy logic. Every tile request is authorized by nginx before it arrives (§9.2).

### 5.3 On-Demand Encoded Textures for Frontend Shading Libraries

For integration with frontend shading libraries like WeatherLayers GL, Titiler serves encoded textures where pixel
values represent actual data values (not visual colors). The frontend library decodes these values and applies styling,
interpolation, and animation in the browser. This approach enables:

- Smooth temporal animations between time steps
- Interactive value picking (hover to see the value at any point)
- Custom color ramps applied client-side in real time
- Particle/wind animations from vector data

These textures are **derived per request, never stored**. `SemanticRescale` in `titiler-app` resolves the variable's
current `value_min`/`value_max` from Redis/Django at request time, so editing a render range takes effect immediately
with no regeneration, no staleness marking, and no mixed old/new serving window
([ADR-0021](../adr/0021-on-demand-encoded-textures.md)).

### 5.4 STAC Browser

A standalone STAC Browser service is included in the Docker stack, connected to GeoRiva's STAC API. This provides an
out-of-the-box discovery and preview interface without requiring custom frontend development.

### 5.5 WMTS for OGC Clients

Desktop GIS and other OGC tooling speak WMTS rather than XYZ or STAC, so GeoRiva serves it across both halves of the
stack:

- **Capabilities** — `GET /api/wmts/{org}/WMTSCapabilities.xml`, served by Django (`wmts/`). It is a DRF view so that a
  presented `grv_` key becomes `request.user` through the project's one identity path, and a member's key widens the
  advertised layers exactly as their login would.
- **`GetTile`** — the KVP shim in `titiler-app` at `/titiler/{org}/wmts?REQUEST=GetTile`, which translates WMTS
  parameters onto the same tile machinery every other raster request uses.

The organisation appears both in the dialled host and in the path, and the host is the authority — the path may only
agree with it ([ADR-0013](../adr/0013-org-in-the-path-on-the-machine-plane.md)). A mismatch is reported as *absent*,
not forbidden: which catalogs another institution runs is not the caller's business. The same reasoning shapes the
error surface, which nginx renders as OWS `ExceptionReport` documents so a WMTS client gets XML it can parse rather
than an HTML error page — a denial says neither which check failed nor whether anything is there, since distinguishing
them would answer precisely the question the `private` tier exists to keep quiet
([ADR-0014](../adr/0014-private-tier-and-per-user-api-keys.md)).

### 5.6 Vector Tiles with Martin

For vector overlays — primarily administrative boundaries used in clipping and zonal statistics — the stack includes a
**Martin** vector tile server (`georiva-martin`) reading directly from PostGIS. This serves boundary geometries as
MVT/PBF tiles to the frontend, complementing Titiler's raster tiles.

### 5.7 Downloads

Seeing data and downloading it are separate questions. **Download access** (`downloads/`) is `open` or `restricted`,
set on a Catalog and inherited by its Collections and Variables unless one overrides it
([ADR-0057](../adr/0057-downloads-can-be-restricted-to-grantees-without-hiding-the-data.md)). A restricted asset still
draws on a map and still appears in STAC, but its href is the **Download gate**
(`/api/downloads/{catalog}/{collection}/{item}/{asset}/`), which checks the caller holds a live **Download grant**
(`DownloadGrant`, to a person or an access group), records the request in the `DownloadLog` (one row
per caller and file an hour), and redirects to a short-lived
presigned URL. The assets bucket's anonymous-read policy is generated from the database and excludes restricted
prefixes, and Titiler reads those COGs with the service's own keys, so restricting a download does not stop the layer
drawing. `downloads/access.py` is the one resolver; nothing else reads the `download_access` fields.

---

## 6. Staging & Derivation

Not every file that arrives is ready to serve. A raw CHIRPS series is an *input* to a monthly anomaly, not a layer
anyone should see on a map; a climatological baseline is consumed by an index and never rendered on its own. GeoRiva
separates those two populations into **tiers**, and the act of turning one into the other is **Derivation**.

This is the write-side counterpart of §3's ingestion. It has its own app (`processing/`), its own Celery queue
(`georiva-processing`), and its own decision record ([ADR-0005](../adr/0005-generic-derivation-engine.md)).

### 6.1 The Two Tiers

| Tier          | Grain            | Served? | Model                                   |
|---------------|------------------|---------|-----------------------------------------|
| **Staging**   | source / acquisition — one Item per raw file | No  | `staging/` — `StagingCollection`, `StagingItem`, `StagingAsset` |
| **Published** | product — one Item per timestep              | Yes | `core/` — `Collection`, `Item`, `Asset` |

Both mirror the STAC spec (Collection / Item / Asset) and share abstract base models, but they answer different
questions. A `StagingItem` follows the shape of the *file that arrived*: one row per raw artifact, a flexible temporal
extent (nullable `datetime` plus optional `start_datetime`/`end_datetime`), and assets carrying the `source` role. It is
one item per file, not per timestep. A Published `Item` is one row per timestep, because that is the access pattern
serving needs ([ADR-0004](../adr/0004-staging-tier-and-abstract-stac-models.md); both are plain tables since
[ADR-0047](../adr/0047-item-is-a-plain-table-only-zonal-stats-is-a-hypertable.md)).

"Raw" is expressed as an asset *role*, not as a tier name. And "Published" does not mean "public": a Published
Collection carries a `visibility` of `public`, `private`, or `internal` (§8). **Intermediate products** — a climatology
that only exists to feed an index — live in Published with `visibility=internal`: they are product-shaped and derived,
so Staging would be the wrong tier, but nothing should ever serve them.

Which tier a file lands in is **computed, not configured**. The Loader routes a fetched file to the staging bucket if
and only if some enabled derived product of that feed declares a staging-tier input on that collection; otherwise it
goes straight to Published. There is no operator toggle, because a toggle produces a drift class — "configured to
publish, but a product needs staging, so the product silently never runs" ([ADR-0008](../adr/0008-configurable-derivation-products.md)).
The rule is: *no derivation, no staging.*

### 6.2 The Derivation Engine

The engine (`processing/engine.py`) is the generic, domain-agnostic run loop — the write-side counterpart of the
Loader. It owns:

```
enumerate units → take the run lock → resolve inputs → idempotency check → readiness
    → compute (recipe.transform) → write asset → register Published Item/Asset
    → write DerivationLinks → emit event
```

It knows nothing about climate semantics — no seasons, no baselines, no indices. The same primitive,
`run(recipe, selector)`, serves event-driven, scheduled, and manual invocation, so a backfill and a live trigger take
the same path through the same code.

Per-unit compute is dispatched to the `georiva-processing` queue so a long derivation run cannot starve ingestion, and
ingestion cannot starve it.

### 6.3 Recipes

A **recipe** is a declarative plugin registered against the engine (`@RecipeRegistry.register`) describing one family of
derivation. It declares, and does not execute:

| Hook                | Declares                                                          |
|---------------------|-------------------------------------------------------------------|
| `enumerate_units`   | the production units this run should cover                        |
| `declared_inputs` / `resolve_inputs` | named selectors over Staging and/or Published        |
| `readiness`         | whether a unit's inputs are complete enough to compute            |
| `transform`         | the pure computation                                              |
| `outputs`           | the Published Collection slug and Item time key to write into     |

Two recipes ship today: **promotion** (Direct → Published, for ready products needing only inline normalization) and
**climatology** (a staging series → climatologies, anomalies, relative anomalies and trends across
`period × season × quantity`). Recipe families for ML/forecast post-processing and impact-based analysis register the
same way, without editing the engine.

### 6.4 Derived Products & Pinned Bindings

Recipes describe *how*. What decides **which** recipe runs, on what, and when, is configuration:

- A **Derived Product Definition** is the plugin-agnostic blueprint a feed offers — `recipe_type`, a `config_schema`,
  declared inputs/outputs, and a `trigger_mode` of `event | scheduled | manual`. Pure declaration in `core`, so both the
  feed layer and the engine can read it without a circular dependency.
- A **`DerivedProduct`** is the operator's saved configuration of one such blueprint, created through the setup wizard.
- **Pinned bindings** (`DerivedProductInput` / `DerivedProductOutput`) resolve the product's feed-local collection keys
  to actual catalog `Collection` FKs, **once**, at enable time ([ADR-0010](../adr/0010-pinned-collection-bindings-for-derived-products.md)).

Pinning is what makes dispatch cheap and safe. When an input lands,
`sources.derivation_invocation.dispatch_for_input` matches the trigger's `(collection_id, tier)` against the pinned rows
in one indexed query, then calls the engine's generic `run(recipe, selector)`. Because the match is by foreign key,
catalog scoping falls out for free — an Item in one catalog cannot trigger another catalog's products even under a
shared slug — and renaming a collection cannot break a binding. This module is the *only* place that joins product
configuration to the engine, which is what keeps the engine free of any import from the feed layer.

### 6.5 Lineage

Every derived Item records where it came from. A **`DerivationLink`** is one row per (output, input) edge, tagged with
the recipe id, recipe version, and an input hash. Inputs may be Staging or Published Items — exactly one of the two
source FKs is set, enforced by a check constraint.

Lineage is **descriptive, not an execution plan**: it records what happened, and is not consulted to decide what to run
next. It lives in the `staging` app so the data-layer dependency direction stays `staging → core`, leaving `core`
dependency-free.

### 6.6 Shared Geoprocessing

The numerical work lives in `geoprocessing/` — a pure, **non-Django** library. Functions take in-memory rasters (numpy
arrays with an affine transform and CRS, or xarray objects) plus parameters, and return rasters or scalars. No Django,
no storage, no request layer: callers own their own I/O.

| Module        | Provides                                                        |
|---------------|-----------------------------------------------------------------|
| `algebra`     | `raster_combine`, `safe_divide`                                 |
| `temporal`    | `climatology`, `anomaly`, `trend`, `temporal_aggregate`, seasons |
| `regrid`      | `regrid_array` (via `rasterio.warp.reproject`)                  |
| `calendar`    | `convert_calendar` (via xarray + cftime)                        |
| `zonal`       | `zonal_stats_from_array`, `mask_and_aggregate`, geometry reprojection |

This is deliberately shared between **compute-on-write** (derivation, §6.2) and **compute-on-read** (analysis, §7). One
implementation of "anomaly" serves both, and every operation is unit-testable without a database.

---

## 7. Analysis Layer

The analysis layer is where GeoRiva moves beyond data serving into data processing. The vision is to provide
analysis-ready datasets and a pluggable framework that can leverage the broader ecosystem of scientific Python libraries
for domain-specific computation.

### 7.1 Core Analysis Capabilities

At its foundation, the system will support:

- Time-series extraction at points and over regions
- Spatial subsetting and aggregation
- Basic statistical summaries

These are the building blocks that all higher-level analysis modules can rely on.

> **As-built status:** The analysis layer is implemented as two concrete, purpose-built modules
> under `analysis/` rather than the generic operator framework originally envisioned in §7.2.
>
> **Time-series (`analysis/timeseries/`)** — reads each asset in the window through `core.values` (Direct read,
> §7.4). Two endpoints:
> - `GET /api/analysis/timeseries/point/` — nearest-grid-cell series for a lat/lon (synchronous).
> - `POST /api/analysis/timeseries/area/` — zonal series over an arbitrary GeoJSON polygon: `core.values`
    > reads the window under the polygon and masks it with `rasterio.features.rasterize`, then
    > `mean`/`sum`/`min`/`max`/`std` aggregation (synchronous).
>
> **Zonal statistics (`analysis/zonal_stats/`)** — admin-boundary statistics, computed when someone picks a level on
> the item page's map (`POST /api/analysis/area-statistics/`, in the request, `on_view.py`), or for every COG as data
> arrives, as the Collection chooses (`Collection.boundary_stats_timing`; a new one is Off,
> [ADR-0065](../adr/0065-area-statistics-are-computed-when-viewed-unless-a-collection-asks-for-them-ahead.md)).
> A Variable whose area map is off (`Variable.has_area_map`) has none computed, whoever asks. A Celery
> task (`compute_boundary_zonal_stats`, `georiva-bookkeeping` queue — per-asset bookkeeping nothing
> waits on, [ADR-0037](../adr/0037-bookkeeping-has-its-own-queue-and-worker.md))
> runs per COG asset, taking the cells whose centre lies inside each boundary
> (`geoprocessing.zonal`) and skipping an asset whose rows are up to date, writing `mean/min/max/sum/std/count` per (Item × Variable × AdminBoundary) into the
> `BoundaryZonalStats` TimescaleDB hypertable. Levels come from `Collection.boundary_stats_levels` and
> the `adminboundarymanager` package; a `compute_boundary_stats` command backfills history. These
> stats are served to the frontend as **vector tiles via Martin** (a generated PostgreSQL function,
> `create_martin_function`, exposed at `/martin/boundary_stats/{z}/{x}/{y}`). That function requires
> `org`, `catalog`, `collection` and `variable` query params — Martin sees no Host, so the
> organisation travels in the URL Django writes (ADR 0013). No DRF endpoint returns the
> numbers — they are consumed through Martin/DB.

### 7.2 Pluggable Analysis Modules

> **Terminology.** Earlier revisions of this document described analysis modules as producing new derived Items that
> flow back into the core. That work is now **Derivation** (§6) and lives in `processing/`, not here. The distinction is
> load-bearing:
>
> - **Derivation** is the write-side act — compute *and persist*. Runs on the `georiva-processing` queue, writes
>   Published Items, records lineage. "Derivation = analysis you persist."
> - **Analysis** is the read-side act — compute *on read*, in response to a request, and do not persist.
>
> Both call the same `geoprocessing/` library (§6.6). What separates them is whether the result becomes a row.

What remains open here is a plugin contract for the **read side**: a base contract letting contributors add new
compute-on-read operations — agricultural indices, hydrological summaries, forecast verification — without modifying
the core. Such a module would define:

- **Input requirements** — which Items/Variables it consumes
- **Computation logic** — the actual processing, ideally delegated to `geoprocessing/` or the wider Xarray ecosystem
- **Output specification** — the response shape it returns

A module that needs to *persist* its output should be a recipe (§6.3), not an analysis module.

> **As-built gaps:** This read-side plugin framework is **not yet implemented**. There is no analysis
> operator registry or plugin contract today (an earlier `analysis/registry.py` / `OperatorRegistry`
> no longer exists); the two shipped modules (§7.1) are wired directly. Integration with external
> libraries (Xclim, Verde, scikit-learn, §7.3) is also not yet present; current analysis reads through
> `core.values` (rasterio and xarray) only. Formalizing the contract — ideally sharing the parameter-manifest
> vocabulary from [`plugin-parameter-contract.md`](./plugin-parameter-contract.md) — remains future
> work. Note that the *write-side* equivalent is done: recipes register against the Derivation Engine
> today (§6.3).

### 7.3 Integration with Existing Analysis Libraries

A core design goal is to not reinvent the wheel. The scientific Python ecosystem already has excellent libraries for
working with gridded data, and GeoRiva's data formats (COGs, Zarr, Xarray-compatible structures) are chosen specifically
to interoperate with them.

Analysis modules are expected to leverage existing packages rather than implement algorithms from scratch. Some examples
of the kinds of libraries that fit naturally:

| Library       | Domain                    | Example Use                                                   |
|---------------|---------------------------|---------------------------------------------------------------|
| Xclim         | Climate indices           | SPI, SPEI, growing degree days, heat wave detection           |
| Xarray / Dask | General array computation | Resampling, aggregation, parallel processing                  |
| Rioxarray     | Raster I/O                | Reading/writing COGs within analysis pipelines                |
| Verde         | Spatial processing        | Gridding, trend estimation, cross-validation                  |
| scikit-learn  | Machine learning          | Anomaly detection, classification, regression on gridded data |
| Regionmask    | Regional analysis         | Masking and aggregation by geographic regions (not a dependency today) |

The key consideration is Xarray compatibility — if a library works with Xarray datasets, it should slot into GeoRiva's
analysis framework with minimal friction. The system is not tied to any single analysis domain; the plugin contract
simply needs a module that can read Items in and produce Items out.

### 7.4 Reading Values, and the Timeseries Store

**One seam reads values.** `core/values` is the only place that opens an asset to read numbers
([ADR-0046](../adr/0046-values-are-stored-as-produced-and-converted-when-read.md)). `values.session()` reads a field, a
window, a point or a series of a local COG, a Remote COG or a Store asset, north-up as float32 with NaN for no data,
and `values.readable(assets)` narrows a queryset to the assets it can read. Values are stored as produced, in the
Variable's source unit, and converted to the served unit when they leave — so changing a unit rewrites no file. A
guard test (`core/tests/test_values_guard.py`) fails any other `rasterio.open` / `xarray.open_*` outside its
allow-list.

**Timeseries are read directly by default.** A series reads each asset in the window (Direct read), with no index and
no build, so it is always current and COGs stay the source of truth
([ADR-0058](../adr/0058-timeseries-are-read-directly-by-default-a-collection-may-keep-a-time-chunked-store.md)).

**A Collection may keep a Timeseries store.** An admin can switch a Collection's **Timeseries route** to *Full Zarr*.
GeoRiva then keeps a time-chunked Icechunk copy on the `georiva-zarr` bucket (`timeseries_store/`), written only in
complete chunks — one forecast run, or one calendar period. A closing run updates it on `georiva-bookkeeping`
(`update_timeseries_store`), a beat sweep backs that up, and switching the route on backfills it one run per task. A
read never waits on the store: Direct read fills whatever it has not committed. This is built; Zarr at catalog level,
or laid out for external sharing, is not (§11.5).

### 7.5 Mini-Dashboards

Analysis results and key data summaries will be presentable as mini-dashboards embedded throughout the system. These are
lightweight, auto-updating views that surface insights from the analysis layer without requiring users to build custom
visualizations.

> **As-built status:** Not yet a general capability. The admin home page carries a Feed health panel
> ([ADR-0064](../adr/0064-the-home-page-says-how-feeds-are-doing-now.md)), and the `visualization/`
> app provides an item preview page in the admin. Map visualization is delivered via the
> `tile-config` endpoint, on-demand encoded textures + WeatherLayers GL, Titiler raster tiles, and
> Martin vector tiles rather than embedded analysis mini-dashboards.

---

## 8. Multi-Tenancy & Access Control

GeoRiva is designed to host several institutions on one deployment — a regional centre and the national services it
serves, each seeing their own data and each other's only where that was intended. Tenancy is therefore not a feature
bolted onto the side; it is an invariant that every layer has to honour.

### 8.1 The Organisation

An **Organisation** is an institution. It owns a Wagtail `Site` (so each org answers on its own hostname), a page tree,
a page-permission group, and everything downstream: catalogs, collections, items, assets, feeds, boundaries. The active
organisation is resolved from the request's host.

Provision one with `create_organisation <slug> --name "…"`. A fresh install has none — `bootstrap_central_org` claims
Wagtail's default Site for a first, central org, and must be run before anything is ingested.

### 8.2 Row-Level Scoping

Every model declares where it stands via an `ORGANISATION_LOOKUP`: an ORM path to the owning organisation, or one of the
sentinels `SHARED_REFERENCE_DATA`, `ORGANISATION_SELF`, `PAGE_TREE`, `NOT_ORM_SCOPABLE`, `via_related(path)`, or
`via_content_object(...)`. A model that declares nothing cannot be scoped, and **raises** rather than silently leaking
([ADR-0011](../adr/0011-row-level-tenancy-choke-point.md)).

Scoping goes through one dispatcher in `organisations/ownership.py` — `scope_rows` for a queryset,
`belongs_to_active_org` for an object in hand. Callers never read declarations themselves. A nullable lookup path
combined with `ORGANISATION_GLOBAL_TIER` means *null = the instance-wide tier*: readable by every org, writable only by
the instance administrator.

Wagtail pages are org-owned through the Site → root-page link. The dispatcher scopes them, and Wagtail's own
pk-taking page views — which would otherwise let one org open another's page by guessing an id — are closed separately
([ADR-0016](../adr/0016-per-org-page-trees-in-the-admin.md)).

### 8.3 Visibility Tiers

A Published Collection carries one of three visibilities:

| Visibility | Who may see it                                    |
|------------|---------------------------------------------------|
| `public`   | anyone                                            |
| `private`  | members of the organisation owning the host, and holders of a live Download grant reaching into the collection ([ADR-0057](../adr/0057-downloads-can-be-restricted-to-grantees-without-hiding-the-data.md) §3) |
| `internal` | nobody — never served, on any plane, to anyone    |

Serving code never filters `visibility` by hand; it goes through `Collection.objects.visible_to(request)`.
`internal` is what makes intermediate derivation products (§6.1) safe to keep in the Published tier.

### 8.4 Identity

Two credentials reach the same `request.user`: a session (browser, admin) and a per-user API key prefixed `grv_`
(machines, notebooks, GIS clients). Every serving plane applies them in the same order —
`ApiKeyAuthentication`, then session — so a member's key widens what they can see exactly as their login would, and a
broken key produces the same 401 everywhere ([ADR-0014](../adr/0014-private-tier-and-per-user-api-keys.md)).

### 8.5 The Machine Plane

Tile servers and other machine consumers cannot rely on a `Host` header alone, so the organisation travels **in the
path**: `/titiler/<org>/<catalog>/<collection>/<variable>/…`, `/api/tile-config/<org>/…`,
`/martin/boundary_stats/{z}/{x}/{y}?org=…` ([ADR-0013](../adr/0013-org-in-the-path-on-the-machine-plane.md)). These URLs
are always built through `core/machine_plane/addresses.py`, never by hand.

Authorization for those routes happens at the **proxy**, not in the tile servers (§9.2). Titiler and Martin stay
general-purpose and tenancy-free; nginx asks `core/machine_plane/auth_view.py` first
([ADR-0015](../adr/0015-nginx-auth-request-gateway-for-tiles.md)).

One deliberate exception: the `tile-config` callback is `public`-only. Titiler forwards no credential when it calls
back for render configuration, so there is nobody to ask — and answering anything but `public` there would leak.

### 8.6 Storage Paths

Tenancy is expressed in object storage too. The first segment of every key on every bucket is the owning organisation's
slug:

```
{org}/{catalog}/{collection}/{variable}/{year}/{month}/{day}/
```

This makes ownership legible from a path alone, and makes per-org bucket policies or exports possible without a
database lookup.

There are eight buckets (`BucketType`, `core/storage/manager.py`), each named `georiva-<type>`:

| Bucket         | Holds                                                                                     |
|----------------|-------------------------------------------------------------------------------------------|
| `incoming`     | Files delivered to a push feed (§3.2). Notifies; versioned.                                |
| `sources`      | Files a source plugin fetched for the Published path. Notifies.                            |
| `staging`      | Fetched files held as derivation inputs (§6.1). Notifies, on its own list.                 |
| `archive`      | Raw files kept after ingestion, where a catalog asks for that.                             |
| `assets`       | The COGs ingestion and derivation write. Anonymous read, except restricted prefixes (§5.7). |
| `zarr`         | Timeseries stores (§7.4).                                                                  |
| `publications` | What publisher plugins write through `PublicationSink` ([ADR-0027](../adr/0027-shared-build-discipline-without-a-writer-abstraction.md)). |
| `quarantine`   | Files refused out of `incoming` (§3.2).                                                    |

Key layouts are in [Storage](../plugins/storage.md).

---

## 9. Infrastructure & Deployment

```mermaid
flowchart TB
    client(["Browsers, GIS clients, scripts"])
    sender(["Push feed senders"])

    subgraph EDGE["Edge"]
        proxy["georiva-web-proxy<br/>nginx"]
    end
    subgraph SERVE["Serving"]
        app["georiva<br/>Django + Wagtail"]
        titiler["georiva-titiler-app"]
        martin["georiva-martin"]
        browser["georiva-stac-browser"]
    end
    subgraph WORK["Background work"]
        beat["georiva-celery-beat"]
        wDefault["georiva-celery-default-worker"]
        wIngestion["georiva-celery-ingestion-worker"]
        wProcessing["georiva-celery-processing-worker"]
        wBookkeeping["georiva-celery-bookkeeping-worker"]
        cMinio["georiva-minio-consumer"]
        cStaging["georiva-staging-consumer"]
    end
    subgraph STATE["State"]
        redis[("georiva-redis")]
        minio[("georiva-minio")]
        pgbouncer["georiva-pgbouncer"]
        db[("georiva-db<br/>PostgreSQL + TimescaleDB + PostGIS")]
    end
    subgraph SETUP["One-shot"]
        plugins["georiva-plugins<br/>installs source plugins, then exits"]
    end

    client -- "requests" --> proxy
    sender -- "S3 uploads" --> proxy
    proxy --> app
    proxy --> titiler
    proxy --> martin
    proxy --> browser
    proxy -- "S3 uploads" --> minio
    proxy -. "tile auth" .-> app

    app -- "tasks" --> redis
    beat -- "scheduled tasks" --> redis
    redis -- "tasks" --> wDefault
    redis -- "tasks" --> wIngestion
    redis -- "tasks" --> wProcessing
    redis -- "tasks" --> wBookkeeping
    minio -- "bucket events" --> redis
    redis -- "bucket events" --> cMinio
    redis -- "bucket events" --> cStaging
    cMinio -- "tasks" --> redis
    cStaging -- "tasks" --> redis

    titiler -- "reads COGs" --> minio
    wIngestion -- "writes COGs" --> minio
    app --> pgbouncer
    martin --> pgbouncer
    pgbouncer --> db
    plugins -. "shared plugin volume" .-> app
```

*Figure 4: The Docker Compose stack: all 17 services, grouped by role. Only the request, bucket-event and task flows
are drawn; every worker and consumer also reads and writes the database and object storage.*

### 9.1 Service Inventory

| Service (compose name)                    | Technology                            | Purpose                                                                   |
|-------------------------------------------|---------------------------------------|---------------------------------------------------------------------------|
| Web Application (`georiva`)               | Django / Wagtail                      | Core engine, admin, STAC API, EDR API, Jobs API, plugin host              |
| Default Worker (`...-default-worker`)     | Celery                                | Sweeps, cleanup, scheduling, and harvests — `georiva-default` queue        |
| Ingestion Worker (`...-ingestion-worker`) | Celery                                | Fetch and extraction only — `georiva-ingestion` queue (1 process by default) |
| Processing Worker (`...-processing-worker`) | Celery                              | Derived work something waits on: derivation units and publishes — `georiva-processing` queue |
| Bookkeeping Worker (`...-bookkeeping-worker`) | Celery                            | Bookkeeping nothing waits on: zonal stats and Timeseries store updates — `georiva-bookkeeping` queue |
| Scheduler (`...-celery-beat`)             | Celery Beat                           | Schedules periodic tasks (source polling, sweeps, maintenance)            |
| MinIO Consumer (`...-minio-consumer`)     | App process (BLPOP)                   | Consumes Bucket notifications for `incoming` and `sources` from a Redis list and enqueues ingestion |
| Staging Consumer (`...-staging-consumer`) | App process (BLPOP)                   | Same, for files landing in the staging bucket ahead of derivation         |
| Tile Server (`...-titiler-app`)           | Titiler (FastAPI)                     | Serves raster map tiles from COGs in MinIO, Remote COGs and upstream stores |
| Vector Tiles (`...-martin`)               | Martin                                | Serves boundary/vector MVT tiles from PostGIS                             |
| STAC Browser (`...-stac-browser`)         | stac-browser                          | Standalone STAC catalog browsing UI                                       |
| Web Proxy (`...-web-proxy`)               | Nginx                                 | Reverse proxy, static & media, **and the `auth_request` tile auth gateway**|
| Database (`...-db`)                       | PostgreSQL 18 + TimescaleDB + PostGIS | Models, the zonal-stats hypertable, spatial data                          |
| Connection Pooler (`...-pgbouncer`)       | PgBouncer                             | Pools DB connections for the app and Martin                               |
| Cache / Broker (`...-redis`)              | Redis                                 | Celery broker, application cache, and Bucket-notification bus                     |
| Object Storage (`...-minio`)              | MinIO                                 | S3-compatible storage for all binary assets                               |
| Plugin Installer (`...-plugins`)          | App image, one-shot                   | Installs the source plugins listed in `plugins.toml` into a shared volume, then exits ([ADR-0035](../adr/0035-source-plugins-install-once-into-a-shared-volume.md)) |

### 9.1.1 Sender endpoint for push feeds

Machine senders upload over the S3 API only ([ADR-0034](../adr/0034-push-feeds-replace-manual-upload.md)); there is
no FTP or SFTP. The web proxy has a second server block for it, matched on any name starting `s3.` (for example
`s3.example.org`, or `s3.localhost` in development). It proxies straight to MinIO with the `Host` header preserved, so
request signatures verify, and streams bodies without buffering to disk, so multi-GB multipart uploads work.
Setting up a sender, with `georiva_push.py` and its cron folder mode, is in
[Sending to a Push Feed](../push-feed-senders.md).

- Point DNS for `s3.<your domain>` at the proxy and set `MINIO_PUBLIC_ENDPOINT` to that name. The feed page builds its
  `rclone` config from it. If the proxy listens on a port other than 80/443 (`GEORIVA_WEB_PROXY_PORT`), include it
  (`s3.localhost:8080`); the port is part of the signed `Host`, and the proxy passes it through unchanged. The
  `localhost:9000` default bypasses the proxy and is not a sender endpoint.
- Authorisation stays with MinIO: each sender's credentials may only `PutObject` under its own feed's prefix in
  `incoming`. nginx adds no tenancy logic.
- Until TLS fronts the proxy the endpoint is plain HTTP and credentials travel in the clear. Once TLS is in place move
  the `s3.*` server block to `listen 443 ssl` and set `MINIO_PUBLIC_ENDPOINT_USE_SSL=true`; senders must then use
  `https://`.

Senders are added, rotated and revoked on the push feed's page by users holding `manage_push_senders`. Each is a MinIO
user created through the admin API with a `PutObject`-only policy on `incoming/<org>/<catalog>/*`; GeoRiva keeps the
access key and shows the secret once, with a ready-to-paste `rclone` config. Deleting the feed revokes its senders.

Check it with `rclone copy file.nc sender:incoming/<org>/<catalog>/` using an `s3` remote whose `endpoint` is the
proxy and `provider = Minio`.

### 9.2 Key Infrastructure Decisions

- **MinIO over cloud S3:** MinIO provides S3 API compatibility while keeping the entire stack self-contained for
  on-premises deployment, which is critical for many National Meteorological Services.
- **TimescaleDB beside PostgreSQL:** zonal statistics — one row per boundary, variable and timestep — are a
  TimescaleDB hypertable. Item is not; it is read by collection
  ([ADR-0047](../adr/0047-item-is-a-plain-table-only-zonal-stats-is-a-hypertable.md)).
- **Redis-based event ingestion:** MinIO publishes bucket notifications to a Redis list via its native Redis target; a
  dedicated consumer (`georiva-minio-consumer`) drains the list and enqueues Celery tasks for arriving files (a second
  consumer does the same for the staging bucket). This replaced the originally-planned MQTT/Mosquitto broker, removing
  an infrastructure component and reusing Redis.
- **Split Celery workers:** Four queues and four worker services, split by *what waits on the task* rather than by
  how heavy it is ([ADR-0025](../adr/0025-the-ingestion-queue-admits-only-fetch-and-extraction.md),
  [ADR-0037](../adr/0037-bookkeeping-has-its-own-queue-and-worker.md)): sweeps, cleanup, scheduling and harvests
  (`georiva-default`), fetch and extraction (`georiva-ingestion` — the critical path for data availability, and
  nothing else), derived work something waits on (`georiva-processing` — derivation units and publishes), and
  bookkeeping nothing waits on (`georiva-bookkeeping` — zonal stats and Timeseries store updates). So neither large
  ingests nor long derivation runs can starve routine tasks — or each other — and no fan-out of bookkeeping sits in
  front of a publish or delays the next file becoming available.
- **Tile authorization at the proxy:** Titiler and Martin hold no tenancy logic. Nginx issues an `auth_request`
  subrequest into `core/machine_plane/auth_view.py` before proxying any tile, so both tile servers stay
  general-purpose and there is exactly one place that decides who may see what
  ([ADR-0015](../adr/0015-nginx-auth-request-gateway-for-tiles.md)).
- **PgBouncer connection pooling:** A pooler fronts PostgreSQL so the app workers and Martin can share a bounded set of
  database connections.
- **Redis as triple-purpose:** Redis serves as the Celery broker, the application cache, *and* the Bucket-notification bus,
  reducing the number of infrastructure components.

---

## 10. Technology Stack Summary

| Category         | Technology                            | Notes                                       |
|------------------|---------------------------------------|---------------------------------------------|
| Web Framework    | Django 6.x + Wagtail 7.x              | Core engine, admin, plugin host             |
| Database         | PostgreSQL 18 + TimescaleDB + PostGIS | Primary data store (TimescaleDB HA image)   |
| Connection Pool  | PgBouncer                             | DB connection pooling                       |
| Object Storage   | MinIO                                 | S3-compatible, self-hosted                  |
| Task Queue       | Celery + Redis                        | Async processing, four queues               |
| Raster Tiles     | Titiler                               | COG-native tile serving                     |
| Vector Tiles     | Martin                                | MVT tiles from PostGIS (boundaries)         |
| Discovery APIs   | STAC API + OGC API – EDR              | Catalog search + environmental retrieval    |
| STAC Browser     | Radiant Earth stac-browser            | Data discovery UI                           |
| Analysis         | Xarray-compatible ecosystem           | Pluggable, domain-agnostic                  |
| Data Formats     | COG; Icechunk/Zarr                    | COG is what ingestion writes; Zarr for Timeseries stores and upstream stores; textures derived on demand |
| Frontend Viz     | WeatherLayers GL                      | Browser-side rendering                      |
| Event Ingestion  | MinIO → Redis list → consumer         | Bucket notifications (Mosquitto dropped)    |
| Reverse Proxy    | Nginx                                 | Routing, static/media, tile auth gateway    |
| Multi-tenancy    | Org-scoped rows + org-first paths     | Row-level choke point, visibility tiers     |
| Containerization | Docker + Docker Compose               | Full stack orchestration                    |
| Language         | Python 3.12+                          | Primary development language                |

---

## 11. Open Questions & Discussion Points

This section is a live list of what is **not** settled. Decisions that *have* been made live in
[`docs/adr/`](../adr/) — see the table at the end of this section for the ones this document used to debate.

### 11.1 Read-Side Analysis Plugin Contract

The write side is done: recipes register against the Derivation Engine and new families need no core changes (§6.3).
The read side has no equivalent. The two shipped modules (time-series, zonal stats) are wired directly, and there is no
contract a contributor could implement to add a third.

Open: should it share the parameter-manifest vocabulary from
[`plugin-parameter-contract.md`](./plugin-parameter-contract.md)? Should a read-side module be allowed to be
long-running (Celery + job polling), or must it answer within a request?

### 11.2 EDR Data-Retrieval Plane

The metadata plane is complete; `position`, `area`, `locations`, `instances` and `cube` are not implemented (§5.1a).
Equivalent point/area extraction exists today under the Analysis API, which raises the real question: should the EDR
query endpoints be implemented natively, or should they be a thin OGC-conformant façade over the analysis services —
and is CoverageJSON output worth the dependency?

### 11.3 Derivation Backpressure

Trigger mode is settled (`event | scheduled | manual`, per product). What is not settled is what happens under load:
a bulk backfill can enqueue a very large number of per-unit compute tasks at once. The dedicated `georiva-processing`
queue stops that starving ingestion, but says nothing about ordering, coalescing, or fairness *within* derivation when
several products are triggered by the same arriving input.

### 11.4 Analysis Library Integration Depth

How deeply should GeoRiva integrate with external analysis libraries? Should the system provide thin wrappers that make
it easy to call libraries like Xclim or Verde from within plugins, or should plugins be fully responsible for managing
their own dependencies? This becomes concrete as soon as the planned index recipes (SPI, SPEI, CDD, R95p) need Xclim.

### 11.5 Zarr Beyond the Variable Level

A Collection may keep a time-chunked Timeseries store (§7.4, ADR 0058), and a read never waits on it. Catalog-level
aggregation, and Zarr laid out for external sharing or heavy Dask workloads, are not built. Open: is the demand real
enough to justify the maintenance surface?

### 11.6 Cross-Feed Derivation Inputs

A derived product's inputs resolve within its own feed — every collection reference is a feed-local key
([ADR-0010](../adr/0010-pinned-collection-bindings-for-derived-products.md)). Combining collections from *different*
feeds (say, satellite rainfall with a reanalysis temperature) is deliberately deferred. Open: what should the
namespace look like, and who owns a product whose inputs span two feeds?

### Decided — see the ADRs

Questions this document used to carry, and where their answers now live:

| Question                          | Decision                                                                        | Record |
|-----------------------------------|---------------------------------------------------------------------------------|--------|
| Titiler: encoded or styled tiles? | Both. Styled via admin-configured ramps; encoded textures derived on demand.     | [0021](../adr/0021-on-demand-encoded-textures.md), [0022](../adr/0022-two-layer-styling-ramps-and-variable-styles.md), [0023](../adr/0023-style-multiplicity-on-the-machine-plane.md) |
| At what level is Zarr generated?  | A time-chunked Timeseries store per **Collection**, only where an admin turns it on. | [0058](../adr/0058-timeseries-are-read-directly-by-default-a-collection-may-keep-a-time-chunked-store.md) |
| How are plugins distributed?      | Standalone PEP 621 packages: build-time, runtime, or editable local dev.          | [installation.md](../plugins/installation.md) |
| Where does raw-but-unserved data live? | A **Staging** tier, source-grained, mirroring STAC, one item per raw file.   | [0004](../adr/0004-staging-tier-and-abstract-stac-models.md) |
| Who orchestrates derivation?      | A generic engine owns the run loop; recipes only declare.                        | [0005](../adr/0005-generic-derivation-engine.md) |
| How is a derived product configured and triggered? | Declared blueprints, saved per feed, bound to collections by FK at enable time. | [0008](../adr/0008-configurable-derivation-products.md), [0009](../adr/0009-derived-product-chain-and-lifecycle.md), [0010](../adr/0010-pinned-collection-bindings-for-derived-products.md) |
| Should the STAC API be public? Are catalogs access-controlled? | Three visibility tiers per collection; org membership, or a download grant, decides `private`. | [0014](../adr/0014-private-tier-and-per-user-api-keys.md), [0057](../adr/0057-downloads-can-be-restricted-to-grantees-without-hiding-the-data.md) |
| How does data that stays upstream get in? | A harvest indexes it as rows whose assets point upstream; a store is read in place. | [0042](../adr/0042-remote-collections-are-harvested-and-the-mirror-governs-only-what-it-created.md), [0044](../adr/0044-an-upstream-store-is-harvested-step-by-step-and-titiler-reads-the-store.md) |
| How do people send files without a plugin? | Push feeds: named senders, deliveries, quarantine for the rest.                  | [0034](../adr/0034-push-feeds-replace-manual-upload.md) |
| How is multi-tenancy enforced?    | One row-level choke point; every model declares its owning organisation.          | [0011](../adr/0011-row-level-tenancy-choke-point.md) |
| How do tile servers learn who is asking? | They don't — nginx authorizes via `auth_request` before proxying.           | [0015](../adr/0015-nginx-auth-request-gateway-for-tiles.md) |
| Should encoded PNGs be stored?    | No — derived per request against the variable's current range.                    | [0021](../adr/0021-on-demand-encoded-textures.md) |

---

## 12. Next Steps

Remaining work, roughly in the order it blocks other things:

1. **EDR data-retrieval plane** — implement the query endpoints, or decide they are a façade over the Analysis API
   (§11.2).
2. **Read-side analysis plugin contract** — formalize the base contract so a third module needs no core changes
   (§11.1).
3. **Index recipes** — SPI, SPEI, CDD, R95p and friends, which forces the Xclim integration question (§11.4).
4. **Derivation backpressure** — ordering and coalescing under bulk backfill (§11.3).

Beyond that, three capability areas are designed-for but unbuilt, and appear dashed on Figure 1: ML/forecast
post-processing, impact-based analysis, and threshold alerting with CAP/MQTT delivery. Each is a recipe family or a new
app rather than a change to the engine — which is the point of §6.2's split between the generic run loop and
declarative plugins.

---

> **How to Contribute:** This is a living document. If you have questions, suggestions, or disagreements with any aspect
> of the design, please open an issue or start a discussion. The best architectures emerge from collaborative
> refinement.
