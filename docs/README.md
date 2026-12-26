# GeoRiva Documentation

Geospatial Raster Ingestion, Visualization & Analysis. This index ties the documentation together and suggests a
reading order. If you're new, start at the top and work down.

## Start here

1. **[Architecture Design Document](architecture/README.md)** — the system-level picture: the layers, the two data
   tiers, how data flows from ingestion through a STAC-aligned core out to derivation, serving and analysis, the
   multi-tenancy model, the service inventory, and the design decisions (and open questions) behind them. Every other
   doc is a zoom-in on one part of this one.
2. **[Data Model Guide](georiva-data-model-guide.md)** — how to organize real data into Catalogs, Collections, and
   Variables, with a decision flowchart. Read this before configuring a new data source.

## Ingestion & storage

3. **[Storage](plugins/storage.md)** — the multi-bucket MinIO layout, org-first keys and filename conventions, the
   event-driven pipeline (MinIO → Redis list → `minio-consumer` → Celery), the `FileIngestion` state machine and
   crash recovery, and the storage APIs.
4. **[Runtime Flow — from schedule to served layer](architecture/runtime-flow.md)** — the end-to-end trace of one
   run: scheduling, acquisition (`Loader.run()`), the handoff, publishing, the derivations an arrival triggers,
   and crash recovery. The best single answer to "what actually happens when a feed fires?".
5. **[Download Deduplication & Multi-Collection Feeds](architecture/download-dedup.md)** — how a single source plugin
   feeds multiple collections without re-downloading, and how to organize plugin collections.

## Plugins & extension points

6. **[Format Plugin System](format-plugins.md)** — the `BaseFormatPlugin` contract for reading GRIB / NetCDF / GeoTIFF,
   the lazy-first data model (`open_variable` → `VariableInfo`), and a step-by-step guide to writing a new format
   plugin.
7. **[Writing a Source Plugin](plugins/writing-a-source-plugin.md)** — the author's guide: package layout, the
   `DataFeed` and `BaseDataSource` hooks, collection and variable definitions, and what the Loader does for you.
8. **[Source Plugin Contract & Setup Wizard](architecture/plugin-parameter-contract.md)** — the as-built
   `CollectionDefinition` / `get_collection_definitions()` contract, and the wizard that turns it into a provisioned
   Catalog/Collection/Variable hierarchy. (Supersedes the v0.1 `describe_parameters()` RFC.)
9. **[Derived Products](plugins/derived-products.md)** — what a plugin may offer the derived products users make
   (ADR 0066): product templates, in a `product_templates` module, and processes a workflow calls, in a `processes`
   module. A product is a user's openEO workflow over published data; there are no recipes.
10. **[Recording Domain Events from a Plugin](plugins/domain-events.md)** — the supported extension point for the
    traceability record: defining an event type, installing the append-only trigger, `record()`, continuing a chain
    from a Domain signal, and why a plugin that adopts events moves its tasks onto the task base classes. Decision
    recorded in [ADR-0030](adr/0030-domain-events-beside-run-rows.md).
11. **[Plugin Installation](plugins/installation.md)** — installing plugins on a server running the published images,
    baking them into your own image, and developing them locally; the `api_urls` and `web_app` route conventions.
    Beside it, **[What a plugin may rely on](plugins/what-a-plugin-may-rely-on.md)** — the parts of core that are
    supported, those that are not, and what to do when a core change turns a plugin's check red.

## Operating & validation

12. **[Sending to a push feed](push-feed-senders.md)** — setting up a machine sender with `georiva_push.py`: single
    sends, the cron folder mode (settle window, markers, retention, locking) and the three push scenarios (HPC
    sends directly, HPC copies to a middle server, files already on a middle server).
13. **[WMTS legacy-client validation runbook](wmts-legacy-client-validation.md)** — a runbook for one validation
    session, not a description of the service: checking the org-wide WMTS service against QGIS and a real legacy KVP
    client (the two paste-able URLs, API-key setup for private layers, dimension defaults, exception rendering, and the
    two known risks). Run when the WMTS surface changes or before an NMHS rollout.
    Beside it, **[Opening a restricted file in QGIS](restricted-files-qgis-validation.md)** — the check a person does
    in real QGIS that an API key opens a restricted file, as a header and in the address.

    After an upgrade to the release holding #1074, **[After the ingestion corrections](upgrade-ingestion-corrections.md)**:
    what behaves differently, which stored data may be wrong, how to find it and how to repair it.
    With harvest feeds, also **[After the harvest corrections](upgrade-harvest-corrections.md)** (#1077).

    After an upgrade to the release holding #1081, if any collection is on Full Zarr:
    **[After the timeseries store corrections](upgrade-timeseries-store-corrections.md)**.

    After an upgrade to the release holding #1082,
    **[After the statistics and STAC corrections](upgrade-statistics-and-stac-corrections.md)**: which area statistics are
    missing and how to compute them, and what clients of the APIs will notice.

    After an upgrade to the release holding #1083,
    **[After the access and address corrections](upgrade-access-and-address-corrections.md)**: hostnames, accounts and
    memberships stored wrongly, how to find them and how to repair them.

    After an upgrade to the release holding #1084, with harvest feeds:
    **[After the public page corrections](upgrade-public-page-corrections.md)**: areas stored past the poles, how to find
    them and how to repair them.

    With harvest feeds, before upgrading to the release holding #817:
    **[After harvested collections follow their forecast settings](upgrade-harvested-retention.md)**.

## Contributing

14. **[Contributing Guide](contributing.md)** — dev environment, running the stack and tests, branching model, and code
    conventions.

## Architecture Decision Records

Every architectural decision, with the context that forced it and the alternatives rejected. The documents above
describe *what* the system does; these say *why*, and they are authoritative when the two disagree. Grouped by theme, in
number order within each:

**Data tiers, derivation & lineage**

| ADR | Decision |
|-----|----------|
| [0004](adr/0004-staging-tier-and-abstract-stac-models.md) | Staging Tier and Abstract STAC Models |
| [0005](adr/0005-generic-derivation-engine.md) | Generic Derivation Engine |
| [0007](adr/0007-chirps-rolling-anomaly-product-structure.md) | CHIRPS rolling anomaly product structure |
| [0008](adr/0008-configurable-derivation-products.md) | Configurable, trackable derivation products |
| [0009](adr/0009-derived-product-chain-and-lifecycle.md) | Derived-product chain, gates, and lifecycle |
| [0010](adr/0010-pinned-collection-bindings-for-derived-products.md) | Pinned collection bindings for derived products |
| [0024](adr/0024-remove-the-json-metadata-sidecar.md) | Remove the JSON metadata sidecar |
| [0027](adr/0027-shared-build-discipline-without-a-writer-abstraction.md) | Shared build discipline, without a writer abstraction |
| [0032](adr/0032-published-asset-objects-follow-their-rows-out-on-commit.md) | Published asset objects follow their rows out on commit |
| [0041](adr/0041-derived-items-follow-their-inputs-out.md) | Derived items follow their inputs out |
| [0047](adr/0047-item-is-a-plain-table-only-zonal-stats-is-a-hypertable.md) | Item is a plain table; only zonal stats is a hypertable |
| [0053](adr/0053-an-admin-deletes-items-so-their-origin-can-bring-them-back.md) | An admin deletes items so their origin can bring them back |
| [0054](adr/0054-a-build-that-cannot-run-is-blocked-not-failed.md) | A build that cannot run is blocked, not failed |
| [0055](adr/0055-a-build-attempt-is-recorded-from-its-start.md) | A build attempt is recorded from its start |

**Multi-tenancy & access**

| ADR | Decision |
|-----|----------|
| [0011](adr/0011-row-level-tenancy-choke-point.md) | Row-level tenancy through one choke point |
| [0012](adr/0012-self-contained-per-org-api-roots.md) | Self-contained per-org API roots, addressed by host |
| [0013](adr/0013-org-in-the-path-on-the-machine-plane.md) | The organisation travels in the path on the machine plane |
| [0014](adr/0014-private-tier-and-per-user-api-keys.md) | A private visibility tier, and keys that carry identity but not tenancy |
| [0015](adr/0015-nginx-auth-request-gateway-for-tiles.md) | The tile servers are gated at the proxy, not taught who is asking |
| [0016](adr/0016-per-org-page-trees-in-the-admin.md) | Per-org page trees in the Wagtail admin |
| [0017](adr/0017-org-hopper-in-the-admin-sidebar.md) | The org-hopper in the admin sidebar |
| [0018](adr/0018-aggregates-are-scoped-like-rows.md) | Aggregates are scoped like rows |
| [0045](adr/0045-an-edr-collection-id-is-catalog-dot-collection.md) | An EDR collection id is `{catalog}.{collection}` |
| [0057](adr/0057-downloads-can-be-restricted-to-grantees-without-hiding-the-data.md) | Downloads can be restricted to grantees without hiding the data |
| [0072](adr/0072-a-stac-collection-id-names-its-catalog.md) | A STAC Collection id is `{catalog}/{collection}/{variable}` |

**Serving, styling & values**

| ADR | Decision |
|-----|----------|
| [0021](adr/0021-on-demand-encoded-textures.md) | Encoded textures are derived on demand, never stored |
| [0022](adr/0022-two-layer-styling-ramps-and-variable-styles.md) | Styling is two layers: value-free color ramps, per-variable style snapshots |
| [0023](adr/0023-style-multiplicity-on-the-machine-plane.md) | Multiple styles per variable, selected by query param on the machine plane |
| [0029](adr/0029-one-opt-in-proxy-cache-for-api.md) | One opt-in proxy cache for `/api/` |
| [0038](adr/0038-clipping-can-be-cosmetic.md) | Clipping can be cosmetic: masking moves to the map |
| [0046](adr/0046-values-are-stored-as-produced-and-converted-when-read.md) | Values are stored as produced and converted when read |
| [0049](adr/0049-a-variables-scale-type-is-its-encoding-curve.md) | A Variable's scale type is its encoding curve |
| [0050](adr/0050-magics-is-an-additional-style-template-source.md) | Magics is an additional Style template source |
| [0051](adr/0051-a-variable-declares-its-time-statistic-a-non-instant-field-has-no-step-0.md) | A Variable declares its time statistic; a non-instant field has no step 0 |
| [0058](adr/0058-timeseries-are-read-directly-by-default-a-collection-may-keep-a-time-chunked-store.md) | Timeseries are read directly by default; a Collection may keep a time-chunked store |
| [0065](adr/0065-area-statistics-are-computed-when-viewed-unless-a-collection-asks-for-them-ahead.md) | Area statistics are computed when viewed, unless a Collection asks for them ahead |

**Harvest & upstream stores**

| ADR | Decision |
|-----|----------|
| [0042](adr/0042-remote-collections-are-harvested-and-the-mirror-governs-only-what-it-created.md) | Remote collections are harvested, and the mirror governs only what it created |
| [0043](adr/0043-the-read-plane-reads-an-assets-bytes-wherever-its-href-points.md) | The read plane reads an asset's bytes wherever its href points |
| [0044](adr/0044-an-upstream-store-is-harvested-step-by-step-and-titiler-reads-the-store.md) | An upstream store is harvested step by step, and Titiler reads the store |
| [0048](adr/0048-a-store-collections-vector-variable-is-computed-from-its-u-and-v-when-read.md) | A store collection's vector Variable is computed from its u and v when read |
| [0052](adr/0052-stac-says-what-exists-a-store-says-how-it-is-laid-out.md) | STAC says what exists; a store says how it is laid out |

**Acquisition, tracking & operations**

| ADR | Decision |
|-----|----------|
| [0001](adr/0001-sse-for-ingestion-activity-feed.md) | SSE for the Ingestion Activity Feed |
| [0002](adr/0002-pipeline-tracking-model.md) | Pipeline Tracking Model — DataArrival, FileIngestion, Item |
| [0003](adr/0003-acquisition-model-fetchrun-uploadsession.md) | Acquisition Model — FetchRun, FetchedFile, UploadSession, UploadedFile |
| [0019](adr/0019-retire-the-monitoring-menu-and-acquisition-feed.md) | Retire the Monitoring menu and the org-wide Acquisition Feed |
| [0020](adr/0020-not-ready-runs-are-resurrected.md) | Not-ready runs are resurrected |
| [0025](adr/0025-the-ingestion-queue-admits-only-fetch-and-extraction.md) | The ingestion queue admits only fetch and extraction |
| [0026](adr/0026-a-model-run-is-a-first-class-ingestion-record.md) | A model run is a first-class ingestion record |
| [0030](adr/0030-domain-events-beside-run-rows.md) | Domain events beside run rows |
| [0031](adr/0031-fetch-runs-stop-on-source-failures-and-retry-their-own-plan.md) | Fetch runs stop on source failures and retry their own plan |
| [0033](adr/0033-dashboard-failures-roll-up-by-failure-group.md) | Dashboard failures roll up by failure group, keyed at record time — *superseded by 0064* |
| [0034](adr/0034-push-feeds-replace-manual-upload.md) | Push feeds replace Manual Upload |
| [0037](adr/0037-bookkeeping-has-its-own-queue-and-worker.md) | Bookkeeping has its own queue and worker |
| [0056](adr/0056-a-forecast-push-states-its-run-or-is-refused.md) | A forecast push states its run or is refused |
| [0062](adr/0062-a-run-that-does-not-close-says-why.md) | A run that does not close says why |
| [0064](adr/0064-the-home-page-says-how-feeds-are-doing-now.md) | The home page says how feeds are doing now |

**Plugins & apps**

| ADR | Decision |
|-----|----------|
| [0028](adr/0028-plugins-contribute-routes-under-api.md) | Plugins contribute routes under `/api/` |
| [0035](adr/0035-source-plugins-install-once-into-a-shared-volume.md) | Source plugins install once into a volume every service shares |
| [0036](adr/0036-apps-live-beside-georiva-not-in-it.md) | Apps live beside GeoRiva, not in it |
| [0039](adr/0039-plugins-contribute-page-routes-under-a-reserved-prefix.md) | Plugins contribute page routes under a reserved prefix |
| [0040](adr/0040-plugin-updates-restart-what-loads-them.md) | Plugin updates restart what loads them |
| [0063](adr/0063-an-app-says-which-variables-it-shows-and-where.md) | An app says which Variables it shows, and where |
| [0069](adr/0069-known-plugins-are-tested-against-core-and-do-not-block-it.md) | Known plugins are tested against core, and do not block it |

**The admin surface**

| ADR | Decision |
|-----|----------|
| [0059](adr/0059-catalog-objects-are-created-by-a-wizard-and-changed-one-settings-tab-at-a-time.md) | Catalog objects are created by a wizard and changed one settings tab at a time |
| [0060](adr/0060-a-feeds-page-is-one-shell-whatever-its-kind.md) | A feed's page is one shell, whatever its kind |
| [0061](adr/0061-a-feed-is-where-you-change-what-you-set-up-through-it.md) | A feed is where you change what you set up through it |

There is no ADR 0006.

## Cross-cutting patterns (for maintainers)

For registry/plugin/service/locking/Celery conventions with file and symbol references across the codebase, see
[`.claude/docs/architectural_patterns.md`](../.claude/docs/architectural_patterns.md). The top-level
[`CLAUDE.md`](../CLAUDE.md) is the quick orientation map (tech stack, project structure, key conventions).

## The ingestion path, concretely

The layer picture lives in [Figure 1](architecture/README.md#2-system-architecture-overview). This block is the other
thing — the named services, buckets, queues and Redis keys you can actually grep for.

```
Source plugin (sources/)              Push feed (georiva-incoming)
        │  the Loader saves the file to       │  a sender's PUT / a person's UploadSession;
        ▼  georiva-sources                    ▼  anything else goes to quarantine
        └──────────────► MinIO s3:ObjectCreated:* ──► Redis list (georiva:minio:events)
                                                            │
                                                 georiva-minio-consumer
                                                            │  registers FileIngestion,
                                                            ▼  enqueues Celery task
                                          IngestionService.process_file()  ── formats/ plugins
                                             on georiva-ingestion             read GRIB/NetCDF/GeoTIFF
                                                            │
                                        extract → clip → write COG (values stay in the source unit)
                                                            ▼
                                              ▼
                                   Published (core/) Collection→Item→Asset, served
                                              │  items_published (ingestion.domain_signals)
                                              ▼
                                   processing/products/ on_published(collection, items)
                                              │  the live products reading that collection
                                              ▼
                                   processing/engine.py run(product, selector)
                                   on georiva-processing, writes DerivationLinks, publishes its outputs
```

Every file is published as it arrives, raw data included; a derived product reads its inputs from Published. There is
no staging tier (ADR 0066 §8).

A third way in is not on this diagram: a **harvest feed** (`harvest/`) indexes an upstream STAC catalog or store as
Items whose assets point upstream. It runs on `georiva-default` and creates no `FetchedFile` or `FileIngestion` rows
(ADR 0042, ADR 0044). Per-asset bookkeeping — zonal statistics, a Timeseries store's update — runs afterwards on
`georiva-bookkeeping` (ADR 0037).

Every path above is org-first — `{org}/{catalog}/{collection}/{variable}/{YYYY}/{MM}/{DD}/` — and every row is scoped
through `organisations/ownership.py`.

- **Ingestion & storage** is covered by docs 3–5.
- **The core data model** is doc 2; the end-to-end trace is doc 4.
- **Derivation** (the lower half of the diagram) is doc 9, and Architecture §6.
- **Serving & analysis** is the Architecture Design Document, §5 and §7.
