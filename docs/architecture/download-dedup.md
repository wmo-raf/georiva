# Download Deduplication & Multi-Collection DataFeed Architecture

|             |            |
|-------------|------------|
| **Status**  | Current    |
| **Version** | 1.2        |
| **Date**    | 2026-12-24 |

Version 1.1 rewrote sections 1–3 against the code as it stands: `FileIngestion`, `FetchRun` /
`FetchedFile`, `run_data_feed_loader`, the sources bucket and org-first keys. The idea is unchanged.
Version 1.2: a sibling's file is copied only when it was fetched by a request for the same content (#1076).

---

## Table of Contents

- [1. Overview](#1-overview)
- [2. A Feed and Its Collections](#2-a-feed-and-its-collections)
- [3. Download Deduplication](#3-download-deduplication)
    - [3.1 Tier 1 — Same-Collection Existence Check](#31-tier-1--same-collection-existence-check)
    - [3.2 Tier 2 — Cross-Collection Copy](#32-tier-2--cross-collection-copy)
    - [3.3 Storage Path Convention](#33-storage-path-convention)
- [4. Mental Model: How to Organize Plugin Collections](#4-mental-model-how-to-organize-plugin-collections)
    - [4.1 Collections by Level](#41-collections-by-level--same-file-dedup-applies)
    - [4.2 Collections by Period](#42-collections-by-period--different-files-dedup-does-not-apply-cross-collection)
    - [4.3 Decision Guide](#43-decision-guide)

---

## 1. Overview

A `DataFeed` links to **one or more** `Collection` objects. When the feed runs it processes each
due collection in turn, building a `Loader` for each one.

There are two reasons to attach multiple Collections to one DataFeed:

1. **Organization** — different Collections expose data at different temporal resolutions or
   variable groups through the STAC API. Even when the underlying files are completely different,
   grouping them under one DataFeed keeps scheduling and configuration in one place.

2. **Deduplication** — when multiple Collections need the **same raw file**, the second collection
   copies from the first instead of re-downloading. This is the cross-collection dedup path.

It only triggers when two Collections request a file with the **same name** and the **same content**
([3.2](#32-tier-2--cross-collection-copy)). When files have different names (different URLs, different periods), each
Collection downloads its own files independently — Tier 1 dedup still prevents re-downloads on
repeated runs within the same collection, but no cross-collection copy occurs.

```
ECMWF AIFS — one GRIB2 per forecast step, all variables inside:

DataFeed ──── Collection: ecmwf-surface
         └─── Collection: ecmwf-pressure-levels

Both collections request the same file for each step:
  aifs_20260128060000_12h_oper_fc.grib2

Run order (sequential):
  1. ecmwf-surface loader runs → downloads the GRIB2, stores it; its FileIngestion → PENDING
  2. ecmwf-pressure-levels loader runs → _find_existing_catalog_path() finds the file
     → issues a server-side MinIO copy instead of a second HTTP download
```

---

## 2. A Feed and Its Collections

`DataFeed` (`sources/models.py`) is a polymorphic base model. Plugin-specific subclasses (e.g.
`CHIRPSDataFeed`, `ECMWFAIFSDataFeed`) extend it with source-specific configuration.

A feed reaches its collections through `collection_links` — `DataFeedCollectionLink` rows, each
carrying that collection's own configuration, cadence (`interval_minutes`) and `last_run_at`.
There is no direct many-to-many field.

The scheduled task `run_data_feed_loader` (`sources/tasks.py`) runs the first link that `is_due()`
and hands the rest to `continue_data_feed_tick`, one collection per task (ADR 0068); `DataFeed.run_now(async_run=False)` runs one
collection or all of them inline, in one loop, whether due or not. Each collection's run is its own `FetchRun`, with one `FetchedFile`
per planned request, so per-collection progress is tracked independently even when collections
share a feed. An operator's "Run now" is a `LoaderJob`.

Collections still run one after another, so by the time Collection B runs, Collection A has
stored its files. But extraction now runs between them (ADR 0068, #1036): a file A stored and
that has since been ingested is gone from the sources bucket, and B downloads it again. The
cross-collection copy holds only while A's copy is still waiting to be ingested.

---

## 3. Download Deduplication

Dedup is implemented in `Loader` (`sources/loader.py`). During a run, each planned `FileRequest`
passes through two checks before a download is attempted. Both look in the **sources
bucket** (`Loader._bucket`).

### 3.1 Tier 1 — Same-Collection Existence Check

`Loader._already_exists()` asks whether the sources bucket already holds the file at the path
expected for *this* collection. If it does, the request is skipped (`files_skipped`, its
`FetchedFile` marked skipped, no I/O). This handles re-runs and idempotent scheduling.

A file whose ingestion failed for good stays in the bucket. It does not count as held for ever: a download may have
been cut short, or the provider may have corrected it. Its source is asked for it again a day after it failed, and then
each time after as long as it has been failing (1, 2, 4, 8 days and so on), so a file that never gets better costs a
handful of downloads. Each copy is ingested with all its attempts. A file with attempts left, or one an operator
cancelled, is not downloaded again (`FileIngestion.may_be_fetched_again`).

A file already ingested is no longer in the bucket, so a source that plans it again has it downloaded again. What was
downloaded is then compared with what was ingested: a changed file is ingested, an unchanged one is deleted
(`ingestion/rewrites.py`; [A file that comes again](../plugins/storage.md#a-file-that-comes-again)). The one
exception is a run's retry: it leaves out what a later run of the collection has fetched since, by that run's
`FetchedFile` rows (`FetchRun.retry_plan`). The Loader asks
before it marks the file stored, so a model run published again is not closed on its old files as the fetch ends.

### 3.2 Tier 2 — Cross-Collection Copy

If the file is not in the current collection, `Loader._find_existing_catalog_path()` checks
whether a **sibling collection** — another collection of the same feed — already has it. Two
strategies are tried in order:

1. **A `FileIngestion` query (fast, no storage I/O).** It looks for a row in the sources
   bucket, under the catalog's `{org}/{catalog}/` prefix, whose path ends in the filename and is
   not under this collection, with status `PENDING` or `PROCESSING`. `COMPLETED` is excluded
   because `SourceFileManager.settle()` deletes a source file once it has ingested; a completed
   row names a path that no longer exists.
2. **A direct existence check (fallback).** For each other link in `collection_links`, it asks
   the sources bucket for `{org}/{catalog}/{sibling}/{filename}`. This catches a file that is in
   storage with no `FileIngestion` row: a dropped event, or a consumer restart. A sibling's copy whose
   ingestion failed for good is left alone, and the file is downloaded.

A file of the same name is not yet a match: a source may choose a file's content per collection. ECMWF
IFS names a step's file the same for every collection and fetches only the GRIB messages each one
needs. So the Loader compares the request that last fetched the sibling's file (`request_payload` on its
`FetchedFile`) with its own, and goes on to the next sibling when they ask for different content:

- **The fetch strategy fetches a file whole** (it declares `whole_file_param`, as `HTTPFetchStrategy` does with
  `url` and `FTPFetchStrategy` with `remote_path`) and the source has no `post_process_fetched_file` of its own: the
  two must name the same address. Which variables each collection reads of the file does not matter (ECMWF AIFS).
- **Otherwise** the two requests must be equal in every part.

A file with no such record (put there by hand, or its run deleted), or whose last fetch did not end as stored,
is of unknown content and is downloaded.

When a match is found, the Loader issues a server-side copy in the sources bucket instead of an HTTP
fetch, and the request's `FetchedFile` is marked stored with zero bytes transferred. If the copy
fails, the request joins the normal fetch queue.

### 3.3 Storage Path Convention

`Loader._get_storage_path()` builds the key:

```
{org}/{catalog}/{collection}/{filename}
```

The first two segments are `catalog.storage_prefix`; the org segment comes from the catalog's
organisation, never from the plugin or the remote server.

Filename follows `build_filename()` (`core/storage/filename.py`):

| Has `reference_time`? | Filename pattern                       | Example                            |
|-----------------------|----------------------------------------|------------------------------------|
| Yes (forecast)        | `GR--{YYYYMMDDTHHMM}--{original_name}` | `GR--20250115T0600--gfs_025.grib2` |
| No (observation)      | `{original_name}` (unchanged)          | `chirps-v2.0.2025.01.01.tif`       |

Sibling collections with the same original filename (and the same `reference_time`, if any) are the
candidates for a cross-collection copy; their requests then decide.

The full run loop — plan, triage, fetch, store, settle — is drawn in
[`runtime-flow.md`](runtime-flow.md), Phase 2.

---

## 4. Mental Model: How to Organize Plugin Collections

A plugin's `generate_requests_for_collection()` is called once per linked Collection. The
Collection passed in acts as a **filter/selector**: the plugin inspects the collection's slug,
name, or extra metadata to decide which files to request for that collection.

There are two distinct reasons to split a source into multiple Collections, and they behave
differently with respect to deduplication.

### 4.1 Collections by Level — same file, dedup applies

**The situation:** A single source file contains data for multiple variable groups. You want
separate Collections in the catalog so API consumers can discover them independently (surface
parameters vs pressure-level parameters), but both Collections need the **same raw file** for
each timestep.

**ECMWF AIFS** is the canonical example. The source publishes one GRIB2 per forecast step:

```
aifs_20260128060000_12h_oper_fc.grib2  ← one file, all variables inside
```

That single file contains both surface fields (2m temperature, 10m wind, MSLP, precipitation,
surface pressure) and pressure-level fields (T, U, V, Z, Q at 9 pressure levels). You expose
them as two separate Collections so they have distinct STAC endpoints and can be styled,
visualized, and managed independently:

```
Catalog: ecmwf-aifs
├── Collection: ecmwf-aifs-surface
│   ├── Variable: temperature_2m
│   ├── Variable: wind_speed_10m
│   ├── Variable: mean_sea_level_pressure
│   └── Variable: total_precipitation
└── Collection: ecmwf-aifs-pressure-levels
    ├── Variable: temperature_500hpa  (source: t, isobaricInhPa=500)
    ├── Variable: temperature_850hpa  (source: t, isobaricInhPa=850)
    ├── Variable: wind_u_850hpa
    └── Variable: geopotential_500hpa
```

Both Collections generate a `FileRequest` with the same filename for each step. The format
plugin (`BaseFormatPlugin.extract_variable()`) selects the right layer from the GRIB2 using the
`vertical_dimension` / `vertical_value` of each Variable's source block.

**How dedup works here:**

```
Step 1: ecmwf-aifs-surface loader runs
  → requests aifs_20260128060000_12h_oper_fc.grib2
  → not in MinIO yet → downloads (HTTP fetch, ~hundreds of MB)
  → stores at: {org}/ecmwf-aifs/ecmwf-aifs-surface/GR--20260128T0600--aifs_...12h_oper_fc.grib2
  → minio-consumer fires → FileIngestion row: PENDING

Step 2: ecmwf-aifs-pressure-levels loader runs
  → requests the same filename
  → Tier 1: not at its own path → miss
  → Tier 2: _find_existing_catalog_path() finds the PENDING FileIngestion from step 1,
            fetched whole from the same URL
  → the sources bucket's copy(src, dst)  ← server-side copy, no re-download
```

The file is downloaded once per forecast step, however many Collections need it, while the first copy is still
waiting to be ingested.

**ECMWF IFS** splits its collections the same way but fetches a selection of each step's messages per
collection, so its files differ under one name and each collection fetches its own.

### 4.2 Collections by Period — different files, dedup does not apply cross-collection

**The situation:** The same physical parameter is published at different temporal resolutions.
Each resolution has its own files at its own URLs. File names differ, so the cross-collection
copy path never triggers — but you still want separate Collections for catalog organization.

**CHIRPS** is the canonical example. CHIRPS publishes two products independently:

```
chirps-v2.0.2025.01.tif          ← monthly accumulation, one file per month
chirps-v2.0.2025.01.01.tif       ← pentadal accumulation, one file per 5-day period
```

These are different files. Organizing them into separate Collections is purely for catalog
clarity — monthly precipitation and pentadal precipitation are different things for a forecast
service consumer and deserve different STAC Collection identifiers, different temporal extents,
and different variable metadata.

```
Catalog: chirps
├── Collection: chirps-monthly    ←── DataFeed config: period = "monthly"
│   └── Variable: precipitation   (monthly accumulation)
└── Collection: chirps-pentadal   ←── DataFeed config: period = "pentadal"
    └── Variable: precipitation   (5-day accumulation)
```

**How dedup works here:**

- Cross-collection: does not apply. The filenames are different, so `_find_existing_catalog_path()`
  never finds a match across collections.
- Tier 1 (same-collection): still applies. On the next scheduled run, if `chirps-v2.0.2025.01.tif`
  is already stored under `{org}/chirps/chirps-monthly/`, the loader skips it. Re-runs are idempotent.

The reason to link both period collections to **one DataFeed** (rather than two separate feeds)
is operational: one schedule, one configuration form in the admin, one set of credentials, and
one job to monitor per run.

### 4.3 Decision Guide

**First question: do multiple Collections need the same file?**

```
Same file (name and content) across collections?
    │
    ├── Yes → "by level" / "by variable group" pattern
    │           Cross-collection copy dedup applies.
    │           One download per file, regardless of how many Collections consume it.
    │           Example: ECMWF AIFS surface + pressure levels
    │
    └── No  → "by period" / "by product" pattern
                No cross-collection dedup. Each Collection downloads its own files.
                Tier 1 dedup still prevents re-downloads within the same collection.
                Reason to share a DataFeed: operational convenience, not bandwidth savings.
                Example: CHIRPS monthly + pentadal
```

**Second question: why separate into Collections at all?**

| Reason | Example |
|--------|---------|
| Different variable groups that consumers discover separately | ECMWF surface vs pressure levels |
| Different temporal resolution — different meaning, different cadence | CHIRPS monthly vs pentadal |
| Different spatial grid or coverage | 0.25° vs 1.0° output |
| Different processing stage (L1C vs L2A) | Sentinel-2 reflectance levels |

**Practical rules:**

| Situation | Cross-collection dedup? | Collections |
|-----------|------------------------|-------------|
| Multiple variable groups, one file per step | Yes — copy | One per variable group |
| Same parameter, different temporal resolution | No — different filenames | One per period |
| Same parameter, different spatial grid | No — different filenames | One per grid |
| Different processing levels, different files | No — different filenames | One per level |
| All parameters together, one file per timestep | N/A | Single collection |

When a new plugin needs multiple Collections, link them all to **one** DataFeed. Sequential
processing guarantees the copy path works without coordination: the earlier collection always
runs first and stores its file before the later collection begins its check.
