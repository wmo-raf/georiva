# GeoRiva Storage

> Reference for plugin developers and contributors: the buckets, the keys that name objects in them, and what
> happens to a raw file between landing in a bucket and being served.
>
> **See also:** the [Architecture Design Document](../architecture/README.md) for the system-level view, and
> [Writing a source plugin](./writing-a-source-plugin.md) for what a plugin author actually writes. A source plugin
> never writes to storage itself: it describes files to fetch, and the Loader fetches and stores them.

## Overview

GeoRiva keeps its objects in MinIO (S3-compatible), one bucket per lifecycle stage. Ingestion is event-driven: MinIO
publishes bucket notifications to a **Redis list**, a consumer process drains that list, and the work runs on Celery.
There is no HTTP webhook and no MQTT broker.

```
push feed senders, uploads ─→ georiva-incoming ──┐
                                                 ├─→ ingestion ─→ georiva-assets (one COG per variable per timestep)
source plugins (the Loader) ─→ georiva-sources ──┘        │
                                                          └─→ georiva-archive (raw copy, if the catalog asks for it)
```

---

## Buckets

The set is defined by `GEORIVA_BUCKETS` in `config/settings/base.py` and `BucketType` in `core/storage/manager.py`.

| Bucket                 | Holds                                                    | Who writes                                    | Access                                   | Notifies                       |
|------------------------|----------------------------------------------------------|-----------------------------------------------|------------------------------------------|--------------------------------|
| `georiva-incoming`     | Files sent to a push feed, or uploaded by a person       | A push feed's senders; GeoRiva for an upload  | Private                                  | Yes → `georiva:minio:events`   |
| `georiva-sources`      | Files a pull feed fetched, for publishing                | The Loader                                    | Private                                  | Yes → `georiva:minio:events`   |
| `georiva-archive`      | Raw files kept after ingestion                           | Ingestion                                     | Private                                  | No                             |
| `georiva-assets`       | Processed COGs                                           | Ingestion, derivation                         | Public read, except Restricted prefixes  | No                             |
| `georiva-zarr`         | Timeseries stores (ADR 0058)                             | GeoRiva itself                                | Private                                  | No                             |
| `georiva-publications` | Data re-exported in a foreign reader's own format        | Publisher plugins, through `PublicationSink`  | Private                                  | No                             |
| `georiva-quarantine`   | Deliveries refused out of `incoming` (ADR 0034)          | The consumer and the sweep                    | Private; objects expire after 30 days    | No                             |
| `georiva-previews`     | Derived product previews (ADR 0066 §25)                  | The preview task (`processing/previews.py`)   | Private; objects expire after a day      | No                             |

Two buckets carry `s3:ObjectCreated:*` notifications, sharing one Redis list. Every file a pull feed fetches lands in
`sources` and is published as it arrives, whether or not a derived product reads it; there is no staging bucket
([ADR 0066](../adr/0066-products-are-workflows.md) §8).

`georiva-incoming` is not an open drop zone. A file there is ingested only if it was written by one of a push feed's
senders, or by GeoRiva on behalf of a person uploading; anything else is moved to `georiva-quarantine`
([ADR 0034](../adr/0034-push-feeds-replace-manual-upload.md), [Push feed senders](../push-feed-senders.md)).

`georiva-incoming` is versioned (#773). After a full ingestion the source file is deleted by the version that was read,
so a sender's later delivery under the same key (even with identical bytes) is a separate version and stays
untouched. A move to quarantine likewise copies and deletes the one version that was refused, so a corrected file
landing meanwhile stays and is ingested. Other deletes there, such as `.keep` removals, leave a noncurrent version and
a delete marker behind. A lifecycle rule expires noncurrent versions a day after they stop being current, and removes delete
markers once nothing is left behind them; current files never expire. `setup_minio` applies both, and the entrypoint
runs it on every start, so an existing deployment picks them up on its next restart. If versioning cannot be turned
on, or does not read back as `Enabled`, or the lifecycle rule cannot be set, `setup_minio` exits non-zero and the
app container stops, just as it does when MinIO is unreachable (#776). Only the app container runs `setup_minio`; the
workers and consumers wait on it (`WAIT_HOSTS`) when the stack starts, but ones already running carry on. The check
runs at start only: a bucket whose versioning is suspended by hand while the stack runs is noticed, and turned back
on, at the next app start.

---

## Key layout

The first segment of every key, on every bucket, is the owning organisation's slug.

### Raw files (incoming, sources)

```
{org}/{catalog}/{collection}/{filename}
{org}/{catalog}/{filename}                 ← collection omitted
```

```
kenya/weather-models/gfs/GR--20250115T0600--gfs_025.grib2   ← org + catalog + collection
kenya/satellite-imagery/sentinel2_20250115.tif              ← org + catalog only
```

The minimum is three segments, `{org}/{catalog}/{filename}`; anything shorter is refused. When the collection is
missing, ingestion processes the file against **every active collection** of that catalog.

`org` is the owning `Organisation.slug`. Ingestion resolves it to an organisation and then looks the catalog up
**within** it: an unknown org, or a catalog that belongs to another org, fails the file and leaves it in place. There
is no default organisation. Code that builds such a key takes the first two segments from `catalog.storage_prefix`
(`{org}/{catalog}`), never from a remote source or a filename.

### Assets

```
georiva-assets/{org}/{catalog}/{collection}/{variable}/{YYYY}/{MM}/{DD}/{filename}
```

The date parts are the valid time's, in UTC. The filename is the variable's slug and the valid time of day, plus the
run for a forecast:

```
{variable}_{HHMMSS}.tif                          ← no reference time
{variable}_{HHMMSS}__ref{YYYYMMDDTHHMMSS}.tif    ← forecast: the run it belongs to
```

```
georiva-assets/kenya/weather-models/gfs/temperature/2025/01/15/temperature_060000__ref20250115T000000.tif
georiva-assets/kenya/satellite-imagery/ndvi/ndvi/2025/01/15/ndvi_000000.tif
```

Each variable at each timestep is **one** Cloud-Optimized GeoTIFF, holding the values in the Variable's source unit
(nothing is converted on the way in; readers convert, [ADR 0046](../adr/0046-values-are-stored-as-produced-and-converted-when-read.md)).
Nothing else is written beside it: Titiler derives visualization textures from the COG on demand
([ADR 0021](../adr/0021-on-demand-encoded-textures.md)), and the JSON metadata sidecar is gone
([ADR 0024](../adr/0024-remove-the-json-metadata-sidecar.md)).

> **Older prefixes still carry the old files.** Nothing sweeps them away, so prefixes written before ADR 0021/0024 may
> still hold a `.json` sidecar (and a baked `.png`) beside each `.tif`. This is expected — do not "fix" it. The
> orphan-cleanup sweep deliberately never deletes `.json` objects.

### Archive

The archive mirrors the raw key, with the origin bucket type inserted just after the org segment:

```
georiva-archive/{org}/{incoming|sources}/{catalog}/{collection}/{filename}
```

```
georiva-archive/kenya/sources/weather-models/gfs/GR--20250115T0600--gfs_025.grib2
```

### Publication keys

```
georiva-publications/{org}/{publication-slug}/…
```

See [Publications](#publications) below.

---

## Filename convention

A file with no reference time keeps its original name:

```
sentinel2_ndvi_20250115.tif
```

A file that belongs to a model run or analysis cycle carries that reference time in a `GR--` prefix, because it
cannot always be read from the file's contents:

```
GR--{YYYYMMDDTHHMM}--{original_name}.{ext}

GR--20250115T0600--gfs_025.grib2          ← GFS 06Z run
```

- The datetime is always UTC. `build_filename()` rejects a naive datetime and converts an aware one to UTC.
- The format is fixed: `YYYYMMDDTHHMM`, 12 characters, no seconds, no `Z`.
- The original filename follows the second `--`, untouched.
- `GR--` is a namespace: source files often carry dates of their own (`gfs_20250115_12z.grib2`), and a bare date
  prefix would be ambiguous.

A second prefix, `VT--{YYYYMMDDTHHMM}--` (after `GR--` when a name has both), states a GeoTIFF's **valid** time. The
Upload page adds it when a person types a date the filename does not give in the feed's format
(`VT--20250302T0630--scene.tif`). The name is all that admission, the Sweep, a Retry and a Reingest have to go by, so
the typed date holds for each. It is read before the feed's `valid_time_format` and before the format plugin's own
patterns.

These prefixes are for raw files only; an asset's name is the pattern [above](#assets). A source plugin gets the
`GR--` prefix by setting `FileRequest.reference_time` — the Loader builds the filename. A push feed's sender names its
files this way itself, or the feed states where else its run time is found
([ADR 0056](../adr/0056-a-forecast-push-states-its-run-or-is-refused.md)).

---

## From a file landing to its assets

```
1. A file lands in incoming or sources
2. MinIO publishes s3:ObjectCreated:* to the Redis list georiva:minio:events
3. georiva-minio-consumer takes it (BLPOP), checks the key, and for incoming decides whether to admit it
4. The file is registered as a FileIngestion (pending)
5. process_incoming_file is enqueued on georiva-ingestion
6. The worker acquires the file's lock (processing) and IngestionService.process_file() runs:
   a. parse the key → org, catalog, collection, reference time
   b. resolve the organisation, then the catalog within it
   c. resolve the collection(s): the one in the key, or every active collection of the catalog
   d. load the catalog's format plugin; download the file once
   e. for each collection × timestamp: get or create the Item; for each active Variable,
      extract → clip → write one COG → create or update the Asset; widen the Collection's extent
      (deleting Items, or moving one to a smaller area, narrows it again, `core/extent_recalculation.py`)
7. The FileIngestion is marked completed (all of the file is in) or failed
8. Once completed, the raw file is archived and deleted (see below)
```

### Event delivery

`setup_minio` configures MinIO's native Redis notification target (`arn:minio:sqs::primary:redis`, list key
`georiva:minio:events`, overridable with `MINIO_REDIS_KEY`). The `georiva-minio-consumer` service — the
`minio_event_consumer` management command, `ingestion/consumer.py` — blocks on that list. It acts only on events
from `incoming` and `sources`, and does not resolve collections; that is the ingestion service's job.

Once a file's Items are published, ingestion sends `items_published` (`ingestion/domain_signals.py`) after the commit,
and the derived products that read that collection are dispatched for each new Item. A harvest sends it too, for the
Items it indexed or re-synced, and once for each harvested asset made local.

### What happens to the raw file

After a **full success**, the raw file is copied to `georiva-archive` if `Catalog.archive_source_files` is set, and
then deleted from its origin bucket either way — by the version that was read, so a key written again during the run
is kept and ingested next. This happens only once the row says `completed` (`source_unsettled` is true until it is
done), so a worker killed in between leaves a file too many and the sweep finishes the job. If the archive refuses the
copy, the raw file is **not** deleted: the row stays `completed`, its `error` says the source is kept, and the sweep
tries again until the archive takes it.

After a **partial failure** (a timestep, a variable or a whole collection was lost) or a complete one, the file stays
where it is and the sweep retries it whole. Archived copies are themselves removed by the daily `cleanup_archives` task
once their ingestion is older than its `max_age_days`.

### A file that comes again

A key written again after its file was ingested, or failed, is handled by `ingestion/rewrites.py`, whether the Loader,
the notification, the sweep or the end of a running ingestion notices it:

- **After a failure** (partly ingested, out of retries, refused, or failed because its raw file was missing), any new
  write is ingested, with all its attempts, even if its bytes are the same.
- **In `incoming`, after a full success**, a new delivery is ingested whatever it holds: somebody sent it.
- **In `sources`, after a full success**, it is ingested only if its content changed. Otherwise the copy is deleted.
  A source that plans its latest run at every tick therefore costs downloads, not ingestions, and leaves nothing behind.

"Changed" is read from the content, since every write has a version of its own. The same ETag as the one ingested is
the same content. A different ETag proves nothing (a multipart upload's depends on its part size), so then the SHA-256
in `FileIngestion.read_digest` decides. A file ingested before digests were recorded, whose ETag differs, is ingested
once more. To ingest an unchanged file again, after changing its collection's settings, use **Reingest**.

A completed file is also ingested again when its data is gone: none of the assets it wrote is left in its run, at the
times it wrote them at, and forecast retention did not remove them (`FileIngestion.lost_its_data`). Another file having filled the same
items does not matter, and a file that rightly wrote nothing (a running total's step 0) has lost nothing.

### Queues

Four Celery queues, each with a worker of its own, split by what waits on the task: `georiva-ingestion` (fetch and
extraction, and nothing else), `georiva-processing` (derived work something waits on), `georiva-bookkeeping`
(bookkeeping nothing waits on) and `georiva-default` (sweeps, cleanup, scheduling, harvests). The
[Architecture Design Document](../architecture/README.md) and
[ADR 0025](../adr/0025-the-ingestion-queue-admits-only-fetch-and-extraction.md) /
[ADR 0037](../adr/0037-bookkeeping-has-its-own-queue-and-worker.md) have the reasoning. `process_incoming_file` has
`max_retries=0`: it never retries at the Celery level, and recovery is the `FileIngestion` retry counter plus the
sweep.

---

## FileIngestion

`FileIngestion` (`ingestion/models.py`) is the per-file record of turning one raw file into items and assets, unique
on `(bucket, file_path)`. It prevents duplicate processing, makes crash recovery possible and is the audit trail.

```
pending → processing → completed
                     → failed → processing (retry) → completed
                                                   → failed (no retries left)
```

- **pending** — registered, waiting for a worker.
- **processing** — a worker holds the lock; `locked_at` and `locked_by` are recorded, and `heartbeat_at` moves with
  every timestep and variable.
- **completed** — everything in the file was ingested; `archive_path`, `items_created` and `assets_created` are filled in.
  What a file **does not hold** of the variables asked of it (one file per variable, no step 0 of an average) is not a
  failure: it completes, and the file's page lists it (`not_held`). A file holding none of them fails.
- **failed** — `error` says why. A file is retried up to `MAX_RETRIES` (3) times. A file that is *refused* — one
  that can never ingest as sent, such as a forecast file stating no run — is failed with no retries left.
  A file **partly ingested** is failed too, with `items_created` above 0 (`is_partial`): what was written stays and is
  served, admin pages say "Partly ingested", and each retry writes the whole file again in place. It does not count as
  arrived in its model run until an attempt gets all of it.

Every change of a row moves its `updated_at`, except a heartbeat: the worker is still at the file, but nothing about
the file changed. The sweep, the weekly prune and the "newest activity first" lists go by it.

`acquire()` takes the lock with one conditional `UPDATE`, so only one worker wins; it also reclaims a lock whose
worker has not been heard from for `LOCK_TIMEOUT` (30 minutes), which is what a crashed worker leaves behind. A worker
that lost its lock stops at its next heartbeat and changes neither the row nor the raw file.

```python
from georiva.ingestion.models import FileIngestion

log, created = FileIngestion.register(bucket="sources", file_path="kenya/weather-models/gfs/file.grib2")
acquired = FileIngestion.acquire(bucket, file_path, worker_id)
FileIngestion.mark_completed(bucket, file_path, archive_path="...", items_created=5)
FileIngestion.mark_failed(bucket, file_path, error="Connection timed out")

FileIngestion.is_known(bucket, file_path)   # any status
FileIngestion.is_done(bucket, file_path)    # completed only
FileIngestion.reset_stale_locks()           # locks silent for LOCK_TIMEOUT
FileIngestion.get_retryable(limit=50)       # failed, retries left
FileIngestion.get_permanently_failed()      # no retries left
```

### The sweep

`sweep_unprocessed` runs every 5 minutes on `georiva-default` and catches whatever the consumer missed:

1. **Reset stale locks** — files in `processing` whose worker has been silent for `LOCK_TIMEOUT` go back to `pending`; those with no
   retries left are failed.
2. **Scan `incoming` and `sources`** — a file with no `FileIngestion` is registered and queued (for `incoming`, after
   the same admission check a notification gets), and so is a pending file whose task was lost:
   one that has waited 45 minutes since it was last queued, or was just taken back from a worker that died. A pending file whose raw file is gone is failed.
   A file written again since its last ingestion ended is taken up as [above](#a-file-that-comes-again).
3. **Settle sources** — archive and delete the raw file of a completed ingestion that could not do it itself, and
   tell its model run of the file if the worker stopped before it did.
4. **Retry failed files**, partly ingested ones among them, that still have retries left.

The ingestion app's periodic tasks are registered at worker startup by `setup_periodic_tasks` in
`ingestion/tasks.py` as `django_celery_beat` records, not in `CELERY_BEAT_SCHEDULE`: `sweep_unprocessed` and
`close_quiet_run_ingestions` every 5 minutes, `record_overdue_push_feeds` and `reject_abandoned_deliveries` every
15 minutes, `cleanup_archives` daily and `prune_ingestion_logs` weekly.

---

## Serving assets

The assets bucket uses `custom_domain` and `querystring_auth=False`, so an asset's URL is clean and unsigned; every
other bucket is reached server-side, on the internal endpoint.

The bucket's policy is anonymous read **except under Restricted prefixes**. It is generated from the database, not
set once: a Catalog, Collection or Variable whose Download access is Restricted has its prefix denied, as has a
Collection that is not public, or is inactive itself or through its Catalog, and such an
asset's href is the Download gate, which logs the download and redirects to a short-lived signed URL
([ADR 0057](../adr/0057-downloads-can-be-restricted-to-grantees-without-hiding-the-data.md)). Titiler still draws a
Restricted prefix, because it reads with the service's own keys.

In production MinIO's port is not published; `georiva-web-proxy` (nginx) serves the bucket at `/georiva-assets/` on
the app domain:

```nginx
# deploy/nginx/nginx.conf
location /georiva-assets/ {
    set $upstream georiva-minio:9000;
    proxy_pass http://$upstream;          # no rewrite — path already carries the bucket
    proxy_set_header Host $http_host;
}
```

Path-style addressing (`AWS_S3_ADDRESSING_STYLE=path`) puts the bucket name in the first path segment, so the key
maps straight through. Set `MINIO_PUBLIC_ENDPOINT` to the bare app domain and `MINIO_PUBLIC_ENDPOINT_USE_SSL=true`;
asset URLs then resolve same-origin, with no CORS or extra DNS. Bucket listing stays `403`.

`setup_minio` creates the buckets and sets their policies, versioning, lifecycle rules and notifications
(`--dry-run` previews); the entrypoint runs it on every start.

---

## Publications

`georiva-publications` is the one bucket a plugin writes objects to, and it does so only through
`core.publishing.PublicationSink` ([ADR 0027](../adr/0027-shared-build-discipline-without-a-writer-abstraction.md)).
It holds data laid out for a foreign reader — a point forecast transposed out of per-timestep COGs, say — and it
carries no notifications, so a publication's own writes never come back as files to ingest.

```python
from georiva.core.publishing import CompletionMarker, PublicationSink

sink = PublicationSink("kenya", "forti", marker_patterns=("latest/*", "*/complete.json"))
sink.write(f"{area}/{version}/{grid}/latitude", lat.tobytes())
sink.publish_markers(
    [CompletionMarker(f"{area}/{version}/complete.json", meta_bytes)],
    require_staged=[f"{area}/{version}/{grid}/latitude"],
)
```

- A sink is rooted at `{org}/{slug}/` and cannot write outside it, so a reader given that prefix cannot see another
  organisation's data.
- Paths that mean "ready" to the reader are declared as `marker_patterns` and can only be written by
  `publish_markers`, after the bytes they vouch for — completion markers go last.
- `PublicationSink.instance_wide(root)` roots a publication at `{root}/` for a reader built to serve several
  organisations from one process. Such a root cannot be spelled as an organisation slug (`_forti`, not `forti`), but
  it is not a tenancy boundary: whatever answers requests from it owns that check.

---

## Storage API reference

```python
from georiva.core.storage import storage

storage.incoming, storage.sources, storage.archive
storage.assets, storage.zarr, storage.publications, storage.quarantine

# The same on every bucket
bucket.save(path, content)          # bytes or a file-like object
bucket.read_bytes(path)
bucket.open(path, mode="rb")
bucket.exists(path)
bucket.delete(path)
bucket.url(path)                    # internal for private buckets, public for assets
bucket.size(path)
bucket.list_files(path)
bucket.list_directories(path)
bucket.copy(src_path, dest_path)    # within the bucket

# Across buckets
storage.transfer(source, dest, src_path, dest_path=None)   # server-side copy on S3
storage.move_between(source, dest, src_path, dest_path=None)
storage.archive_raw(origin_bucket, path)                   # → {org}/{origin}/…

storage.build_asset_path(org, catalog, collection, variable, timestamp, filename)
# → "kenya/weather-models/gfs/temperature/2025/01/15/temperature_060000.tif"
```

Values are not read with `read_bytes` or `rasterio.open`: every value reader goes through `core.values`.

```python
from georiva.core.storage.filename import (
    build_filename, parse_filename, parse_path, validate_path, has_reference_time,
)

build_filename("gfs.grib2", ref_time)   # → "GR--20250115T0600--gfs.grib2"
build_filename("obs.csv")               # → "obs.csv"

parse_filename("GR--20250115T0600--gfs.grib2")
# → {'reference_time': datetime(2025, 1, 15, 6, 0, tzinfo=UTC), 'original_name': 'gfs.grib2'}

parse_path("kenya/weather-models/gfs/GR--20250115T0600--gfs.grib2")
# → {'org': 'kenya', 'catalog': 'weather-models', 'collection': 'gfs',
#    'reference_time': datetime(UTC), 'original_name': 'gfs.grib2'}

parse_path("kenya/weather-models/GR--20250115T0600--gfs.grib2")
# → {'org': 'kenya', 'catalog': 'weather-models', 'collection': None, …}

validate_path("kenya/weather-models/gfs/file.grib2")   # → OK
validate_path("kenya/weather-models/file.grib2")       # → OK
validate_path("weather-models/file.grib2")             # → raises ValueError: no org

has_reference_time("GR--20250115T0600--gfs.grib2")  # → True
```
