# Timeseries are read directly by default; a Collection may keep a time-chunked store

> Removes virtual Zarr. Supersedes the parts of ADR 0025, ADR 0027, ADR 0037, ADR 0042 and ADR 0043 that describe
> virtual-Zarr manifests (listed under Consequences).

## Status

accepted

## Context

GeoRiva was built maps-first. Its values live in COGs, one per Variable per timestep, laid out for drawing one field
at one time. A timeseries asks the opposite question: one place, many times.

Until now a timeseries over local COGs was answered only from the Variable's **virtual-Zarr manifest**, an Icechunk
repository of kerchunk references into those COGs, built per Variable on the bookkeeping queue (ADR 0037) under build
discipline (ADR 0027). The reader refused any manifest that was not `ready`.

On 7 December 2026 this failed on the KMSA deployment. Clicking **Analyse a point** on a forecast item's page
(`kmsa-nwp/kmsa-nwp-surface`, variable `t2`) showed "Failed to load timeseries data.". The point endpoint returned
500 with `ValueError: Manifest kmsa-nwp/kmsa-nwp-surface/t2 [building] is not ready`.

- The sweep marks a manifest `building` when it *queues* the rebuild, not when the rebuild starts.
- `georiva-bookkeeping` held 618 zonal-statistics tasks and 12 manifest builds. All 10 surface manifests sat in
  `building`, claimed but unstarted, while their last good snapshot sat unread.
- The builds themselves succeed in about 40 s when they run.
- The refusal surfaced as an unhandled 500, not as a "not ready" answer.

So a chart depended on a derived index whose freshness depended on unrelated worker traffic. Worse, the index bought
little. A virtual Zarr over COGs still points at one COG tile per timestep, so a point series over N steps is still
N range reads into N COGs, exactly what reading the COGs directly costs. It saves only header parsing, and adds a
build that can fall behind.

Direct reads were measured on KMSA `t2` (69 assets): 15 s cold, about 4.7 s warm with 8 threads, and 33 ms per warm
read one at a time. Eight threads were slower than serial (estimated 2.3 s) because each open built a fresh boto3
session, about 60% of a warm read's time and held under the GIL. That is a fixable cost of the values session, not
of reading directly.

Real timeseries speed needs chunks that are long in time, which only a copy can have. Systems that serve fast
series over gridded archives make that trade explicitly:

- **A time-chunked copy beside the map layout**: ARCO-ERA5 keeps both a spatial-chunked and a time-chunked copy of
  ERA5; Open-Meteo rewrites model output into its own time-series-chunked files; the CDS "ERA5 time-series" dataset
  is a separate, time-chunked product beside the gridded one.
- **An index without copying**: THREDDS NcML aggregation and ECMWF Polytope answer series by reading the original
  fields through an index. Like our virtual Zarr, they make many files look like one array, but each step is still a
  read of its own.

## Options considered

- **(A) Keep virtual Zarr and serve the last snapshot.** Fixes the 500 (read the committed snapshot whatever the
  manifest's status) but keeps the build, its queue, its storage and its admin pages, for a read pattern no faster
  than Direct read, and an answer that lags whenever the bookkeeping queue is busy.
- **(B) Direct read.** Read each asset in the window through `core.values`. No index and no build, so always current.
  Cost is one range read per step, which is fine for a run of about a hundred steps once the session is fixed, and
  too slow for multi-year archives.
- **(C) A time-chunked copy.** Fast for any length of series, at the price of storage and a writer that can lag.
- **(D) Series precomputed into TimescaleDB.** Fast and queryable, but only for places fixed in advance. Zonal
  statistics already do this for boundaries; a point clicked anywhere on a map is not a fixed place.

We take (B) as the default and (C) as an opt-in per Collection, with (B) filling whatever (C) has not committed. (A)
is dropped. (D) stays what it is: boundary statistics.

## Decision

1. **Direct read is the default for local COGs.** A timeseries over local COG assets is answered by reading each
   asset in the window through `core.values` (point or area), with no manifest. A values session creates its storage
   credentials and GDAL environment once and shares them across its read threads.

2. **The Timeseries route is chosen per Collection.** `timeseries_route` is `direct` (default) or `full_zarr`,
   labelled *Direct* and *Full Zarr* in the admin. A *Full Zarr* Collection keeps a **Timeseries store**: a
   time-chunked Icechunk copy of its values, one array per Variable. A Variable can opt out of its Collection's store.
   Turning the route on backfills the store in the background; turning it off stops updates, and the store is deleted
   after the admin confirms.

   *Since #1081:* a derived product's forecast collection cannot have a store. A run is written once it closes (§7),
   and only ingestion and harvest record runs; the derivation engine registers Items with a `reference_time` and no
   run. Its store is blocked, and the Timeseries tab and panel say why; its series are read directly, under the step
   cap (§13). The sweep clears the block when the collection is no longer a forecast or no longer a product's output.
   Deleting the product and keeping its outputs does not clear it: its items still say a product made them. It clears
   once a feed or a harvest has recorded a run of the collection.
   A product's output without runs is stored by period like any other.

3. **COGs stay the source of truth.** Maps, tiles, WMTS, downloads and STAC keep reading COGs. The Timeseries store
   is a derived copy that serves timeseries only and can be rebuilt from the COGs at any time.

4. **Reads are stitched.** The store answers the part of the window it has committed, for committed runs or periods.
   Everything else in the window is filled by Direct read. A store that is behind, failed or not yet built therefore
   never fails a request: its lag costs speed, never an answer. Store and Direct read give identical values for the
   same window. Store reads go through `core.values`, beside the existing Store-asset reader.

5. **Layout.**
   - A forecast Collection's store is `reference_time × step × y × x`; one chunk spans one run's steps. The `step`
     axis holds, in order, every step the closed runs have; a later run bringing a step the store does not hold
     rewrites the store (§6) with the wider step extent, so one chunk still holds one run whole.
   - A non-forecast Collection's store is `time × y × x`; one time chunk spans one calendar period (day, month or
     year, in UTC), chosen from the Collection's cadence (`time_resolution`). Each period has a fixed number of time
     slots, the most steps that cadence can put in one (744 for an hourly month, 366 for a daily year); slots a
     period does not fill are NaN. The period is the longest whose spatial tile stays reasonable (at least 32 × 32,
     or the whole grid): an hourly archive is chunked by month, a daily one by year. A Collection without a time
     resolution keeps no store: it is blocked until one is set, on its Timeseries tab. The push feed wizard asks for
     one for each collection (#1081). Only assets of no run are stored this way.
     *Since #1081:* until its first period is committed, a store's period and chunk are chosen again by each build, so a
     time resolution corrected meanwhile is followed.

6. **Chunk shape is computed, not chosen.** A chunk targets about 4–8 MB uncompressed
   (`time-extent × tile-h × tile-w × 4 bytes`): the time extent is the run or period, and the spatial tile is fitted
   to the rest. The shape is stored on the store's record. Worked example: a KMSA surface grid of 224 × 274 with 76
   steps gives a `(1, 76, 128, 128)` chunk of about 5 MB.

   An advanced admin may override it on the **Collection** (`timeseries_tile_height` × `timeseries_tile_width`, and
   `timeseries_chunk_period`): the override covers the spatial tile and, for a Collection without runs, the calendar
   period. A forecast chunk's time extent is not the admin's to choose: it is fixed at one run by the complete-chunk
   rule (§7). Changing the override rewrites the store, one run or period per update task, on a branch of its
   repository; readers keep the committed snapshot until the rewrite lands.

7. **Only complete chunks are written.** A forecast run is written when it closes (ADR 0026); a calendar period when
   it ends. Each write is one Icechunk commit, so a reader never sees a partial one. Appending step by step is
   rejected: with time-long chunks, every new step would rewrite every spatial tile's partial chunk, and Icechunk
   keeps every old version until its snapshots expire.

   A calendar period has **ended** once its end and a grace for late files have passed
   (`GEORIVA_TIMESERIES_STORE_PERIOD_GRACE_HOURS`, 48 by default): a period `[start, end)` is written at the first
   store sweep at or after `end + grace`. Nothing announces that moment, so the sweep (every 5 minutes) notices it.
   A file arriving in a period after it was written is read directly until the period is rewritten (§8).

8. **Revisions and retention work in whole chunks.** A revision to a closed run or period rewrites that run's or
   period's chunks. Retention drops whole runs or periods, so the store never holds data the COGs no longer have.
   A run an admin deleted, whose row went with its items (ADR 0053 §6), is dropped too and no longer counted.

   *Since #1081:* backfilling one Variable never settles a period for the others. It keeps the fingerprint the period
   was committed over, and the slots of its steps; where the Variable has a step with no slot, the period is written
   again with every Variable held. A period revised since it was committed is passed over, read directly, and written
   whole when its turn comes, with the backfilled Variable.

9. **Old snapshots are expired.** A scheduled job on `georiva-default` expires snapshots older than 7 days and
   garbage-collects their chunks, so rewrites do not grow storage without limit.

10. **Values are stored raw.** float32, NaN for nodata, zstd-compressed, in the source unit; converted to the served
    unit when read, like every other value (ADR 0046).

    *Since #1074:* a store holds one grid, that of the newest run or period when it is first written. One with a field
    on another, by shape, place or CRS, is left out, and those around it are written. The store's record keeps the
    refusal, with the assets and Variables it was judged over, and does not try it again until those change or the
    store is rebuilt. Direct reads answer for it, and the Timeseries panel names it. A kept Variable that cannot be
    backfilled for the same reason is left out by itself. The untried are taken from both ends, and an end is given up
    once the three nearest to it were refused: a store whose own grid is the wrong one costs a few reads, not one per
    run. A run that closes later is always tried. When the three newest are all refused, the panel says to rebuild.
    A good run between two such rows of three is missed, and counted among those not tried. Once the last run or
    period on the store's grid is dropped, the store takes the next one's grid by itself, whether that comes before or
    after (#1081).

    *Since #1081:* a run or period with a file that is missing or cannot be read is left out too, and those after it are
    written, however many there are. So is a period with more steps than its slots, in a store's first builds and in a
    rewrite as in any other. When no period could be written at all, and one has too many steps, the store fails and asks
    whether the time resolution is right; once its slots change, each is tried again at once.
    It is tried again after those not tried yet, once 5 minutes, then 15, then an hour have passed, or at once when its
    assets change; the Timeseries panel names it, with why. A Variable's backfill, and a rewrite, pass over it too; it is
    then read directly. A rewrite that can write nothing at all fails, and readers keep the store as it was. Storage that
    does not answer is no run's fault: the store fails, and is retried whole. Reading a raster fails alike when a file
    is corrupt and when it could not be fetched, so a file is blamed only once storage has served every byte of it and
    it still cannot be read.

11. **Store updates go on `georiva-bookkeeping`** (ADR 0037), dispatched with `delay`. A backed-up queue only delays
    the store, which stitched reads make harmless. The store record uses build discipline (ADR 0027) for its claim,
    lock and sweep.

    *Since #1081:* a build saves its progress after each file it reads and each row of tiles it writes, a backfill in a
    phase of its own, so a long run or period keeps its claim and one stuck on a file loses it (ADR 0055 §3). A store
    that fails keeps its backoff: the sweep that notices ended periods marks only a settled store stale. A build whose
    claim was taken back stops: it commits nothing more, and changes nothing on the record (ADR 0054).

12. **Run selection is explicit.** On the point and area endpoints:
    - no `reference_time`: one value per valid time, newest run wins (the meaning so far);
    - `reference_time=<ISO>`: exactly that run;
    - `reference_time=latest`: the newest *closed* run, the same as the runs API's `latest_complete` (ADR 0026);
    - `reference_time` on a Collection without runs, or naming a run that does not exist: 400 with the reason.

13. **A step cap applies to Direct reads only.** A Direct read over more than 200 local timesteps is refused with a
    400 that suggests narrowing the range or turning on Full Zarr, following `RemoteRangeTooLarge`. The cap was first
    500, to be revisited once the session fix was measured. Measured on KMSA (#906), a warm Direct read costs about
    17 ms per step, so 500 steps took about 8.5 s; at 200 steps a request stays near 3–4 s warm. The part of a window
    answered by a Timeseries store is not capped.
    *Since #1084* a point request may name a time to stay `around`. A range over a cap (this one, the Remote one or the
    Upstream store one) is then answered by the unbroken stretch of steps nearest that time that fits, and
    `narrowed_to` in the answer says which period that is. The item page always sends its item's time, and says which
    period its chart covers when it was narrowed. The server chooses the stretch, as only it knows the caps and which
    steps a Timeseries store answers.

14. **Zarr v3 sharding is deferred.** It is the route for grids so large that a run-long chunk cannot fit the size
    target with a reasonable spatial tile.

15. **Remote and Upstream store assets are out of the store.** Remote assets (ADR 0043) and Store assets (ADR 0044)
    keep their current read paths. They are never copied into a Timeseries store.
    *Since #780* a series over Store assets is read from the Upstream store, under a cap of its own (ADR 0044).

16. **Storage.** A Timeseries store lives in the zarr bucket, org-first like every other key. Deleting its
    Collection (or the catalog or organisation holding it) deletes its repository once the delete commits.
    *Since #1081:* each store has a repository path of its own (`timeseries-<id>.icechunk`), never one an earlier
    store had. A build still writing a store as it is deleted leaves objects behind, and Icechunk makes a repository
    only where there are none. Such a build queues the delete again once it has stopped writing. A repository that
    cannot be listed is not taken for an empty one: the delete is retried.

## Consequences

- A chart no longer depends on any background build. The KMSA failure cannot recur: there is no manifest to wait for,
  and any remaining error is reported with its cause and a fitting status, never a bare 500.
- **Virtual Zarr is removed**: the `virtual_zarr` app, its models and tables, its sweep and build tasks, beat entries,
  settings, admin pages (the Virtual Zarr tab and drill-down) and the values session's `virtual_dataset`. The zarr
  bucket's virtual-Zarr repositories are cleaned up. This supersedes:
  - ADR 0025's treatment of virtual-Zarr manifest builds and their claim-at-dispatch rule, as far as it concerns
    them;
  - ADR 0027's naming of `virtual_zarr` as the first builder and the shape build discipline was extracted from (the
    discipline itself stands, and the Timeseries store record uses it);
  - ADR 0037's listing of `build_virtual_zarr_manifest` among the tasks `georiva-bookkeeping` carries (the store
    update takes its place);
  - ADR 0042's and ADR 0043's notes that virtual-Zarr manifests skip remote assets, and ADR 0046 §18's mention of a
    virtual-Zarr consumer.
- Long series over a *Direct* Collection hit the step cap. Long-range archives that people chart need *Full Zarr*.
- A *Full Zarr* Collection costs roughly one more copy of its values, plus up to 7 days of rewritten chunks.
- A run's or period's newest data is always read directly until its chunk is complete, so the store never speeds up
  the open run. That is the price of writing only complete chunks.
- A Collection's route is an admin decision, not a measured one. Nothing switches it automatically.

## Alternatives considered

- **Keep virtual Zarr, serve the last snapshot** (option A): rejected because the index does not change the read
  pattern, so it adds a build and its failure modes for little speed.
- **Write the store step by step as COGs arrive**: rejected because every step rewrites every spatial tile's partial
  chunk, and Icechunk retains each version until expiry.
- **A Timeseries store for every Collection by default**: rejected because most Collections are charted over short
  windows that Direct read answers well, and copying them costs storage for nothing.
- **Precompute series into TimescaleDB** (option D): only serves fixed places; boundary zonal statistics already
  cover the fixed-place case.
- **Shard now**: deferred until a grid needs it.
