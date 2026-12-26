# Remote collections are harvested, and the mirror governs only what it created

## Status

accepted — see wmo-raf/georiva#605. Builds on [ADR-0031](0031-fetch-runs-stop-on-source-failures-and-retry-their-own-plan.md)
(run lifecycle), [ADR-0034](0034-push-feeds-replace-manual-upload.md) (one feed per catalog) and
[ADR-0025](0025-the-ingestion-queue-admits-only-fetch-and-extraction.md) / [ADR-0037](0037-bookkeeping-has-its-own-queue-and-worker.md)
(queues). Its read-side counterpart is [ADR-0043](0043-the-read-plane-reads-an-assets-bytes-wherever-its-href-points.md).

Amended after the first real Upstream was tried (Digital Earth Africa's CHIRPS): §2 and §9 now say how a feed is set
up and how a redirect and an `s3://` href are treated. Nothing is reversed: the Upstream still proposes and a person
still decides.

Superseded in part by [ADR 0058](0058-timeseries-are-read-directly-by-default-a-collection-may-keep-a-time-chunked-store.md): virtual Zarr is removed, so the note that its manifests skip remote assets no
longer applies.

## Context

GeoRiva serves cloud-natively but acquires like a download portal: nothing is visible until its bytes are in MinIO.
For an NMHS on a thin pipe and a small disk, browsing CHIRPS or Digital Earth Africa means mirroring decades of it
first. The upstream already publishes COGs behind a STAC index; the only thing GeoRiva lacks is the index.

## Decision

**A harvest feed copies an upstream STAC index into ordinary Published rows whose assets point upstream. Pixels are
never copied.**

1. **Harvested structure is ordinary core rows.** `Catalog` / `Collection` / `Variable` / `Item` / `Asset`, owned by
   the harvesting organisation like any other (ADR 0011–0018 unchanged). A **remote asset** is an `Asset` whose `href`
   is an upstream URL. No staging tier: there is nothing to extract or promote. Sharing with other organisations is
   the existing `public` visibility; there is no instance-wide catalog tier.

2. **The harvester is a pull feed, not a third kind of feed.** It is a `DataFeed` species, so "a catalog has at most
   one feed" (ADR 0034) stands. Its configuration: upstream catalog location, upstream collection id, time window,
   cadence, an explicit **variable mapping** (upstream asset key → curated `Variable`), and an **asset host
   allowlist**. Only anonymously readable upstreams; saving the feed checks unauthenticated reachability.

   **The operator is guided, not asked.** A harvest feed is created by a wizard that takes the Upstream's root
   address and nothing else an operator must already know. It **surveys** the Upstream: which collections it has,
   how the chosen one's items are organised, which raster assets they carry and where those files live. It proceeds
   only for the shape a harvest can index — one COG per time step per asset key — and names the reason for any
   other (many items at one time, a Zarr or NetCDF store, files that need an account, a catalog with no API): no
   feed is created for those. The Variables are created by the wizard from a **sample item**: unit, nodata and
   title lifted from its metadata, and a value range lifted from upstream statistics or else estimated from the
   sample asset's coarsest overview. That read is also the proof that the file is a COG readable without
   credentials. Upstream collection and catalog are fixed once the feed exists; the rest is edited on the feed.

3. **Operator-mapped variables only.** An upstream asset key with no mapping is not indexed, silently. Extending the
   mapping and harvesting again indexes it; nothing is lost by skipping it first.

   *Amended (#1077):* **changing what a Variable is read from changes what it already has.** A harvested asset keeps
   the upstream key it was indexed from (`upstream_asset_key` in `extra_fields`), and one whose Variable is now mapped
   to another key is re-synced, though its item did not change. The key is compared, not the href, so links signed anew
   at every listing rewrite nothing; an asset indexed before keys were kept is compared by its href, once. Each mapping
   row keeps what it said when a harvest last completed (`harvested_as`); while it says otherwise now, the next harvest,
   whoever starts it, is a re-check of the whole window (ADR 0044 §6). Saving a changed mapping starts one, which is
   dropped when another is running: the row stays due. A file already copied here (§8) is ours, and is not replaced.

4. **It rides the run-tracking spine, not the Loader's loop.** Scheduling, `FetchRun` lifecycle (status, stop reason,
   retry lineage, health, dashboard) are shared; the loop body is the harvester's own. The `FetchRun` lifecycle is
   extracted from `Loader.run()` into a seam both loops use. Harvested items never pass through
   `FileRequest` / `FetchResult` / the storage write path, and a harvest run has **no `FetchedFile` rows**: there are
   no files. Its counts (indexed, updated, removed, rejected) live on the run.

5. **A harvest's plan is its window.** A harvest is idempotent over `(feed, collection, window)`, so a retry
   re-harvests the same window — ADR 0031 §7's "a source with no plan to copy asks the source again", which for a
   mirror is the right answer rather than a fallback. Upstream unreachable is a `source` failure: the run stops
   `FAILED`, rows untouched, and retries on the usual backoff.

6. **Mirror semantics, inside the window.** Each completed harvest is authoritative for the feed's window: an item
   gone upstream loses its rows here; an item whose upstream `updated` changed is re-synced (href, stats, checksum,
   and the extent of its Item, unless that Item describes a raster written here; #1074). The CRS an item states is
   compared at every harvest, `updated` or not, and corrects this feed's Item, never an asset nor an Item holding a
   raster written here: Items indexed before CRSs were read all said EPSG:4326.
   **Removal happens only after the whole window was listed successfully.** A listing that fails part-way removes
   nothing, so an upstream outage can never read as "everything was deleted".
   A page that answers with success but carries no list of items, as some gateways answer an error, is a listing
   that failed, not an empty one (#1077).

   The collection's own description (title, extent) is read best-effort: a catalog whose collection pages do not
   answer while its item listing does is still harvested. But an empty listing is believed only of a collection the
   upstream described in that run. Neither described nor listed, the run is a `source` failure and removes nothing.

   The upstream's area is a placeholder for the collection's: it is written only where none is recorded, and the first
   time an item goes, or moves in from an edge of the recorded area, the area of the items that remain takes its place (#1074). It says what is here, not all the
   upstream holds. It stays while no item here has a bbox of its own, and an emptied collection gets it again at the
   next harvest. *Since #1084* what the upstream states of a place, a collection's bbox and an item's bbox and geometry
   alike, is stored with its latitudes cut at the poles: a global grid described by its cell edges reaches half a cell
   past them, where a map refuses to be placed. Longitudes stay as stated. A bbox or a geometry whose latitudes are no
   degrees counts as none. [What was stored before](../upgrade-public-page-corrections.md) is repaired by hand.

7. **Jurisdiction is explicit: mine, and still remote.** Every harvested row carries durable provenance naming the
   feed that created it, set at creation. The mirror may delete or rewrite exactly the assets that (a) bear its own
   feed's provenance **and** (b) still have a remote href; both are checked. It is never inferred from the href alone:
   a remote-href row without provenance is nobody's to delete. An `Item` goes when it bears the feed's provenance and
   no asset of any kind is left on it.

8. **Materializing leaves the mirror's jurisdiction.** The same feed may fetch a window's bytes into local storage
   through the normal fetch → ingestion path. That rewrites the asset's href to a local key, which fails condition
   (b); the provenance stays as history. A **mixed collection** — local hot window, remote deep archive — is a
   first-class state, and hydration is a per-window dial.

   *As built (#640):* the window is the feed's `materialize_start` / `materialize_end`. Each harvest sends the
   Remote COGs of its Jurisdiction inside it to `georiva-ingestion`, one asset per task, and stays on
   `georiva-default` itself. A feed has one materialization on that queue at a time — its lane (#727): a harvest
   opens it with the newest asset due, unless it is open already, and each materialization, whatever came of it,
   sends the feed's next asset due to the back of the queue, behind any fresh file that arrived meanwhile. A fresh
   file so waits behind at most one materialization per feed materializing, not behind a whole window, and a deep
   window drains newest first without waiting for the next harvest. The lane is a Redis key on a one-day lease,
   renewed as each task starts and as it passes the lane on: longer than any wait on the queue, since a lane lapsing
   while its task still waited would let each harvest open another. One whose task was lost is opened again by the
   feed's next harvest once its lease lapses; the lost task, should it run after all, stands down — renewing and
   closing compare the lane's token and write in one step, so it can neither take over nor close the newer lane.
   *Since #1077* a paused feed makes no local copies: none of its harvests opens a lane, an operator's own run
   included, an asset already on the queue is not fetched when its task runs, and the lane closes there. The first
   harvest once the feed is active again opens it, and the window carries on. An asset a harvest re-syncs while its
   file is being fetched — another href, or another `updated` — is not written from the bytes in hand, which are the
   superseded file's: it stays Remote and due, and is fetched again. The task fetches the bytes through the Upstream catalog client — the href, and every
   redirect, judged by the feed's Asset host allowlist as at harvest time, and connected to at the very address the
   allowlist judged, never a second lookup of the host (#723): IPv4 first, then each judged address in turn, and
   through no proxy, since a proxy would look the host up again; a deployment whose only way out is a proxy cannot
   materialize — reads them north up, and hands them to ingestion's own write step (`AssetMaterializer`), which
   rewrites the same `Asset` in place and runs the after-save hooks (zonal statistics, virtual-Zarr manifest). The
   copy holds what the upstream file held (#725): every band, in the file's own dtype, with its own nodata value —
   not narrowed to band 1 and re-encoded with NaN for nodata as ingestion treats a source file — so a Remote asset
   and its local copy differ in nothing but the href. It keeps the file's CRS and the edges of its cells as well
   (#1074), a grid in metres, on 0..360 or centred on the poles alike; only what the collection's extent grows by is
   in longitude and latitude. The Item records the CRS its upstream item states (the projection extension), and the
   file's own once it is materialized; until then an Item whose Upstream states none records none, and is shown as "Not stated" (a store's Items say
   EPSG:4326, which their fields are read in). A file declaring no nodata is given none. *Since #1077* two things
   are not copied as they are, for our files say neither: a file packed with a scale and an offset is saved as the
   values it stands for, in floats with NaN for nodata, so that no reader has a scale to apply; and a cell the
   file's mask or alpha band hides is saved as nodata — the file's own value or, in a file declaring none, NaN, its
   bands then floats. A file read remotely has its scale applied as it is read, in core, the wizard's estimated
   range and Titiler alike. Nor is the copy
   clipped to the catalog's boundary, as an ingested file is (#726): its Remote neighbours are served as the
   Upstream publishes them, so a clipped copy would give a Mixed collection two footprints — in tiles, STAC bbox
   and timeseries alike. A `display` catalog crops both kinds alike, on the map only (ADR 0038). The item keeps
   the Upstream's bbox for its bounds: the copy is the very file that bbox described. *Since #1074* each copy records its
   own grid on its Asset, the bounds grow where a copy reaches past the bbox, and an Item whose copies are in several
   CRSs says none. The statistics are band 1's —
   the band the Variable maps and every reader draws — without the nodata value. A multi-band upstream is copied
   whole rather than refused: every reader opens the copy as it opened the Remote file, so cutting it to band 1 would be the one thing that told the two apart. A Variable's virtual Zarr, which holds one array of
   one band, holds the newest single-band asset's dtype, shape and chunks; a multi-band copy, or one of a dtype its
   older copies do not share (those made before #725 were `float32`), is left out of it by reason, shown on the
   Variable's Virtual Zarr pages, rather than stalling every later append (#732). Overviews are
   still built by averaging, so a categorical integer upstream's coarse zoom levels are averages of its classes; only
   a direction's are not (`Variable.holds_direction`, #1074), since 350° and 10° average to 180°. It does not take the Loader's
   bucket round-trip: ingestion from a file ingests every Variable that names a source in it, and a harvested
   Variable names none — each upstream file is one Variable at one time already. So a materialization leaves no
   `FetchedFile` row; what fails stays Remote and due, and a later harvest sends it again — except an href the
   allowlist refused, which is marked and not sent again until the href or the allowlist changes. A refusal of
   where the href's host resolves now — privately, or not at all — is not about the href: that asset is sent again,
   its claim doubling with each such refusal in a row up to a day, and the feed's page counts both kinds of
   refusal in its window, by reason (#724). The COG is
   uploaded first; only the row's rewrite is taken under a lock on the row, still Remote and still the feed's,
   which the Mirror's removal takes too. The upstream's href, checksum, nodata and `updated` describe its file, not
   ours: the row keeps them under `upstream` in `extra_fields`, as history, and its own checksum is cleared. A
   Store asset (ADR 0044) is not a file and is never materialized.

9. **Upstream decides what we index, never where our servers connect.** Asset hrefs come from upstream content and
   are later opened from inside our network. At harvest time each href must be `https` (plain `http` only if the
   operator allows it), on a host in the feed's allowlist (default: the catalog's own host; operator-extensible,
   since APIs often serve assets from another bucket host), and must not resolve to a private, loopback or link-local
   address. A failing asset is skipped and counted as rejected on the run; it does not fail the harvest.

   Two refinements keep that rule while admitting real Upstreams:

   - **A redirect is followed only to where the operator already pointed.** The catalog client follows a redirect
     whose target has the scheme, host and port of the catalog address the operator entered, up to a small number
     of hops — the rule a `next` link already obeys. A port left out is the scheme's own, so `https://host` and
     `https://host:443` are one place. Any other redirect is a `source` failure naming the target.
   - **An `s3://` href is translated, by a translation a person confirmed.** Catalogs commonly name a public
     bucket by `s3://bucket/key`, which is not an address we may open: inside our deployment `s3://` means our own
     object store, with our credentials. The survey works out the bucket's public `https` host, checks that it
     answers an anonymous range read, and proposes it in plain words; on the operator's yes the feed **pins** the
     bucket → host translation and the host joins the allowlist. A harvest translates with pinned translations
     only, then judges and stores the `https` form, so every reader downstream sees an ordinary Remote asset
     (ADR 0043 unchanged). An `s3://` href whose bucket is not pinned is rejected and counted, like any href on a
     host not allowed. The same survey proposes any other `https` host the assets live on; the operator types no
     host.

   The Upstream's content therefore proposes hosts only while a person is present to agree, never during a
   harvest.

10. **Display stats are lifted, never computed on read.** From upstream metadata (`raster:bands` statistics or
    equivalent) when present, else null. The mapped `Variable`'s style bounds guarantee rendering without them.
    Zonal backfill may fill them in as a side effect; nothing may depend on that.

11. **Queues.** The harvest runs on `georiva-default`; the ingestion queue's admitted set stays closed (ADR 0025).
    Zonal backfill for remote assets fans out on `georiva-bookkeeping` (ADR 0037), bounded by the feed's window and
    never the upstream's full depth. Virtual-Zarr manifests are not built for remote assets.

12. **The write plane stays local-input-only.** Derivation recipes do not take remote assets as inputs; a recipe
    that needs them materializes the window first. Derived outputs are always local.

13. **All remoteness is behind one seam: the upstream catalog client** (list collections; list items with assets in
    a window). It is the only thing faked in tests; no test reaches a real upstream. One exception, for an
    Upstream store: `harvest.testing.LocalStore` writes a real Icechunk store on local disk and replaces how
    `core.values` opens a store's address, so a test reads values from it — a seam beside the client, not behind it
    (wmo-raf/georiva#758).

14. **A harvested collection is pruned only by its harvest** (wmo-raf/georiva#760). Core forecast retention leaves
    every collection a Harvest feed owns alone, forecast or not: the harvest's window (a store's Rolling window) and
    its Mirror decide which of its rows exist, so each collection has one owner of its rows. The exclusion lives in
    the one rule retention uses both to prune and to tell the Sweep what it retired; `retain_past_forecasts` is not
    used for it, because it would describe the collection falsely. A store harvest whose Upstream store has a run
    axis marks its collection a forecast — on setup, and again whenever the feed is saved or re-checked, so a
    collection set up before this is corrected in place. The feed records the run axis as its Rolling window: a
    forecast store's window rolls and an analysis store's does not (ADR 0044 §7), the wizard sets one exactly when
    the survey finds runs, and the edit form can neither empty it nor add one.

    *Amended (#817): the harvest carries the collection's forecast settings out.* They were shown on a harvested
    collection and did nothing there. The collection says what it keeps, and whatever fills it does the deleting:
    core retention for an ingested or derived collection, the harvest for a harvested one. Core still deletes none
    of its rows. `core/retention.py` stays the one rule, and answers two questions: what the settings keep (`Kept`),
    and whether core is to delete the rest (`is_prunable`). A harvest asks the first.

    - **The feed's window is the outer limit.** The settings only keep less than it does.
    - **Within the Jurisdiction, last, and only after a whole window was listed.** The harvest removes its own, still
      Remote rows, once the runs are brought up to date, so an older run goes in the very harvest that completes the
      newer one. A harvest cancelled or stopped before then drops nothing. The settings are read again just before.
    - **What they drop is not indexed again**, and of runs dropped for a newer one the store is not asked, on a
      re-check either. Turning a setting off brings back, at the next harvest, what the window still holds.
    - **The harvest notes what it drops** (`HarvestDrop`, `harvest/drops.py`), step by step, in the transaction that
      deletes the rows, and strikes out what it holds again. Neither the settings as they stand nor a missing run
      record says why a row went: a setting may have been changed since, and a run an admin deleted loses its record
      too. By the notes a product knows a dropped input from a lost one, whatever is ticked now, until the harvest has
      indexed it again; one that is then corrected or deleted withdraws the output as ever. An input that never comes
      back, the upstream having let go of it, leaves the output as it is. What the Rolling window leaves behind is
      noted too, since the window may be widened.
    - **A note belongs to the collection and outlives its feed**, deleted or unlinked: nobody else can say then why the
      row went. Every note on the collection counts, whoever made it, and whoever finds a step held again strikes it
      out of all of them; a run with any row back is no longer replaced. A new feed is not kept from indexing by
      another's notes. An admin's deletion of the last Items of a run removes its notes, so what was made of it goes.
    - **A note goes when nothing rests on it** (`drops.tidy`, with core's own cleanup): when no derived product holds an
      output of the run, and no harvest may ask about it, the run being out of its feed's window (or, of a window with
      no start of its own, older than the longest a feed may have) or its feed being gone. Outputs age out of their
      own collections, so the notes are bounded by them.
    - **Items of COGs have no runs.** Where such a collection is a forecast (it was one before the feed was given
      it), *Keep past forecasts* off drops items whose valid time has passed, and *Keep the latest run only* drops
      nothing. Where it is no forecast, neither setting acts. Nor do they on an inactive collection.
    - **Several feeds on one collection share its settings**, and each harvest removes only its own rows. It drops an
      older run only for a newer one that it holds whole for its own Variables, whoever closed it: another feed may have
      closed a run this one has half of, and a person one that never was whole. Such a run replaces nothing. An Item goes with the harvest of the feed that made it, once it is empty.
    - **A local copy stays.** A Materialized asset is out of the Jurisdiction (§8), and the local window is an explicit
      choice. It is still a past item of a collection that does not keep them, so STAC hides it as any other.
    - **Past forecasts are kept unless somebody says otherwise.** *Keep past forecasts* is off by default and had no
      effect here, so the upgrade turns it on for every harvested collection, and a newly harvested forecast starts
      with it on, an existing collection given to a feed included. *Keep the latest run only* is left as it was set.
    - **Without a feed, core takes over.** Deleting a feed in the admin deletes its catalog and all its data. One
      removed any other way leaves its collection to core retention, by the same settings, and core removes any
      row: local copies too.

## Consequences

- An upstream that honestly answers "this window is empty" empties the window here, and the zonal statistics computed
  for those assets go with them. Re-harvesting restores the index in seconds; the statistics cost one remote read per
  asset again. No deletion threshold is added until an upstream gives us a reason.
- `FetchRun`'s file counters and "outcome is derived from `FetchedFile` children" do not describe a harvest run;
  whatever reads them (health, dashboard, retry) must take the harvest's own counts.
- The allowlist is the guarantee against a hostile or careless upstream reaching MinIO or other internal services
  through Titiler. Redirects and DNS that changes after harvest are a deployment concern (ADR 0043).
- An upstream that reprocesses an item without changing `updated` is not re-synced. An operator's own change of mapping
  is followed (§3).
- Deleting a harvest feed leaves its rows with provenance pointing nowhere: they are then nobody's, and only an
  operator removes them, or core retention where the settings of a forecast say so (§14, #817).
- An Upstream that moves its files to another bucket or host has every asset rejected from then on, until an
  operator re-checks the Upstream on the feed and confirms the new location. The run's rejected count is the signal.
- The wizard makes an outbound raster read from the web process, once per sampled asset. It is bounded by a short
  timeout, and a failure is a message on the wizard step, not a feed.

## Out of scope

- Virtualized NWP archives (GRIB/NetCDF → virtual Zarr) and native Zarr upstreams: wave 2, with the Zarr serving path.
  Decided since, for map-shaped stores, in
  [ADR-0044](0044-an-upstream-store-is-harvested-step-by-step-and-titiler-reads-the-store.md).
- Credentialed upstreams of any kind (static keys, requester-pays, SAS/OAuth token vending).
- An instance-wide catalog tier.

## Alternatives considered

- **Live federation** (proxy the upstream catalog per request). Every listing, search and tile would depend on
  upstream latency and availability, and curated variables, styles and zonal statistics need local rows anyway.
- **Thread harvested items through the Loader's file loop.** It would mean fake files, fake storage writes and
  `FetchedFile` rows that name nothing.
- **Infer jurisdiction from the href scheme.** One fewer column, and a sync that deletes rows it never created.
- **Auto-create variables for every upstream asset key.** Fills the admin with guessed units and styles, and breaks
  the guarantee in (10) that a harvested variable always has a curated style.
