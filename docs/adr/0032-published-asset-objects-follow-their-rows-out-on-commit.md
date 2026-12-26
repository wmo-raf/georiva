# Published asset objects follow their rows out on commit

## Status

accepted

## Context

Deleting an `Item` cascades its `Asset` rows through the ORM (`Asset.item` is a
`ParentalKey` with `on_delete=CASCADE`, `db_constraint=False` because `Item` is
a hypertable), but nothing deleted the objects those rows named. Every COG in
the assets bucket outlived its row until someone ran
`cleanup_asset_orphans --apply` by hand, with a scope. The hourly
`prune_forecast_items` deletes past forecast items continuously, so for forecast
collections storage grew without bound while the catalog stayed small.

`Collection.item_count`, a stored count, had the same problem in the database:
ingestion counted items in and nothing counted them out.

Two facts shape the fix. Asset keys are **deterministic**
(`{org}/{catalog}/{collection}/{variable}/{y}/{m}/{d}/…`), so re-ingesting a
timestamp writes the same key again, object first and row second. And deletes
arrive in bulk: a feed or collection delete cascades to every asset in one
transaction.

## Decision

1. **The platform owns the objects published `Asset` rows name, and deletes
   them when the row goes.** Only the assets bucket. Raw inputs on the staging
   tier are evidence of what was received and keep their files (see gaps).

2. **Only after the delete commits.** An `Asset` `post_delete` receiver
   (`core/storage/asset_deletion.py`) buffers the href on the connection for
   the current transaction. The first href registers one `on_commit` flush. A
   rollback drops the flush, and a buffer whose flush is no longer pending is
   replaced rather than reused. Every ORM path is covered: single, queryset and
   cascading deletes all send `post_delete`.

3. **In chunks.** The flush stamps the commit time and dispatches
   `core.tasks.delete_asset_objects` per 500 hrefs on `georiva-default` (ADR
   0025: nothing a reader observes waits on freeing storage).

4. **Guarded at run time** by `asset_cleanup.deletion_verdict`. A key that a
   live `Asset.href` names again is spared. So is an object modified at or
   after `commit time − 60s`: a re-ingest may already have written new bytes
   under the key before its row exists, and the margin absorbs clock skew
   between the app and the object store. A missing object counts as done.

5. **Failure is tolerated per key and retried per chunk.** One bad key is
   logged and counted, and the rest proceed. A chunk where every key failed (or
   the live-href lookup raised) is treated as storage being unreachable and
   retried up to 3 times with exponential backoff. After that the task logs an
   error that points at the sweep. Each run returns
   `{deleted, skipped_live, skipped_recent, missing, failed}`.

6. **`cleanup_asset_orphans` stays the manual backstop and shares the guard,
   with a wider margin** (amended by #1079). What the listing found is only a
   first cut: a sweep takes long enough for a key to be written again before it
   is reached. So, in batches of 100 just before they go, it reads which write
   each key holds, then the live hrefs, then deletes that write and no other
   (`Bucket.delete_if_version`: on S3 conditional on the ETag; locally a check,
   then the delete). And it spares objects written in the last 24 hours, not
   60s (`SWEEP_MARGIN`). A delete on commit was told that a row went; the sweep
   only sees none, and a derived unit writes its objects inside the transaction
   that records them, so the row of an object some minutes old may still be on
   its way. A folder storage would not list is not taken for an empty one: the
   rest is swept, and the command ends with an error naming it. After deploying, run it once with `--all --apply` to clear the
   backlog from before this change.

   It also reclaims what a deleted collection left, whose folder no row leads
   to. `--all` lists the collection folders the bucket itself holds, under each
   organisation; `--prefix {org}/{catalog}/{collection}` names one. There, only
   a file laid out as an asset (`{variable}/{yyyy}/{mm}/{dd}/{file}`) goes. A
   folder at the root that is no organisation's is named and left alone, and a
   prefix is refused when it is not exactly one collection's folder, when the
   collection still exists, or when a live `Asset.href` is under it.

7. **No count of a collection's items is stored** (amended by #1077). This ADR first had a delete count its item out
   of `Collection.item_count`, with a `recount_items` command for old drift. The count was right only while everything
   that makes an item remembered it, and derived products and a harvest that died part-way did not. The field, the
   receiver and the command are gone. Items are counted where the number is shown: `with_item_count()` on a queryset
   of collections, in one query, or `collection.items.count()` for one.
   The collection's dates and area follow since #1074: an `Item` `post_delete` receiver asks, on commit and once per transaction, for
   them to be recalculated from the items left (`core/extent_recalculation.py`); `recalculate_extents` does it by hand.
   An item that stays and moves to a smaller area asks for the same (`item_moved`).

## Consequences

- Forecast pruning, admin deletes, feed and collection deletes now free storage
  shortly after they commit.
- A cascade makes two storage calls per key, in the task rather than in the
  request. The collector was already loading every asset for the virtual-Zarr receiver, so it loads nothing new.
- Raw SQL against `Item`/`Asset` bypasses both receivers. Nothing does that
  today. Anything that starts to must free storage itself or leave it to the
  sweep.

## Known gaps

- **Staging raw inputs keep their files.** Deleting a `StagingItem` cascades
  its `StagingAsset` rows; the objects in `sources`/`incoming` stay. Removing
  them is a retention/archival decision, not a side effect of removing a row.
- **Derived items are not touched when an input is deleted.** The input's
  `DerivationLink` rows cascade away and the derived item keeps serving what
  it was computed from. Tracked in wmo-raf/georiva#495.
  **Closed by [ADR 0041](0041-derived-items-follow-their-inputs-out.md).**
- **Proxy-cached renders outlive the data.** Deleting an Item removes it from
  every catalog surface at once, and from storage on commit. Tiles and previews
  already cached in nginx's `tile_content` zone, under URLs already issued, can
  keep being served for up to 30 days of inactivity. Open-source nginx has no
  purge. Retracting published data needs its own feature.

- **A byte-identical GeoJSON can slip past the sweep's condition.** Each COG
  carries its own write id, so its ETag is its own; a product's GeoJSON has only
  its content. One written again unchanged in the moment between the sweep's last
  check of its modified time and the delete is taken for the old write. The
  assets bucket is not versioned, so nothing tells the two apart.

## Alternatives considered

- **ETag compare** for the delete on commit, captured at write or delete time.
  (The sweep does compare one: it reads it itself, moments before it deletes;
  decision 6.) It closes the same window,
  but `Asset.checksum` is a provenance hash rather than one of the stored bytes
  and is blank for ingested assets. It would need a new field stamped by every
  writer plus a backfill, or a synchronous HEAD per asset inside the delete
  request.
- **A scheduled orphan sweep instead.** Simpler, but storage leaks until the
  sweep runs, and listing a whole bucket on a schedule is the expensive,
  race-prone operation the command's `--all` guard makes deliberate.
- **Explicit calls from each delete path.** Every future path (the snippet
  delete view, retention jobs) would have to remember, and cascades are where
  people forget.
- **One task per asset.** A collection delete would put tens of thousands of
  tasks on the default queue.
