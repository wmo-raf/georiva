# An admin deletes items so their origin can bring them back

## Status

accepted

## Context

Operators need to remove published `Item`s from the admin. The usual reasons are
that an ingest went wrong, a file was replaced upstream, or a harvest indexed
something it should not have. In each case the operator wants the data **to come
back** once it is uploaded or harvested again, not to vanish for good.

The admin has no deletion surface that people use. `Item` is registered as a snippet
(`ItemViewSet`), so Wagtail serves a generic delete view, but the Snippets menu is
hidden and that view knows nothing about runs, derivations or where an item
came from. The page operators work from is the collection items page
(`collection_items_list`).

Most of what a delete must set in motion already exists, as receivers that fire on
any ORM delete:

- Asset objects are freed on commit (ADR 0032). Remote assets free nothing (ADR 0043 §8).
- Virtual-Zarr manifests are marked stale.
- Derived items whose *input* was deleted have their unit run again (ADR 0041,
  `processing/input_deletion.py`).

Each origin also already notices that its rows are missing:

- **Plugin-fetched files** stay in the `sources` bucket. `FileIngestion.lost_its_data`
  is true once none of the data it wrote is left (amended below), and the Sweep ingests it again.
- **Pushed or uploaded files** move from `incoming` to `archive` after ingestion,
  so nothing is in place to ingest again. Uploading the file again resets its
  `FileIngestion` (`upload_views`, `consumer`) and ingests it.
- **Harvested items** are indexed again by the next harvest if they are still in
  the feed's window. A store run with rows missing is no longer settled
  (`harvest/runs.py`), so the store is asked about it again.

Two cases fall outside these mechanisms. A `RunIngestion` that closed before
its items were deleted stays closed, so `latest_complete` names a run that is
now partly empty. And a *derived* item deleted directly only sets
`DerivationRun.produced_item` to null, so nothing recomputes it.

## Decision

1. **Deleting an item removes its rows so they can be rebuilt. It is not a
   suppression.** There is no tombstone. Whatever brings rows in, whether the
   Sweep, a re-upload or the next harvest, brings them back. Keeping a deleted
   item from returning would be a separate feature.

2. **The surface is the collection items page.** It offers a delete in each row's
   "more" menu, a bulk action over checked rows, and "delete this model run".
   The generic snippet delete route for `Item` is closed. Every delete goes through
   the one path that does the rest of this ADR.

3. **The whole item, always.** A delete removes every Variable's assets on
   the item. A variable filter on the page does not narrow it. `lost_its_data` only
   fires when *nothing* a source file wrote remains, so a partial item would never
   come back. When a filter is active, the confirmation page says so.

4. **Permission:** Wagtail's `delete` permission on `Item`, scoped to the
   active organisation through `scope_rows` / `belongs_to_active_org`
   (ADR 0011). The instance admin may delete anywhere. No new role.

5. **The confirmation page states the consequences before anything is
   deleted:**
   - how many items and assets
   - how many local objects will be freed, and how many Remote assets free nothing
   - which derived products will run again
   - which model runs will reopen, and which will be dropped
   - for each origin, how the items come back: *re-ingested at the next Sweep*
     (sources), *comes back when the file is uploaded again* (incoming), or
     *re-indexed at the next harvest while in window* (harvest)

6. **The runs a delete reaches follow the items left.** In the deleting
   transaction, `RunIngestion.items_deleted` handles each run that lost items:
   - **No item left:** its row is dropped. The re-ingest or harvest that brings
     the data back opens it again.
   - **Items left:** a closed run reopens at the next revision, and is incomplete
     until it closes again (ADR 0026), so `latest_complete` never names a gutted run.
     Its `last_file_at` restarts at the delete, which gives the Sweep one settle
     window to start ingesting before the quiet-period closer can close the run
     again. A store run keeps `last_file_at` empty, so the quiet-period closer never
     reads it (ADR 0044 §6).

7. **A derived item deleted directly is recomputed.** Before the delete, the
   service reads which `DerivationRun` produced each item, because the delete sets
   `produced_item` to null. On commit it re-dispatches those units with a new
   `RetryReason.ITEM_DELETED`. The engine finds no current item and recomputes
   it, or parks the unit as not ready if its inputs are gone too.

   Neither this nor §6 is a receiver. Forecast retention (`prune_forecast_items`)
   and the engine's retraction (`_retract`) delete items as well. A receiver
   would reopen a run on every prune, and would re-run a unit that had just
   withdrawn its own item. Both live in the admin delete service
   (`core/item_deletion.py`), the one path the admin reaches.

8. **A file whose items were deleted is ingested again whole.** The service marks
   the `FileIngestion` of each deleted item's source file `force_reingest`.
   `lost_its_data` only fires once *no* item of a file is left, so deleting one
   valid time of a multi-step GRIB file would otherwise never come back. The Sweep
   only finds files still in `sources` or `incoming`. For a file already moved to
   `archive`, the mark does nothing, and a re-upload brings it back as before.

9. **Size decides where the delete runs.** The rows checked on one page are deleted
   in the request, in one transaction (at most 100, which a hand-made URL cannot
   get around). A whole model run is deleted by `delete_run_items`, a
   `ChainedTask` on `georiva-default`. ADR 0025 puts cleanup there, and nothing a
   reader sees waits on it. It is not a `task_ferry` job tracked through
   `/api/jobs/`: `task_ferry` runs every job on `georiva-ingestion`, which carries
   fetch and extraction only.

10. **Every delete is audited.** One `wagtail.delete` log entry is written for
    each item deleted singly. A bulk or run delete writes one
    `georiva.items_deleted` entry on the collection, naming the count, the
    time span and the reference times.

## Consequences

- Deleting the items is the whole repair for a bad ingest or harvest. The data
  rebuilds through the paths that brought it in, and nothing new has to stay in
  sync with them.
- A plugin-fetched item comes back on its own at the next Sweep. An operator who
  wanted it gone for good will see it return. The confirmation page says so
  before they confirm.
- An uploaded or pushed item comes back only when someone uploads its file again.
  Nothing replays it from `archive`, which `cleanup_archives` prunes after 5 days by default.
- A harvested item outside the feed's window stays gone.
- Re-ingesting a whole file rewrites the items of that file that were not
  deleted too. Their keys are deterministic, so this costs time, not correctness.
- The Asset snippet's own delete still removes one Variable's asset from an item
  and does none of this. Closing it is left for later.
- Tiles already cached by the proxy outlive the deleted data, as described in ADR 0032's known gaps.

## Amendment: one item may come from several files (#1074)

`Item.source_file` names the last file that wrote the item. A source that sends one file per variable fills an item
from several, so the name is no answer to "is this file's data gone?": files sharing an item each looked lost while
another's name stood on it, and were ingested again without end. Two changes:

- `lost_its_data` looks for the assets of the Variables the file wrote, in its run, each at the times the file wrote it
  at (`WrittenVariable`: a row per file and Variable, its valid times in an array). So another file's data at the times
  in between does not hide the loss. A completed file that wrote nothing (a running total's step 0) has lost nothing. So a file whose own
  assets were deleted is found even when its item lives on.
- The delete marks every completed file that filled a deleted item (`FileIngestion.that_filled`), not only the one it
  names (§8).

A file ingested before its times were recorded is judged by less: the items in its collections, in its run and between
its first and last valid time. Another file's data in between can still hide its loss, and an item deleted in between
marks it too, which costs one ingestion. Ingesting it again records its times.

## Alternatives considered

- **Suppression records** (deleted means gone for good). This needs a tombstone that
  the Sweep, the consumer and the harvester all respect, and that a deliberate
  re-upload must override. It is not what operators asked for, and a stale
  tombstone silently drops real data.
- **"Delete and rebuild now"** (queue the re-ingest or harvest straight away,
  replaying uploads from `archive`). Useful later, but once the rows are gone
  each origin's existing path already rebuilds them. Replaying from the archive
  is its own feature.
- **Re-opening the Snippets menu** for `Item`. It is generic and does not know about
  runs, derivations or origins, and it would be a second path that skips this
  ADR.
- **Deleting one Variable's assets** on an item. A partial item is never detected as
  lost, so it would never come back. That is the opposite of the point of deleting it.
