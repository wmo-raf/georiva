# After the timeseries store corrections (#1081): what stored data to repair

Read this when you upgrade an instance to the release holding #1081. It is about collections whose **Timeseries route** is, or
was, **Full Zarr**, and about what was left behind on the zarr bucket and in Redis. If the instance has no such collection,
only [Old cleanup messages](#old-cleanup-messages) concerns it.

The files of a collection (its COGs) are never wrong because of these bugs: only the store copied from them, which can always
be made again. Maps, downloads and statistics do not use it.

**What was tested.** Each Python snippet was run once in a test database with one small store, to see that it runs.
Nothing on this page has been run against real data. A repair marked *untried* was read from the code and never carried
through. Take a database backup first, and try one collection before the rest.

## What corrects itself

These need no action. The sweep (every 5 minutes) reaches them by itself:

- a store stopped by one run or period that cannot be written: the others are written, and the Timeseries panel names what
  is left out and why;
- a store that lost everything it held and still refused what came on a new grid: it takes the new grid;
- runs an admin deleted, still counted as committed: they are dropped;
- a store that failed because a worker died as it finished a rewrite;
- a collection without forecast runs that was made a forecast, whose store was rewritten again and again.

A store of a forecast that a derived product makes was "Ready" and empty. It is **Blocked** now, and says why. That is
not to be repaired: its timeseries are read from its files, as before.

## Find what is wrong

```bash
docker compose exec georiva georiva shell
```

No snippet on this page changes anything, unless it says so.

### Stores that do not hold what their files do

Three bugs left wrong values in a store that says "Ready". The record does not show them; the files do:

1. **A Variable added or kept again** in a collection without forecast runs, after periods were committed. If a file of such a
   period had been replaced, or had come late, since the period was written, the other Variables of that period kept their old
   values, or were moved to the wrong dates.
2. **A shifted grid.** Before #1074, a run or period with as many rows and columns as the store, but placed elsewhere (a
   clipping boundary moved, say), was stored as if it were on the store's own grid. Its values are given for the wrong places.
3. **A Variable left out and kept again while its store was being rewritten** in another tile or period. The runs written
   meanwhile are missing for it from every series.

This compares each file with what the store answers in its place. It opens every file of every committed run or period, so
run it on one collection first, and at a quiet time: change the filter on the first line of the loop.

```python
import zarr
import numpy as np
from georiva.core import values
from georiva.core.values.timeseries_store import REFERENCE_TIME, STEP, TIME, epoch_seconds, repository
from georiva.timeseries_store import periods, writer
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.refusals import OffGrid
from georiva.timeseries_store.shared import require_grid

def wrong_in(store):
    """What `store` holds otherwise than its files do: (Variable, run or period, why)."""
    session = repository(store.repo_path).readonly_session(snapshot_id=store.committed_snapshot_id)
    root = zarr.open_group(session.store, mode="r")
    if store.period:
        starts = periods.answerable_periods(store, store.committed_period_starts())
        times = [int(t) for t in root[TIME][:]]
    else:
        starts = writer.answerable_runs(store, store.committed())
        runs, steps = [int(t) for t in root[REFERENCE_TIME][:]], [int(s) for s in root[STEP][:]]
    found = {}
    with values.session(in_unit=values.SOURCE_UNIT) as reading:
        for start in sorted(starts):
            if store.period:
                assets = periods.period_assets(store, start, store.period).select_related("item", "variable")
            else:
                assets = writer.run_assets(store, start)
            for asset in assets:
                slug, time = asset.variable.slug, epoch_seconds(asset.item.time)
                if slug not in store.held_variables or (slug, start) in found:
                    continue
                try:
                    field = reading.field(asset)
                    require_grid(root, asset, field)
                    at = (times.index(time),) if store.period else (
                        runs.index(epoch_seconds(start)), steps.index(time - epoch_seconds(start)))
                except OffGrid:
                    found[slug, start] = "on another grid"
                    continue
                except ValueError:
                    found[slug, start] = "a step is missing"
                    continue
                except Exception as error:
                    found[slug, start] = f"could not read {asset.href}: {error}"
                    continue
                y, x = field.height // 2, field.width // 2
                part = np.s_[max(y - 16, 0):y + 16, max(x - 16, 0):x + 16]
                if not np.array_equal(root[slug][(*at, *part)], field.data[part], equal_nan=True):
                    found[slug, start] = "other values"
    return [(slug, start, why) for (slug, start), why in found.items()]

for store in TimeseriesStore.objects.filter(collection__timeseries_route="full_zarr").exclude(committed_snapshot_id=""):
    for slug, start, why in wrong_in(store):
        print(store.collection, "|", slug, "|", start, "|", why)
```

It compares the middle of the grid only, up to 32 by 32 cells: where those are all without a value, a difference elsewhere is
not seen. Nothing is printed for a store that is right. "could not read" is a file's fault, not the store's.

**Repair:** [make the store again](#make-a-store-again).

### Stores that cannot be made

A store deleted while a run was being written could leave pieces behind that stopped the next one.

```python
from georiva.timeseries_store.models import TimeseriesStore
for store in TimeseriesStore.objects.filter(error__contains="clean prefixes"):
    print(store.collection, "|", store.repo_path)
```

**Repair:** [make the store again](#make-a-store-again). Each new store has a folder of its own, so it does not meet the old pieces.

### Collections without a time resolution

A collection that is not a forecast needs a time resolution to keep a store, and those made by the push feed wizard had none.
Their store is blocked.

```python
from georiva.core.models import Collection
for c in Collection.objects.filter(is_forecast=False, time_resolution=""):
    print(c.catalog.organisation, "|", c, "|", c.get_timeseries_route_display())
```

**Repair:** only for those on Full Zarr, or to be put on it: choose **Time resolution** on the collection's **Timeseries** tab
and save. It can be set once only, so look at how far apart the data is first. The next sweep starts the store.

### Repositories nobody uses

When the storage did not answer as a store was deleted, the delete said it had worked and left the repository: the folder
`timeseries.icechunk` of a collection. It takes space, and harms nothing else. This lists the ones that belong to no store:

```python
from georiva.core.storage import storage
from georiva.timeseries_store.models import TimeseriesStore

used = set(TimeseriesStore.objects.values_list("repo_path", flat=True))
folders = [""]
for _ in range(4):  # organisation / catalog / collection / repository
    folders = [inner for folder in folders for inner in storage.zarr.list_directories(folder)]
unused = [f for f in folders if f.rsplit("/", 1)[1].startswith("timeseries") and f.endswith(".icechunk") and f not in used]
for folder in unused:
    print(folder, storage.zarr.folder_size(folder), "bytes")
```

**Repair:** first see that no store was deleted in the last minutes, whose delete may still be running. Then, in the same
shell, with the list read through (*untried*; **this deletes**):

```python
for folder in unused:
    print(folder, TimeseriesStore.delete_repository(folder), "objects deleted")
```

## Make a store again

1. On the collection's **Timeseries** tab choose **Direct** and save.
2. Confirm the deletion of the store on the page that follows.
3. Choose **Full Zarr** on the tab again, and save.

The store is filled anew from the files, one run or period at a time, on the grid of the newest. Until it is done, timeseries
are read from the files: they are right at once, but one longer than 200 steps is refused while the store does not cover it.
A tile or period chosen under "advanced" is kept.

A run or period on another grid than the newest is left out of the new store, and named on the panel.

## Old cleanup messages

Celery's daily deletion of old task results was sent to a queue, `celery`, that no worker reads. It goes to
`georiva-default` now. Two things follow:

- **The first cleanup deletes the whole backlog**: every task result older than a day, from the table
  `django_celery_results_taskresult`. On an old instance that can be a hundred thousand rows or more.
- **The messages already sent stay in Redis**, one a day. They are small and do nothing. To see how many, and what they are:

  ```bash
  docker compose exec georiva-redis redis-cli LLEN celery
  docker compose exec georiva-redis redis-cli LRANGE celery 0 -1 | grep -o '"task": "[^"]*"' | sort | uniq -c
  ```

  **Repair:** if only `celery.backend_cleanup` is listed, delete them (*untried*). Any other name is a plugin's task that declares no queue and never
  ran: tell its author.

  ```bash
  docker compose exec georiva-redis redis-cli DEL celery
  ```

The attempts of timeseries store builds are deleted after 30 days from now on. The first daily cleanup removes the older ones.
