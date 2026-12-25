# After the statistics and STAC corrections (#1082): what to compute again, and what clients will notice

Read this when you upgrade an instance to the release holding #1082. It has two parts: the **area statistics** that earlier bugs
left out, and what changes for the **clients** of the STAC, EDR, timeseries and runs APIs.

No stored value is wrong because of these bugs. Some area statistics are missing, and can be computed again from the files. The
API bugs left nothing behind.

**What was tested.** The Python snippet and the commands' date ranges are covered by tests, on a small test database. Nothing on
this page has been run against real data.

## Area statistics that are missing

Three bugs left them out:

1. **A storage outage.** When MinIO did not answer while a file was read, the file was taken for a broken one: the task failed at
   once with "is not computable" in the log of the `georiva-celery-bookkeeping-worker` service, and was not tried again.
2. **`compute_boundary_stats --sync` undone at its end.** The command saved nothing until a collection was finished. If one item
   was deleted meanwhile, by forecast retention say, everything it had computed for that collection was lost, and it ended with an
   error. The collections after it, with `--all`, were not reached.
3. **`compute_boundary_stats --time-end 2024-12-31`** took that day's first instant only. The rest of the day was left out, and
   nothing said so. Daily data at 00:00 UTC lost nothing; hourly data lost 23 hours.

### What corrects itself

In a collection that computes its statistics **As data arrives**, the sweep (every 5 minutes) computes what is missing of the last
7 days of valid times. A harvest feed does the same for its own window at each harvest. Neither reaches data older than that,
which includes any whose valid time was already past 7 days when it arrived.

In a collection that computes them **When someone views it**, a map computes its own when it is opened. Vector tiles asked of
Martin directly, and anything that reads the stored rows, do not.

### Find the gaps

```bash
docker compose exec georiva georiva shell
```

This changes nothing. For each variable it prints how many files have no statistics, and the valid times they lie between:

```python
from georiva.analysis.zonal_stats.tasks import _missing_a_level, loaded_levels
from georiva.core.models import Asset, Collection

for c in Collection.objects.filter(is_active=True).exclude(boundary_stats_timing="off"):
    found, levels = {}, loaded_levels(c)
    if levels:
        files = Asset.objects.filter(item__collection=c, format=Asset.Format.COG, variable__has_area_map=True)
        for variable, time in _missing_a_level(files, levels).values_list("variable__slug", "item__time"):
            found.setdefault(variable, []).append(time)
    for variable, times in sorted(found.items()):
        name = f"{c.catalog.organisation.slug}/{c.catalog.slug}/{c.slug}"
        print(len(times), name, variable, min(times), "to", max(times), "|", c.get_boundary_stats_timing_display())
```

Not every line is a gap to repair:

- **When someone views it**: files nobody has looked at have no statistics, and need none. Look only for a range you once
  computed with the command.
- **As data arrives**: files from before the collection was switched to that were never computed either.
- Files that arrived in the last minutes may still be waiting in the queue.

### Repair

Run the command again for the collection, named as the snippet prints it. It computes what is missing and skips what is up to
date, so `--overwrite` is not needed:

```bash
docker compose exec georiva georiva compute_boundary_stats --collection kenya/chirps/daily
```

Narrow it to a variable, or to the days the snippet gave. Both ends are included, in UTC, and an end day is now the whole of that
day. This is the last day of a range that was cut short:

```bash
docker compose exec georiva georiva compute_boundary_stats --collection kenya/gfs/surface \
    --variable precipitation --time-start 2024-12-31 --time-end 2024-12-31
```

- Without `--sync` it queues one task a file on `georiva-bookkeeping` and returns. New data's statistics wait behind them, so give
  a long archive a part at a time.
- With `--sync` it computes them itself, one after another, and saves each as it goes: stopped halfway, it keeps what it did. A
  file it cannot read is printed as `FAILED`, and it goes on.
- `--all` takes every active collection whose statistics are not **Off**, those computed **When someone views it** too. Prefer
  naming the collections.

Then run the snippet again. A file still listed could not be read: the worker's log, or `--sync`, says why. If the file itself is
broken, ingest it again.

## What API clients will notice

Tell those who read your APIs from their own code. A client that follows links and reads the ids it is given needs few changes.

**STAC**

- **A Collection's id is `{catalog}/{collection}/{variable}`**, `chirps/daily/precip` where it was `daily/precip`. A search still
  reads the old id, but answers with the new one: code that compares or stores ids has to be updated
  ([ADR-0072](adr/0072-a-stac-collection-id-names-its-catalog.md)).
- **A search gives one Feature for each variable an item holds**, each in its own Collection and with that variable's assets only.
  The same item `id` can occur several times: a Feature is told apart by its `collection` and `id` together. `limit` and
  `numberMatched` count Features. `numberMatched` is counted at the first page and stays the same on the others.
- **A variable's items are those that hold it.** A run's total no longer lists a step 0 with no assets.
- **Page tokens are opaque.** They were a time, which some clients built themselves: that is a 400 now. Follow the `next` link as
  it is given. After a search by POST it carries `method` and `body`, to be sent as they are.
- **A day with no time is the whole of that day**, in UTC: `datetime=2026-05-01`, and `../2026-05-31` up to its last moment. Both
  were 00:00 only. A time written out is still exact.
- **Filters that did nothing now work.** `ids` and `collections` separated by commas are read in a GET, `/items/` takes `ids` and
  `intersects` too, and a `bbox` may cross 180 degrees. One left blank asks for nothing.

**EDR**

- A collection has a **`related`** link to the STAC Collection of each of its variables. The `canonical` link it had led nowhere, and
  is gone.

**Timeseries**

- `time_end` with no time is the whole of that day, so a series can be longer than before. `time_start` may equal `time_end`.

**Requests that are now a 400**

Those of STAC were answered as if the parameter had not been sent, or with a 500; the others with a 500.

- STAC: a `datetime`, `bbox`, `intersects`, `limit`, `ids`, `collections` or `token` that cannot be read. `intersects` takes a Point
  or a Polygon.
- STAC: `filter` and `query`. Neither the Filter nor the Query extension is supported, and Filter is no longer declared.
- Timeseries: an area `geometry` that is empty or whose coordinates are not those of a polygon.
- Timeseries and runs: a `reference_time` no date has, such as `2026-02-30T00:00:00Z`.
