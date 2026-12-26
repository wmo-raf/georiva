# After the ingestion corrections (#1074): what changes, and what stored data to repair

Read this when you upgrade an instance to the release holding #1074. That release fixes files that were stored in the
wrong place, at the wrong time or with the wrong values, and files that were lost while the admin said "Completed".

It corrects **new** ingestions. It does not touch what is already stored, and no list of affected data was made for you:
nobody has inspected an operational instance. This page says what to look for and how to repair it. If the instance has
harvest feeds, read [After the harvest corrections](upgrade-harvest-corrections.md) (#1077) as well.

**What was tested.** Each Python snippet was run once in a test database holding one item of two variables, to see that it
runs. Nothing on this page has been run against real data, and a step marked *not run* has not been carried
through to its result. Take a database backup first, and try one collection before the rest.

## At the upgrade

1. Back up the database. If a catalog archives its source files, copy the `archive` bucket somewhere else too: copies are
   deleted after 5 days, and turning that schedule off does not last, since every start turns it on again. The release has migrations; `docker compose up -d` applies them as usual.
2. Within the first hour the **Sweep** (every 5 minutes) works through what was left in storage. Expect:
   - a burst of ingestions: files that were fetched or sent again after a change and never read;
   - a smaller `sources` bucket: unchanged copies left by repeated fetches are deleted;
   - some files that said "Pending" for a long time turning **Failed** or **Partly ingested**: their source file is gone;
   - a few files dispatched once more than needed. Each is ingested once; the lock absorbs the rest.
3. Files that failed for good in `sources` before the upgrade are fetched again, if their source still offers them.

## What behaves differently from now on

**Files and their status**

- A file of which something was lost is **Partly ingested**, not Completed. It is on the Failures page, its source is
  kept, and it is tried three times in all. What it did write is served.
- A variable the file simply does not hold is *not* a failure. The file completes, and its page lists it under "Not in
  the file". A file that holds none of the variables asked of it fails.
- A file that failed for good is asked of its source again after 1 day, then 2, 4, 8 days and so on, for as long as the
  source offers it. Earlier it was never fetched again. A cancelled file stays cancelled.
- A file fetched again unchanged is not ingested again. After changing a collection's settings, use **Reingest**.
- A model run of a pull feed closes once, when the last file its fetch can bring is in. Earlier it could close on its first.
- A running fetch or harvest can be cancelled from its page, or from the feed's Runs tab, whatever started it. It stops at the
  next file or item. What it stored is ingested, a harvest removes nothing, and it is not retried; the feed's schedule goes on.
  Earlier only the person who pressed **Run now** could cancel, through the jobs API, and the fetch went on to its end.
- When the archive refuses a file, the source is kept until the archive takes it. Watch the size of `sources` if the
  archive bucket is full.

**Files now refused, with the reason in the error**

| The error speaks of | What to do |
|---|---|
| several levels, or two accumulation windows (`t`, `tp`) | The variable names a field the file holds more than once. Add it again from a sample file, and deactivate the old one. |
| u and v on two grids, for a wind computed from both | Have them sent on one grid. |
| a projection or grid type that cannot be placed (Lambert GRIB, reduced Gaussian, a rotated GeoTIFF, projected NetCDF not in metres) | Have the file reprojected to a regular grid before it is sent. |
| a boundary that is no longer loaded | Load the boundary again, or choose another in the catalog's Clipping settings. The files that failed for it are then tried again by themselves. |
| no valid time in the name (GeoTIFF) | Name the file in the feed's format, or give the date on the Upload tab. A GeoTIFF feed set to "From file content" must choose a format. |

**Values and places**

- GeoTIFF bands that declare a scale or an offset are stored as real values. A variable whose unit, range or style was
  set for the packed numbers must be changed.
- A global grid moves by up to half a cell, to its true place. A Full Zarr collection that is global and not clipped
  keeps its old grid, so new runs and periods are left out of it until you rebuild its store (see [Recompute](#3-recompute-what-was-made-from-it)).
  Its Timeseries panel says so. The time series of what is left out stay right: they are read from the files.
- A derived product that reads files from before and after the upgrade together, of a global collection that is not clipped, fails: they are
  on two grids. See [Products that read both](#products-that-read-files-from-before-and-after-the-upgrade).
- Variables of one file, and files that fill one item, may be on different grids. Each is stored, drawn and described on its own. The
  item covers them all, and says a size, a resolution and a CRS only where they share it. STAC then gives the `proj:` fields on the asset.
- Deleting an item in the admin now brings back every file that filled it, not only the last one.
- A collection's dates and area shrink when its items are deleted, moments later: by hand, by forecast retention, or because a
  harvest or a product withdrew them. An emptied collection has none. Its area also shrinks when an item stays and moves to a
  smaller one: ingested again from a corrected file, republished upstream, or computed again.
- The next harvest gives the items in its window the CRS their upstream states. Where the upstream states none (the STAC
  projection extension), pages say "Not stated" and STAC leaves `proj:epsg` out, until the file is copied here. Both used to say
  EPSG:4326.

**Plugins.** A format plugin of your own that reads windows must count rows from the north; see
[Format plugins](format-plugins.md).

## Find what is wrong

Open a shell and paste a snippet. None of these changes anything, except the one that says it writes.

```bash
docker compose exec georiva georiva shell
```

Paste this first. The others use it.

```python
from collections import Counter
from django.db.models import F, Q
from georiva.core.models import Asset, Catalog, Collection, Item, Variable
from georiva.core.storage import storage
from georiva.core.storage.asset_location import remote_q

ours = Asset.objects.filter(format=Asset.Format.COG).exclude(remote_q())

def show(assets):
    """How many of these assets each variable has, and over which valid times."""
    found = {}
    for org, catalog, collection, variable, time in assets.values_list(
        "item__collection__catalog__organisation__slug", "item__collection__catalog__slug",
        "item__collection__slug", "variable__slug", "item__time",
    ).iterator():
        found.setdefault(f"{org}/{catalog}/{collection}/{variable}", []).append(time)
    for name, times in sorted(found.items()):
        print(len(times), name, min(times), "to", max(times))
```

### Found by a query

**The first step or level stored for every step.** GRIB files of several steps, levels or members, and NetCDF files with a
step or level dimension. The COG has more than one band. Copies made by a harvest keep their bands on purpose.

```python
show(ours.filter(bands__gt=1, item__harvested_by=None))
```

**Missing cells stored as huge negative numbers.** NetCDF whole numbers in hours, days or minutes, with a fill value.

```python
show(ours.filter(stats_min__lt=-1e18))
```

**A direction with averaged overviews** (wrong only when zoomed out; values and statistics are right). Lists the
variables that hold a direction. Every COG of theirs written before the upgrade is affected. Ingest it again, or run the product that made it again.

```python
directions = [v.pk for v in Variable.objects.select_related("source_unit") if v.holds_direction]
show(ours.filter(variable__in=directions))
```

**An item that says another size than its file.**

```python
other_size = ours.filter(raster_bounds=None, item__harvested_by=None).exclude(
    Q(item__width=F("width")) & Q(item__height=F("height"))
)
show(other_size)
```

Files on several grids filled these items, and the item describes the last one. The files themselves are right. This reads
where each is from the file, and corrects its item, then the area of the collections. It writes to the database, and is safe to run again:

```python
from django.db import transaction
from georiva.core import grids
corrected = set()
for asset in list(other_size):
    with storage.assets.open_raster(asset.href) as cog:
        found = grids.recorded(cog.bounds, cog.crs.to_string(), cog.width, cog.height)
    with transaction.atomic():
        item = Item.objects.select_for_update().get(pk=asset.item_id)
        Asset.objects.filter(pk=asset.pk).update(**found)
        grids.settle(item)
    corrected.add(item.collection_id)

for collection in Collection.objects.filter(pk__in=corrected):
    collection.recalculate_extent()
```

<a id="products-that-read-files-from-before-and-after-the-upgrade"></a>
**Products that read files from before and after the upgrade.** The files of a global collection that is not clipped moved by up to half a
cell. A product reads one grid, so a run that reads both kinds fails with "is on one grid at … and on another at …", and says that they are
less than a cell apart. What it made before stays served. This lists every product that reads a variable whose files are on several grids,
and when each grid was used. It takes a while on millions of files. A product is refused only where one run reads across the change.

```python
from django.db.models import Count, Max, Min
from georiva.processing.models import DerivedProduct
from georiva.processing.products import inputs

grids_of = {}
rows = ours.filter(item__harvested_by=None).values(
    "variable", "raster_bounds", "item__raster_bounds", "item__bounds", "width", "height"
).annotate(files=Count("pk"), first=Min("item__time"), last=Max("item__time")).order_by("variable", "first")
for row in rows:
    edges = row["raster_bounds"] or row["item__raster_bounds"] or row["item__bounds"] or []
    grid = (row["width"], row["height"], *[round(edge, 3) for edge in edges])
    grids_of.setdefault(row["variable"], {}).setdefault(grid, []).append((row["first"], row["last"], row["files"]))

for product in DerivedProduct.objects.select_related("organisation"):
    for read in inputs(product):
        found = grids_of.get(read.variable.pk, {}) if read.variable else {}
        if len(found) > 1:
            print(f"{product.organisation.slug}/{product.slug} reads {read.variable.slug} of {read.collection.slug}:")
            for grid, spans in found.items():
                files = sum(span[2] for span in spans)
                print("  ", files, "files", min(s[0] for s in spans), "to", max(s[1] for s in spans), "on", grid)
```

Repair it by ingesting the older files again ([Repair](#2-ingest-the-files-again)). The runs that read them then follow, or see
[Recompute](#3-recompute-what-was-made-from-it). Where the older source files are gone, choose one:

- A product with a fixed time range: set its Time to begin with the first file on the new grid.
- A product run on each arrival over the last days or months: wait. It works again once its window no longer reaches back over the change.
- Otherwise delete the older items. They are half a cell off, and nothing can combine them with the new ones.

A failed run is not repeated by itself. It is tried again when a file it reads arrives, so such a product fails once for each new file.

**GeoTIFF push feeds that stored hours or steps at midnight.** Each day, or each run, has one item at 00:00 holding whichever
file came last. A feed listed here whose items are all at 00:00 is affected.

```python
from georiva.ingestion.models import PushFeed
for feed in PushFeed.objects.filter(catalog__file_format="geotiff").select_related("catalog"):
    if feed.is_forecast or feed.valid_time_format in ("YYYYMMDDHH", "YYYYMMDDHHMM"):
        items = Item.objects.filter(collection__catalog=feed.catalog)
        print(feed, feed.valid_time_format, Counter(items.values_list("time__hour", flat=True)))
```

**Catalogs that lost their boundary before the upgrade.** Loading boundaries again used to end the clipping without a word.
A catalog that never chose a boundary is listed too: only you know which had one. Items that suddenly cover a wider area are the sign.

```python
for catalog in Catalog.objects.filter(boundary=None).exclude(clip_mode="none").select_related("organisation"):
    print(catalog.organisation.slug, catalog.slug, catalog.clip_mode)
```

**Files that said Completed and lost something, with the source still there.** Completed files deleted their source, so
one still stored is suspect. This asks storage about each file, so it can take minutes.

```python
from georiva.ingestion.models import FileIngestion
suspects = []
for name in ("incoming", "sources"):
    bucket = storage.bucket(name)
    for file in bucket.list_files(recursive=True):
        log = FileIngestion.objects.filter(
            bucket=name, file_path=file["path"], status="completed", source_unsettled=False
        ).first()
        if log and log.read_version and bucket.version_of(log.file_path) == log.read_version:
            suspects.append(log)
            print(log.completed_at, name, log.file_path)
```

### Found by opening the files

**Rasters stored upside down.** GeoTIFFs with their first row in the south, and copies a harvest made of them. This opens
every COG of ours, one request or more each. Narrow it to a collection by changing the first line.

```python
to_open = ours.filter(item__collection__slug__contains="")
upside_down = []
for asset in to_open.iterator():
    try:
        with storage.assets.open_raster(asset.href) as cog:
            if cog.transform.e > 0:
                upside_down.append(asset.pk)
    except Exception as error:
        print("could not open", asset.href, error)

show(Asset.objects.filter(pk__in=upside_down))
```

### Known only from the source files

Nothing in the stored data shows these. Ask which of your sources match, and check one map of each against another source.

| Source | What is wrong in what was stored |
|---|---|
| Files whose first row is in the south, in a catalog clipped to a box or a mask | Values of the mirrored latitudes |
| The same, not clipped, over 2048 rows and over about 16.8 million cells | Blocks of rows in the wrong place |
| NetCDF with longitude before latitude, with axes known only by their units, or stored from east to west; GRIB scanned from the east or by column | Values in the wrong cells |
| GeoTIFF from 0 to 360 degrees, clipped to a region crossing Greenwich | Everything west of 0 is missing |
| Global grids whose edges pass 180 degrees or the poles, not clipped | Cells up to half a cell off |
| GRIB on a projected grid (Lambert, polar) | An item near 0 E, 0 N at meaningless coordinates |
| Harvested copies of projected, 0 to 360 or pole-centred files | The wrong place |
| Variables of one file on two grids; winds computed from staggered u and v | All but the first variable misplaced |
| NetCDF of forecast runs by steps | Items at the run times instead of the valid times |
| A variable naming only `t` over several levels, or `tp` over two windows | Another level, or another window, than meant |
| Packed NetCDF whose fill value is also a real value (0 is common) | Holes where that value was |
| NetCDF with `missing_value` written as text | Missing cells stored as that number |
| GeoTIFF bands with a scale or an offset | The packed numbers |
| GeoTIFF names with 10 or 12 digits, or a date only in the `GR--` prefix, and no push feed | All of a day, or of a run, at 00:00 |
| Files whose first variable has no step 0 | Step 0 of the other variables is missing |

## Repair

### 1. Remove what is in the wrong place or at the wrong time

Ingesting a file again overwrites an item at the same run and valid time. It leaves behind an item at a time or for a
variable the corrected ingestion does not write. So **delete first** when the *time* was wrong, for GRIB on a projected
grid, for a variable you moved to another collection, and for harvested copies (a harvest indexes the item again; *not run*).

Delete on the collection's page: tick the items, or use "delete this model run". The confirmation says how each comes back.
Do it for a time when nobody needs the maps: the data is gone until it is ingested again.

### 2. Ingest the files again

The values cannot be recovered from the stored COGs. The source file is needed. Which way depends on where it is:

- **Still in the bucket** (the `suspects` above). Mark them, and the Sweep ingests them within minutes (*not run*):

  ```python
  FileIngestion.objects.filter(pk__in=[log.pk for log in suspects]).update(force_reingest=True)
  ```

- **From a pull feed.** Mark the collection's files, then press **Run now** on the feed. A file it fetches again is then
  ingested even though it did not change. How far back a feed asks depends on its plugin and settings; many ask only for what is
  newer than the latest item, so older files may need the feed's start date set back, or the later items deleted (*not run*):

  ```python
  collection = Collection.objects.get(catalog__organisation__slug="kenya", catalog__slug="gfs", slug="surface")
  FileIngestion.objects.filter(collections=collection, bucket="sources").update(force_reingest=True)
  ```

- **From a push feed.** Have the sender send the files again, or upload them on the feed's **Upload** tab. Any file sent again is ingested.

- **From the archive**, where the catalog archives its source files. Copies are removed after 5 days, so act
  soon, or use the copy of the bucket you made before the upgrade. Files of a push feed: download the copy and use the
  Upload tab, since a file put straight into `incoming` is quarantined. Files of a pull feed can be copied back (*not run*):

  ```python
  for log in FileIngestion.objects.filter(collections=collection, bucket="sources").exclude(archive_path=""):
      FileIngestion.objects.filter(pk=log.pk).update(force_reingest=True)
      storage.transfer(storage.archive, storage.sources, log.archive_path, log.file_path)
  ```

  Mark before copying, as here: an unmarked copy is taken for an unchanged file and deleted.

- **Nowhere.** Ask the provider. If the data cannot be had again, delete the items rather than keep serving them.

For a catalog that lost its boundary: choose the boundary in its Clipping settings first, then ingest again what arrived since.

### 3. Recompute what was made from it

Do this after the files are in again.

- **Area statistics** (*not run for this purpose*). They are asynchronous; watch the `georiva-bookkeeping` queue.

  ```bash
  docker compose exec georiva georiva compute_boundary_stats --collection kenya/gfs/surface --overwrite
  ```

  Statistics that a reload of the boundaries deleted come back by themselves for the last 7 days. For older ones run the same
  command without `--overwrite`, which skips what is up to date.

- **Derived products** reading the collection run when new items arrive. To compute every output again (*not run for this purpose*):

  ```bash
  docker compose exec georiva georiva run_product kenya/t2m-mean --rebuild
  ```

- **A Full Zarr timeseries store.** Set the collection's time series setting to Direct, confirm the deletion, and set it to Full
  Zarr again. The store is filled anew from the items, one run at a time, on the grid of the newest. Items still on the old grid are
  left out and read from their files, so ingest the older files again first if you want them in it.

- **A collection's dates and area** could move back when two files were ingested at once, and before this release they never
  shrank when items were deleted, by hand or by forecast retention. A harvest that died part-way left out the items it
  had indexed (#1077), and a derived product that makes areas gave its collection none. From
  now on a collection is corrected when an item is next deleted from it, so an active forecast soon corrects itself. This command sets every collection to the items it holds, wider or narrower (*not run on real data*). Do it last, after
  the items are deleted and ingested again. It is safe while files are being ingested, and to run again:

  ```bash
  docker compose exec georiva georiva recalculate_extents --dry-run
  docker compose exec georiva georiva recalculate_extents
  ```

  Add `--org kenya` for one organisation. A collection without items ends without dates or area, and catalogs then show the whole
  world for it, as for a new one. A harvested collection gets the area its upstream states again at its next harvest. Where no item
  records an area, the collection keeps the one it has.

## What cannot be repaired

- A corrected file that arrived while the refused one was being quarantined was deleted. Ask the sender to send it again.
- Steps lost before the upgrade, with the source deleted, left no trace but a missing step. The worker's log, if you keep
  it that far back, says "Failed <collection> @ …".

## Known limits after the upgrade

- If a harvest's worker is killed after items moved to a smaller area, their collection keeps the wider area until an item is next
  deleted from it or moves, or `recalculate_extents` is run.
- A collection is corrected in the background after its items are deleted or moved. If long writes hold it, the correction waits 10 seconds
  and is tried 5 times more, over about 15 minutes; then it gives up. The collection keeps its too wide dates and area, and the
  `default` worker logs an error, "recalculate_extents: gave up on collection(s) …". `recalculate_extents` repairs it.
- What a file wrote at which times is recorded from the upgrade on. A file ingested before it is judged by its first and
  last valid time, so when its data is gone and another file of the same collection and run has data in between, it is
  not ingested again by itself. Use **Reingest** for such a file; its times are recorded then.
- A Full Zarr store keeps its grid when files arrive on another (#1081). A run or period holding such a file is left out and read from its
  files; those after it are written. The collection's Timeseries panel names it, with why. It is tried again when its files change. Where three
  in a row are refused, those beyond them are not tried, only counted. When none of the newest fits, the panel says to rebuild the store.
  If one variable is on a grid of its own, leave it out of the store.
- A run or period with a missing or damaged file no longer stops a Full Zarr store (#1081). It is left out, those after it are written, and
  it is tried again after 5 minutes, 15 minutes, then every hour, or at once when its files are sent again. The Timeseries panel names it,
  with why.
- An asset from before the upgrade does not say its grid: its item speaks for it, unless their sizes differ. Two files of the same size
  over different places, filling one item, are therefore not found by the query above. Send them again.
- Harvested items outside their feed's window are not listed by a harvest, so those from before the upgrade still say EPSG:4326.
  Widen the window, harvest once, and set it back: items of files outside a window are kept. So do items whose file was copied here before the
  upgrade, if it is in another CRS: a harvest leaves an item holding a copy alone. Delete those items and harvest again (*not tried*).
- A partly ingested file that is fetched again reopens its model run, which then closes again after a quiet period.
