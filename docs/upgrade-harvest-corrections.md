# After the harvest corrections (#1077): what stored data to repair

Read this when you upgrade an instance that has **harvest feeds** to the release holding #1077. Ingested files are the
subject of [After the ingestion corrections](upgrade-ingestion-corrections.md), whose advice on backups holds here too.

The release corrects what is harvested and read from now on. Much of what is already stored corrects itself at the first
harvest; this page lists what does not, how to find it, and how to repair it.

**What was tested.** Each Python snippet was run once in a test database with a few harvested items, to see that it runs.
Nothing on this page has been run against real data. A repair marked *untried* was read from the code and never carried
through. Take a database backup first, and try one collection before the rest.

## What corrects itself

The first harvest of each feed after the upgrade looks at its whole window again, closed runs too. **Run now** on the feed
does the same at any time. It needs no action, and corrects, inside the window only:

- a Variable whose source was changed on its Mapping tab, while its items or steps stayed on the old one, unless its files
  were copied here;
- a model run closed too early, because only the first mapped array's lead times were expected of it: it is open again until
  every array is in. A wind over interval statistics that kept every run open lets them close;
- a wind's row at the first step of a run, where its u or v has no value: it is removed.

A run that has aged out of the window is not looked at again.

Values read straight from upstream need no repair either: stores with packed values, and places west of Greenwich on a
0 to 360 grid, are read correctly at once. What was *computed* from them before does need one; see
[What was computed](#what-was-computed-from-wrong-values).

## Find what is wrong

```bash
docker compose exec georiva georiva shell
```

Paste this first. The others use it. No snippet on this page changes anything.

```python
from django.db.models import F, Q
from georiva.core.models import Asset, Variable
from georiva.core.storage.asset_location import AssetLocation, remote_q
from georiva.harvest.models import HarvestFeed, VariableMapping

harvested = Asset.objects.exclude(harvested_by=None)
copies = harvested.filter(format=Asset.Format.COG).exclude(remote_q())
mapped = VariableMapping.objects.select_related(
    "feed", "variable__collection", "variable__source_unit", "variable__unit"
).order_by("feed", "pk")
```

### Feeds stopped by an outage

A re-check made while the provider was down recorded a refusal, and every harvest since stops with it.

```python
for feed in HarvestFeed.objects.exclude(upstream_refusal=""):
    print(feed.pk, feed.name, "—", feed.upstream_refusal)
```

**Repair:** on the feed's Settings, **Upstream** step, press **Check the catalog again**, then **Save** on the page it opens.
Looking is not enough: only the save lets the harvests go on. If the check still refuses, the reason is a real one (*untried*).

### Feeds that end at midnight

A last day chosen in the wizard, or typed without a time on Schedule, was saved as the first instant of that day, so the
rest of it is missing.

```python
for feed in HarvestFeed.objects.exclude(window_end=None, materialize_end=None):
    for field in ("window_end", "materialize_end"):
        end = getattr(feed, field)
        if end and end.second != 59:
            print(feed.pk, feed.name, field, end)
```

A time somebody typed on purpose is listed too. **Repair:** on the feed's **Schedule** step, type the day again without a
time. It is saved as 23:59:59; the next harvest brings the rest of the day (*untried*).

### Local copies holding wrong values

Three kinds, all only in a feed that keeps local copies:

1. **Copies of packed or masked files.** A file that stores whole numbers with a scale and an offset was copied without them, so
   the copy holds the raw numbers. Cells hidden only by a mask or an alpha band were copied as values.
2. **Copies of a source the Variable no longer reads.** Copies are left alone when its Mapping changes.
3. **Copies of a file published again while it was being copied.** They hold the older file, labelled as the newer one.

This opens two upstream files of each Variable, those of its oldest and its newest copy:

```python
for variable in Variable.objects.filter(assets__in=copies).distinct():
    made = copies.filter(variable=variable).order_by("item__time")
    for copy in (made.first(), made.last()):
        source = (copy.extra_fields or {}).get("upstream", {}).get("href", "")
        try:
            with AssetLocation(source).open_raster() as file:
                hidden = any("per_dataset" in flag.name for flags in file.mask_flag_enums for flag in flags)
                print(variable, copy.item.time, copy.modified, source)
                print("   scale", file.scales[0], "offset", file.offsets[0], "masked" if hidden else "not masked")
        except Exception as error:
            print(variable, "could not open", source, error)
```

A scale other than 1, an offset other than 0 or a mask means that copies made before the upgrade are wrong. An address that
is not the one the Variable reads now is the second kind. The third leaves no trace: suspect it where the
provider replaces preliminary files by final ones, for the days of the copies in question.

**Repair:** delete those items on the collection's page, then **Run now** on the feed. The harvest indexes them again from
upstream, and copies the files again if they are inside the local window (done once in a test database). Only items inside the feed's window, and
still in the upstream catalog, come back: for older ones set the window back first. Deleting only the asset is enough
where an item holds other Variables' copies that are right.

### Ingested GeoTIFFs with hidden cells

Not only for harvest feeds. A GeoTIFF can hide cells with a mask or an alpha band instead of a nodata value. They were
ingested as values, often 0; now they have none. What is stored does not say so: look at the source files, with

```bash
gdalinfo file.tif | grep -E "Mask Flags: PER_DATASET|ColorInterp=Alpha"
```

**Repair:** ingest the files again, as told in
[the other guide](upgrade-ingestion-corrections.md#2-ingest-the-files-again), then recompute what was made from them (*untried*).

### Value ranges

A range the wizard proposed for a packed file was in raw numbers. One it proposed for a catalog stating no unit was
saved as if it were in the served unit, so a map may show one colour everywhere.

```python
for row in mapped:
    v = row.variable
    if v.value_min is not None or v.value_max is not None:
        print(v, "|", v.value_min, "to", v.value_max, v.source_unit, "| served in", v.unit)
```

The range is printed in the source unit. Suspect one that no real value fits, such as 503 to 593 K for air temperature.
**Repair:** set the range on the Variable's **Styling** tab.

### Names, sources and what a Variable measures

A wizard open in two tabs could save one collection's names over another's, and **Add from the catalog** could give a new
Variable the wrong image or array when a colleague mapped one meanwhile. Read each line and ask whether the name fits what
is read:

```python
for row in mapped:
    v = row.variable
    print(row.feed.name, "|", row.feed.upstream_collection_id, "|", v.name, "|", row.field_key, "|", v.source_unit)
```

**Repair:** if only the name is wrong, change it on the **Describe** tab. If the source is wrong, change it on the
Variable's **Mapping** tab, and its unit and range with it; delete copies already made, as above. If a whole feed was saved over the
wrong collection, delete the feed with its data and set it up again (*untried*).

Fields that only mention precipitation — its type, its probability, a quality flag — were given the standard name of an amount,
and products made for rainfall were offered for them:

```python
from georiva.harvest.standard_names import standard_name_for
for row in mapped.filter(variable__standard_name__contains="precipitation"):
    v = row.variable
    now = standard_name_for(row.asset_key, unit=v.source_unit.symbol if v.source_unit else "")
    if now != v.standard_name:
        print(v, "|", row.asset_key, "|", v.standard_name, "| would now be", now or "empty")
```

A name the upstream itself declared can be listed as well, and may be right. **Repair:** correct or empty **What it
measures** on the **Describe** tab, and delete any product made from the field as rain.

### Winds read from an array

A wind speed or direction is computed from its u and v. One mapped to an array of its own draws that array instead.

```python
for row in mapped:
    if row.variable.is_vector:
        print(row.feed.name, "|", row.variable, "|", row.field_key)
```

**Repair:** on its **Mapping** tab choose "Not mapped" and save. A harvest starts, and it is computed again.

### Stores that keep several steps in one file

Such a store was accepted, and its steps were looked up under the wrong key: some are missing. It is refused now, so the
feed's harvests fail, saying an array "no longer keeps one map per time step", and its maps do not open. GeoRiva cannot read it yet.
**Repair:** none. Delete the feed with its data.

### Forecast horizons

A forecast's horizon was taken from the arrays whose steps had arrived at the first harvest, and is never
changed once set. It is only described with it (STAC, EDR); no data is missing.

**Repair:** on the collection's **Forecast retention** tab empty **Forecast horizon** and save. The next harvest fills it in
from the longest run of all mapped arrays (*untried*).

### Dates and areas of collections

A harvest that died part-way, a product that makes areas, and every deletion left collections with wrong dates or area.
**Repair:** `recalculate_extents`, as told in [the other guide](upgrade-ingestion-corrections.md#3-recompute-what-was-made-from-it).
Do it last.

## What was computed from wrong values

Statistics, products and timeseries stores keep what they were made from. Those of a harvested collection are wrong if

- its files or store run from 0 to 360 degrees: everything west of Greenwich was taken for empty, so a country
  crossing it was judged by its eastern part alone;
- its store is packed: the raw numbers were used;
- it held local copies with wrong values, repaired above.

This shows the longitudes of one file of each Variable; more than 180 on the right is the first case. For a
store, ask its provider's documentation for both.

```python
for variable in Variable.objects.filter(assets__in=harvested.filter(format=Asset.Format.COG)).distinct():
    newest = harvested.filter(variable=variable, format=Asset.Format.COG).order_by("-item__time").first()
    try:
        with AssetLocation(newest.href).open_raster() as file:
            print(variable, "|", file.crs, "| from", file.bounds.left, "to", file.bounds.right)
    except Exception as error:
        print(variable, "could not open", newest.href, error)
```

**Repair**, after the copies are right (all *untried* for this purpose):

- **Area statistics.** A store's assets have none.

  ```bash
  docker compose exec georiva georiva compute_boundary_stats --collection kenya/chirps/daily --overwrite
  ```

- **Derived products** reading the collection:

  ```bash
  docker compose exec georiva georiva run_product kenya/rain-anomaly --rebuild
  ```

- **A Full Zarr timeseries store.** On the collection's **Timeseries** tab choose Direct, confirm the deletion, and choose Full Zarr
  again. A store first written on longitudes 0 to 360 keeps that layout and leaves out every new run or period, which its panel
  says; one holding raw numbers says nothing.
