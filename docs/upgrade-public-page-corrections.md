# After the public page corrections (#1084): stored areas to repair

Read this when you upgrade an instance that has **harvest feeds** to the release holding #1084. Most of its bugs were in what
the pages showed, and left nothing behind. One left rows that the upgrade does not correct by itself: **areas past the poles**.

**What was tested.** Both snippets, and the command after them, are covered by tests on a small test database. Nothing here
has been run against real data. Take a database backup first.

## Areas past the poles

An upstream may describe a global grid by the edges of its cells, which reach half a cell past the poles: -90.125 to 90.125. That
was stored as stated, for the collection, for each item's area and for its geometry. A map cannot be placed there, so the item
page's map did not open, and STAC gave clients latitudes that do not exist. An upstream that stated its area in metres had that stored too.

What is harvested from now on is cut at the poles, and an area in no degrees is left empty. The item page's map opens either way.
Items harvested before keep what they have, unless the upstream publishes their files again.

### Find them

```bash
docker compose exec georiva georiva shell
```

This changes nothing. It prints how many rows of each collection are to be repaired:

```python
from collections import Counter
from django.db.models import Q
from georiva.core.models import Collection, Item
from georiva.harvest.upstream import stated_bbox, stated_geometry

past = Q(bounds__1__lt=-90) | Q(bounds__3__gt=90)
items = Item.objects.filter(harvested_by__isnull=False).order_by()
collections = Collection.objects.filter(harvested_by__isnull=False)
repairs = []
found = Counter()
for pk, slug, bounds in collections.filter(past).values_list("pk", "slug", "bounds"):
    repairs.append((Collection, pk, {"bounds": stated_bbox(bounds)}))
    found[slug, "its own area"] += 1

for pk, slug, bounds in items.filter(past, width__isnull=True).values_list("pk", "collection__slug", "bounds"):
    repairs.append((Item, pk, {"bounds": stated_bbox(bounds)}))
    found[slug, "areas of items"] += 1

outlined = items.filter(geometry__isnull=False).values_list("pk", "collection__slug", "geometry")
for pk, slug, geometry in outlined.iterator():
    if stated_geometry(geometry) != geometry:
        repairs.append((Item, pk, {"geometry": stated_geometry(geometry)}))
        found[slug, "geometries of items"] += 1

for (slug, what), count in found.items():
    print(slug, "|", what, "|", count)
```

Items holding a raster ingested here are listed only for their geometry. Their area is left alone, because it may be the only record
of where the raster's cells are.

### Repair

In the same shell:

```python
for model, pk, cut in repairs:
    model.objects.filter(pk=pk).update(**cut)
```

Then, outside it, set each collection's area to that of its items:

```bash
docker compose exec georiva georiva recalculate_extents
```

Then run the first snippet again: it prints nothing.
