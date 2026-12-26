# After harvested collections follow their forecast settings (#817)

Read this when you upgrade an instance that has **harvest feeds** to the release holding #817.

A collection's **Forecast retention** settings were shown on harvested collections and did nothing there. From this
release the feed's harvest carries them out, within the feed's own time window (ADR 0042 §14).

- **Keep past forecasts** is turned **on** for every harvested collection by the upgrade, so nothing is deleted for its
  age. Untick it where past steps should go.
- **Keep the latest run only** is left as it is. Where it is ticked, the first harvest after the upgrade that finds a
  run complete, with every step of every mapped variable, **deletes the older runs** of the collection. Their area
  statistics go with them. What derived products made from them stays, also if the setting is unticked, the feed's
  window widened or the feed deleted later. This holds for what is dropped **after** the upgrade: of runs that left a
  feed's window before it, nothing is noted, so widening that window withdraws what was made of those the upstream no
  longer has.
- A run **closed by hand while steps are missing** replaces nothing, in the harvested collection or in that of a
  product made from it.

Migrate before the workers start on the new code, as in any upgrade.

## Find the collections that will drop older runs

Run this **before** the upgrade, or after it and before the next harvest:

```bash
docker compose exec georiva georiva shell
```

```python
from georiva.core.models import Collection

for c in Collection.objects.filter(
    feed_links__data_feed__harvestfeed__isnull=False, is_forecast=True, is_active=True, retain_latest_run_only=True
).select_related("catalog__organisation").distinct():
    runs = c.items.exclude(reference_time=None).values("reference_time").distinct().count()
    print(c.catalog.organisation.slug, c.catalog.slug, c.slug, f"{runs} runs")
```

To keep every run in the feed's window, untick **Keep the latest run only** on the collection's Settings, **Forecast
retention**. Done after the fact, the next harvest indexes again the runs the window still holds and the upstream still
has; area statistics are computed again.
