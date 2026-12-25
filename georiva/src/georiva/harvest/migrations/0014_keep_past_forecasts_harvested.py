from django.db import migrations


def keep_past_forecasts(apps, schema_editor):
    """Turn *Keep past forecasts* on for every harvested collection (#817).

    It is off by default and had no effect on one; from this release a harvest carries it out,
    and would delete what nobody asked to have deleted. *Keep the latest run only* is left as it
    is: it is off by default, so where it is on somebody ticked it.
    """
    Collection = apps.get_model("georivacore", "Collection")
    HarvestFeed = apps.get_model("georivaharvest", "HarvestFeed")
    Link = apps.get_model("georivasources", "DataFeedCollectionLink")

    links = Link.objects.filter(data_feed_id__in=HarvestFeed.objects.values("pk"))
    Collection.objects.filter(pk__in=links.values("collection_id"), retain_past_forecasts=False).update(
        retain_past_forecasts=True
    )


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0054_town_deactivated_by_import"),
        ("georivaharvest", "0013_harvestfeed_last_read_from"),
    ]

    operations = [migrations.RunPython(keep_past_forecasts, migrations.RunPython.noop)]
