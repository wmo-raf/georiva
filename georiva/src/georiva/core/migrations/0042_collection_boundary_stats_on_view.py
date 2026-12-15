from django.db import migrations, models


def compute_on_view(apps, schema_editor):
    """Every collection computing as data arrives computes on view from here on (ADR 0065 §2)."""
    Collection = apps.get_model("georivacore", "Collection")
    Collection.objects.filter(boundary_stats_timing="on_arrival").update(boundary_stats_timing="on_view")


def compute_on_arrival(apps, schema_editor):
    """The code before this knows no "on view": what kept an area map then computed as data arrives."""
    Collection = apps.get_model("georivacore", "Collection")
    Collection.objects.filter(boundary_stats_timing="on_view").update(boundary_stats_timing="on_arrival")


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0041_collection_boundary_stats_timing"),
    ]

    operations = [
        migrations.AddField(
            model_name="collection",
            name="boundary_stats_on_arrival_since",
            field=models.DateTimeField(blank=True, editable=False, null=True),
        ),
        migrations.AlterField(
            model_name="collection",
            name="boundary_stats_timing",
            field=models.CharField(
                choices=[
                    ("off", "Off"),
                    ("on_view", "When someone views it"),
                    ("on_arrival", "As data arrives"),
                ],
                default="off",
                help_text=(
                    "Off computes no area statistics and offers no area map. When someone views it computes them "
                    "the first time a boundary level is picked on the map. As data arrives computes them for "
                    "every file saved."
                ),
                max_length=10,
                verbose_name="When area statistics are computed",
            ),
        ),
        migrations.RunPython(compute_on_view, compute_on_arrival),
    ]
