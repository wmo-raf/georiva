"""A harvest Variable its store declares a running total of, kept as instant, becomes one.

Variables created before setup took their array's declaration (#818) say ``instant``;
their mapping keeps what the store said. Only what was stored is read; nothing is
fetched. One whose time statistic an operator saved on its Time statistic tab is kept.
Nothing is undone going back.
"""

from django.db import migrations


def correct(apps, schema_editor):
    from georiva.harvest.declared_statistics import correct_running_totals

    correct_running_totals(
        apps.get_model("georivacore", "Variable"),
        apps.get_model("georivaharvest", "VariableMapping"),
        apps.get_model("wagtailcore", "ModelLogEntry"),
        apps.get_model("contenttypes", "ContentType"),
    )


class Migration(migrations.Migration):
    dependencies = [
        ("contenttypes", "0002_remove_content_type_name"),
        ("wagtailcore", "0076_modellogentry_revision"),
        ("georivaharvest", "0011_fill_more_standard_names"),
    ]

    operations = [migrations.RunPython(correct, migrations.RunPython.noop)]
