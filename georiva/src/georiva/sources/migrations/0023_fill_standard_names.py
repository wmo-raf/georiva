"""Existing Variables get the CF standard name their plugin's collection spec declares (ADR 0066 §19).

Only a new setup was given one, so forecast and other plugin feeds set up before had
none and no product was suggested for them. Blank ones are filled once; an operator's
is kept. Nothing is undone going back.
"""

from django.db import migrations


def fill(apps, schema_editor):
    from georiva.sources.standard_names import fill_standard_names

    fill_standard_names(
        apps.get_model("georivasources", "DataFeedCollectionLink"),
        apps.get_model("georivacore", "Variable"),
        apps.get_model("contenttypes", "ContentType"),
    )


class Migration(migrations.Migration):
    dependencies = [
        ("contenttypes", "0002_remove_content_type_name"),
        ("georivacore", "0046_variable_standard_name"),
        ("georivasources", "0022_remove_recipe_products"),
    ]

    operations = [migrations.RunPython(fill, migrations.RunPython.noop)]
