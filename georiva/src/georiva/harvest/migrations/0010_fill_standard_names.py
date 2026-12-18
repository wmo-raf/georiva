"""Harvested Variables get the CF standard name their short name says (ADR 0066 §19).

A harvest's Variables were made without one, so forecast feeds were suggested no product.
Each blank one is filled from what was stored — its mapping's key, its unit, a vector's
two components — with the function a new setup uses; nothing is fetched. An operator's
is kept. Nothing is undone going back.
"""

from django.db import migrations


def fill(apps, schema_editor):
    from georiva.harvest.standard_names import fill_standard_names

    fill_standard_names(apps.get_model("georivacore", "Variable"), apps.get_model("georivaharvest", "VariableMapping"))


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0046_variable_standard_name"),
        ("georivaharvest", "0009_variablemapping_store_declared"),
    ]

    operations = [migrations.RunPython(fill, migrations.RunPython.noop)]
