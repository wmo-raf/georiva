"""More Variables get the CF standard name their short name says (ADR 0066 §19).

The names known grew — convective precipitation, skin temperature, WRF's ``T2`` — and an
uploaded Variable is filled as a harvested one is, from its field's name in the files.
Each blank one is filled from what was stored; nothing is fetched. An operator's is kept.
Nothing is undone going back.
"""

from django.db import migrations


def fill(apps, schema_editor):
    from georiva.harvest.standard_names import fill_standard_names

    fill_standard_names(apps.get_model("georivacore", "Variable"), apps.get_model("georivaharvest", "VariableMapping"))


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0048_derived_by_product"),
        ("georivaharvest", "0010_fill_standard_names"),
    ]

    operations = [migrations.RunPython(fill, migrations.RunPython.noop)]
