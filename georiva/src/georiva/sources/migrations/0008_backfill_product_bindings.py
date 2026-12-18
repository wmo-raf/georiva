"""Once backfilled the pinned bindings of recipe-era derived products (ADR-0010 §2).

Recipes are removed (ADR 0066), and with them the rows this filled; it does
nothing now, and stays only to keep the migration graph.
"""

from django.db import migrations


class Migration(migrations.Migration):
    dependencies = [
        ("georivasources", "0007_derivedproductinput_derivedproductoutput"),
    ]

    operations = []
