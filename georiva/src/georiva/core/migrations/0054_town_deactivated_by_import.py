from django.db import migrations, models


class Migration(migrations.Migration):
    """Which towns ``import_towns`` switched off, so that it switches on only those.

    What switched off a town that is already inactive was never recorded. The
    default leaves each one as the admin's choice, so an import does not switch
    it on: a town kept off by mistake can be switched on in the admin, while
    one switched on by mistake would undo a decision with nothing said.
    """

    dependencies = [
        ("georivacore", "0053_remove_collection_item_count"),
    ]

    operations = [
        migrations.AddField(
            model_name="town",
            name="deactivated_by_import",
            field=models.BooleanField(default=False, editable=False),
        ),
        migrations.AlterField(
            model_name="town",
            name="is_active",
            field=models.BooleanField(
                default=True,
                help_text=(
                    "An inactive town is kept, not shown. The importer deactivates a town "
                    "GeoNames no longer lists rather than deleting it, and leaves off a town "
                    "switched off here."
                ),
            ),
        ),
    ]
