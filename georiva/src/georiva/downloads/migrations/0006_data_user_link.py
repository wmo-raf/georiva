"""CreatedDataUser becomes DataUserLink: an organisation may now also *add* an
existing account, and only one it created may have its password set there.

A rename, so the rows survive. Every row so far records an account its
organisation created, so each is marked ``created_account``.
"""

import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


def mark_existing_as_created(apps, schema_editor):
    apps.get_model("georivadownloads", "DataUserLink").objects.update(created_account=True)


class Migration(migrations.Migration):
    dependencies = [
        ("georivadownloads", "0005_grant_not_repeated"),
        ("organisations", "0001_initial"),
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
    ]

    operations = [
        migrations.RemoveConstraint(model_name="createddatauser", name="created_data_user_once_per_organisation"),
        migrations.RenameModel(old_name="CreatedDataUser", new_name="DataUserLink"),
        migrations.RenameField(model_name="datauserlink", old_name="created_by", new_name="added_by"),
        migrations.AlterField(
            model_name="datauserlink",
            name="added_by",
            field=models.ForeignKey(
                blank=True,
                null=True,
                on_delete=django.db.models.deletion.SET_NULL,
                related_name="+",
                to=settings.AUTH_USER_MODEL,
            ),
        ),
        migrations.AlterField(
            model_name="datauserlink",
            name="organisation",
            field=models.ForeignKey(
                on_delete=django.db.models.deletion.CASCADE,
                related_name="data_user_links",
                to="organisations.organisation",
            ),
        ),
        migrations.AlterField(
            model_name="datauserlink",
            name="user",
            field=models.ForeignKey(
                on_delete=django.db.models.deletion.CASCADE,
                related_name="data_user_links",
                to=settings.AUTH_USER_MODEL,
            ),
        ),
        migrations.AddField(
            model_name="datauserlink",
            name="created_account",
            field=models.BooleanField(default=False),
        ),
        migrations.RunPython(mark_existing_as_created, migrations.RunPython.noop),
        migrations.AddConstraint(
            model_name="datauserlink",
            constraint=models.UniqueConstraint(
                fields=("organisation", "user"), name="data_user_link_once_per_organisation"
            ),
        ),
    ]
