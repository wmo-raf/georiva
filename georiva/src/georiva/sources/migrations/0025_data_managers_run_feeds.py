# Data Managers — every organisation member — set feeds up, change them and run them. Those views
# ask for the feed's model permissions, which the group is given here: `add` and `change`, never `delete`.
# On the DataFeed base, which stands for every kind of pull feed (core/feed_permissions.py), so a plugin
# installed later needs nothing here.
from django.db import migrations

from georiva.core.groups import DATA_MANAGERS_GROUP

GROUP_PERMISSIONS = [
    ("georivasources", "datafeed", "add_datafeed"),
    ("georivasources", "datafeed", "change_datafeed"),
    ("georivaingestion", "pushfeed", "add_pushfeed"),
    ("georivaingestion", "pushfeed", "change_pushfeed"),
]


def _permissions(apps):
    # Permissions are normally created after every migration has run, so on a new database they are not
    # there yet.
    ContentType = apps.get_model("contenttypes", "ContentType")
    Permission = apps.get_model("auth", "Permission")
    for app_label, model, codename in GROUP_PERMISSIONS:
        content_type, _ = ContentType.objects.get_or_create(app_label=app_label, model=model)
        permission, _ = Permission.objects.get_or_create(
            content_type_id=content_type.pk,
            codename=codename,
            defaults={"name": codename.replace("_", " ").capitalize()},
        )
        yield permission


def grant(apps, schema_editor):
    group = apps.get_model("auth", "Group").objects.filter(name=DATA_MANAGERS_GROUP).first()
    if group is not None:
        group.permissions.add(*_permissions(apps))


def revoke(apps, schema_editor):
    group = apps.get_model("auth", "Group").objects.filter(name=DATA_MANAGERS_GROUP).first()
    if group is not None:
        group.permissions.remove(*_permissions(apps))


class Migration(migrations.Migration):
    dependencies = [
        ("georivasources", "0024_fetchrun_files_not_published"),
        ("georivaingestion", "0009_pushfeed_drop_manualuploadconfig"),
        ("georivacore", "0007_data_managers_group"),
        ("auth", "0012_alter_user_first_name_max_length"),
        ("contenttypes", "0002_remove_content_type_name"),
    ]

    operations = [
        migrations.RunPython(grant, revoke),
    ]
