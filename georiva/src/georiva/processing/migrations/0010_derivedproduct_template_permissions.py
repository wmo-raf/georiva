"""Derived products in the admin (#1020): the template a product was made from, and the
permissions to publish one and to see its workflow's JSON (ADR 0066 §26)."""

from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivaprocessing", "0009_derived_products"),
    ]

    operations = [
        migrations.AlterModelOptions(
            name="derivedproduct",
            options={
                "ordering": ["name"],
                "permissions": [
                    ("publish_derivedproduct", "Can publish, pause and resume a derived product"),
                    ("view_json_derivedproduct", "Can see a derived product's workflow as JSON"),
                ],
            },
        ),
        migrations.AddField(
            model_name="derivedproduct",
            name="template",
            field=models.CharField(
                blank=True,
                default="",
                help_text="The id of the template it was made from, if any. Only said: the product is a copy.",
                max_length=200,
            ),
        ),
    ]
