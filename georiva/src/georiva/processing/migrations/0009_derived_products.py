"""Derived products as data, and the events of their outputs (ADR 0066; #1019).

A product's engine version is its digest, a sha256 in hex: the engine's version
columns grow to hold it.
"""

import uuid

import django.db.models.deletion
import django.utils.timezone
import django_extensions.db.fields
from django.db import migrations, models

from georiva.events.operations import AppendOnlyTable


def _event_fields():
    return [
        ("id", models.UUIDField(default=uuid.uuid4, editable=False, primary_key=True, serialize=False)),
        ("occurred_at", models.DateTimeField(db_index=True, default=django.utils.timezone.now)),
        ("correlation_id", models.UUIDField(db_index=True)),
        ("caused_by_id", models.UUIDField(blank=True, null=True)),
        ("actor", models.CharField(max_length=100)),
        ("product_slug", models.CharField(max_length=100)),
        ("product_name", models.CharField(max_length=255)),
        ("unit_hash", models.CharField(max_length=64)),
        ("unit_key", models.JSONField(default=dict)),
        ("collection_slug", models.CharField(max_length=255)),
        ("catalog_slug", models.CharField(max_length=255)),
        ("produced_item_id", models.BigIntegerField(blank=True, null=True)),
        ("item_time", models.DateTimeField(blank=True, null=True)),
        (
            "output_summary",
            models.JSONField(
                blank=True,
                default=dict,
                help_text="Computed from the output. A raster: min, max, mean and valid_cells.",
            ),
        ),
        (
            "collection",
            models.ForeignKey(
                blank=True,
                null=True,
                on_delete=django.db.models.deletion.SET_NULL,
                related_name="+",
                to="georivacore.collection",
            ),
        ),
        (
            "organisation",
            models.ForeignKey(
                blank=True,
                help_text="Null means unattributed: visible to the instance administrator only.",
                null=True,
                on_delete=django.db.models.deletion.PROTECT,
                related_name="+",
                to="organisations.organisation",
            ),
        ),
        (
            "product",
            models.ForeignKey(
                blank=True,
                null=True,
                on_delete=django.db.models.deletion.SET_NULL,
                related_name="+",
                to="georivaprocessing.derivedproduct",
            ),
        ),
    ]


class Migration(migrations.Migration):
    dependencies = [
        ("georivaprocessing", "0008_derivationlink"),
        ("georivacore", "0045_variable_has_area_map"),
        ("organisations", "0001_initial"),
    ]

    operations = [
        migrations.AlterField(
            model_name="derivationrun", name="recipe_version", field=models.CharField(max_length=64)
        ),
        migrations.AlterField(
            model_name="derivationattemptfinished", name="recipe_version", field=models.CharField(max_length=64)
        ),
        migrations.AlterField(
            model_name="derivationlink", name="recipe_version", field=models.CharField(max_length=64)
        ),
        migrations.CreateModel(
            name="DerivedProduct",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                (
                    "created",
                    django_extensions.db.fields.CreationDateTimeField(auto_now_add=True, verbose_name="created"),
                ),
                (
                    "modified",
                    django_extensions.db.fields.ModificationDateTimeField(auto_now=True, verbose_name="modified"),
                ),
                ("name", models.CharField(max_length=255)),
                ("slug", models.SlugField(max_length=100)),
                ("description", models.TextField(blank=True, default="")),
                ("graph", models.JSONField(help_text="The openEO process graph, the product's own copy.")),
                (
                    "arguments",
                    models.JSONField(
                        blank=True,
                        default=dict,
                        help_text="Values of the graph's parameters. A fixed product's range is its 'range': "
                        "[start, end).",
                    ),
                ),
                (
                    "run_mode",
                    models.CharField(choices=[("fixed", "Once over a fixed range")], default="fixed", max_length=20),
                ),
                (
                    "state",
                    models.CharField(
                        choices=[("draft", "Draft"), ("live", "Live"), ("paused", "Paused")],
                        db_index=True,
                        default="draft",
                        max_length=10,
                    ),
                ),
                ("published_digest", models.CharField(blank=True, default="", max_length=64)),
                ("published_at", models.DateTimeField(blank=True, null=True)),
                (
                    "output_variable",
                    models.SlugField(help_text="The slug of the Variable the output is in.", max_length=100),
                ),
                (
                    "organisation",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="derived_products",
                        to="organisations.organisation",
                    ),
                ),
                (
                    "output_catalog",
                    models.ForeignKey(
                        blank=True,
                        help_text="Where the output collection is created; blank for the first input's, if it is "
                        "this one's.",
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to="georivacore.catalog",
                    ),
                ),
                (
                    "output_collection",
                    models.OneToOneField(
                        blank=True,
                        help_text="The collection this product writes, created when it first runs. No other "
                        "product writes it.",
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="producing_product",
                        to="georivacore.collection",
                    ),
                ),
            ],
            options={
                "ordering": ["name"],
                "constraints": [
                    models.UniqueConstraint(fields=("organisation", "slug"), name="unique_derived_product_slug_per_org")
                ],
            },
        ),
        migrations.CreateModel(
            name="ProductOutputPublished",
            fields=_event_fields(),
            options={
                "ordering": ["-occurred_at"],
                "abstract": False,
                "indexes": [models.Index(fields=["product", "-occurred_at"], name="idx_prodout_pub_product")],
            },
        ),
        AppendOnlyTable("ProductOutputPublished"),
        migrations.CreateModel(
            name="ProductOutputRetracted",
            fields=_event_fields(),
            options={
                "ordering": ["-occurred_at"],
                "abstract": False,
                "indexes": [models.Index(fields=["product", "-occurred_at"], name="idx_prodout_ret_product")],
            },
        ),
        AppendOnlyTable("ProductOutputRetracted"),
    ]
