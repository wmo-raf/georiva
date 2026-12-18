"""Recipes are gone (ADR 0066): the engine's rows name a product's engine type and digest."""

from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivaprocessing", "0015_derivedproduct_published_versions"),
        ("georivacore", "0048_derived_by_product"),
        # It reads the old names.
        ("georivasources", "0022_remove_recipe_products"),
    ]

    operations = [
        migrations.RemoveConstraint(model_name="derivationrun", name="unique_run_per_recipe_unit"),
        migrations.RemoveIndex(model_name="derivationrun", name="georivaproc_recipe__8b72b1_idx"),
        migrations.RenameField(model_name="derivationrun", old_name="recipe_type", new_name="engine_type"),
        migrations.RenameField(model_name="derivationrun", old_name="recipe_version", new_name="digest"),
        migrations.RenameField(model_name="derivationattemptfinished", old_name="recipe_type", new_name="engine_type"),
        migrations.RenameField(model_name="derivationattemptfinished", old_name="recipe_version", new_name="digest"),
        migrations.RenameField(model_name="derivationlink", old_name="recipe_id", new_name="engine_type"),
        migrations.RenameField(model_name="derivationlink", old_name="recipe_version", new_name="digest"),
        migrations.AddIndex(
            model_name="derivationrun",
            index=models.Index(fields=["engine_type", "status"], name="derivationrun_type_status_idx"),
        ),
        migrations.AddConstraint(
            model_name="derivationrun",
            constraint=models.UniqueConstraint(fields=("engine_type", "unit_hash"), name="unique_run_per_product_unit"),
        ),
    ]
