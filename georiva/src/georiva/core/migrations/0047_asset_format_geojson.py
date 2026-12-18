"""An Asset may be GeoJSON: the areas a derived product drew (#1024, ADR 0066 §18)."""

from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0046_variable_standard_name"),
    ]

    operations = [
        migrations.AlterField(
            model_name="asset",
            name="format",
            field=models.CharField(
                blank=True,
                choices=[
                    ("cog", "Cloud-Optimized GeoTIFF"),
                    ("zarr", "Zarr"),
                    ("geotiff", "GeoTIFF"),
                    ("netcdf", "NetCDF"),
                    ("grib2", "GRIB2"),
                    ("png", "PNG"),
                    ("webp", "WebP"),
                    ("jpeg", "JPEG"),
                    ("json", "JSON"),
                    ("geojson", "GeoJSON"),
                ],
                max_length=20,
            ),
        ),
    ]
