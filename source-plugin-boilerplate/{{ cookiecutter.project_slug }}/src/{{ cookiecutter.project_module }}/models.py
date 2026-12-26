"""
DataFeed for {{ cookiecutter.project_name }}.

A `DataFeed` is the operator-facing model (registered as a Wagtail snippet).
GeoRiva auto-discovers every `DataFeed` subclass and builds its admin form and
setup wizard — you do NOT register anything in apps.py.

The plugin contract a DataFeed must satisfy:
  * get_collection_definitions() — which collections and variables this plugin
    can create (declared below as the COLLECTIONS dict).
  * get_catalog_defaults() — pre-fills the wizard's catalog step.
  * data_source_cls — the BaseDataSource (source.py) that fetches the data.
  * get_loader_config() — feed-wide settings merged into the source's config.

A feed declares no derived products: a user makes those from its data (ADR 0066).
A plugin may offer ready-made ones as product templates in a `product_templates`
module, and operators of its own in a `processes` module; see
docs/plugins/derived-products.md.
"""

from django.db import models
from django_extensions.db.models import TimeStampedModel
from wagtail.admin.panels import FieldPanel, MultiFieldPanel

from georiva.sources.collection_definitions import CollectionDefinition, parse_collection_defs
from georiva.sources.models import DataFeed

from .events import {{ cookiecutter.project_module|replace('_', ' ')|title|replace(' ', '') }}Ran  # noqa: F401  (registers the example Domain event — see events.py)

# ---------------------------------------------------------------------------
# Collections this plugin can create — the canonical spec for the plugin.
# One entry per collection; each lists the variables it exposes.
#
#   time_resolution : one of sub_hourly, hourly, 3hourly, 6hourly, 12hourly,
#                     daily, pentadal, dekadal, monthly, seasonal, annual, ...
#   variables[].source : how the variable is located in the raw file, e.g. a
#                     GeoTIFF band name ("band_1"), or a GRIB short-name / level
#                     dict. See the georiva-source-* reference plugins.
# ---------------------------------------------------------------------------
COLLECTIONS = {
    "example-collection": {
        "name": "Example Collection",
        "time_resolution": "daily",
        # "default_interval_minutes": 1440,   # used when the operator leaves the interval blank
        "variables": [
            {
                "key": "example_var",
                "name": "Example Variable",
                "source_units": "",          # raw unit of the source data (required)
                # "output_units": "",        # optional; exposed unit if converting
                "source_variable": "band_1",
                # Styling seed (create-only; precedence palette_stops >
                # style_template > palette > grayscale — re-provisioning never
                # touches existing styles).
                # Range and stops are in the exposed unit (output_units, else
                # source_units) and stored converted to source_units:
                # "value_range": (0.0, 100.0),
                # "palette": "viridis",        # ColorRamp catalog name, stretched over value_range
                # "palette_stops": [(0.0, "#f7fbff"), (100.0, "#08306b")],  # exact stops; derives the range
                # "style_template": "precipitation-0-5-to-200mm",  # Style template slug; sets style, range and curve
            },
        ],
        # "groups": [   # optional UX grouping of variables in the wizard
        #     {"key": "group-a", "name": "Group A", "variable_keys": ["example_var"]},
        # ],
    },
}


class {{ cookiecutter.project_module|replace('_', ' ')|title|replace(' ', '') }}DataFeed(DataFeed, TimeStampedModel):
    """Operator configuration for a {{ cookiecutter.project_name }} acquisition."""

    # Add feed-wide configuration fields here (credentials, timeouts, bbox...).
    # Example:
    # head_timeout = models.IntegerField(
    #     default=20,
    #     help_text="HTTP timeout (seconds) for source requests.",
    # )

    panels = [
        *DataFeed.base_panels,
        # MultiFieldPanel([FieldPanel("head_timeout")], heading="Advanced"),
    ]

    class Meta:
        verbose_name = "{{ cookiecutter.project_name }} Data Feed"

    # -- plugin contract ----------------------------------------------------

    @classmethod
    def get_collection_definitions(cls) -> list[CollectionDefinition]:
        return parse_collection_defs(COLLECTIONS)

    @classmethod
    def get_catalog_defaults(cls) -> dict:
        return {
            "name": "{{ cookiecutter.project_name }}",
            "file_format": "geotiff",   # geotiff | grib2 | netcdf
            "description": "{{ cookiecutter.project_description }}",
        }

    @property
    def data_source_cls(self):
        from .source import {{ cookiecutter.project_module|replace('_', ' ')|title|replace(' ', '') }}DataSource
        return {{ cookiecutter.project_module|replace('_', ' ')|title|replace(' ', '') }}DataSource

    def get_loader_config(self) -> dict:
        """Feed-wide settings merged into the data source's config dict."""
        return {}
