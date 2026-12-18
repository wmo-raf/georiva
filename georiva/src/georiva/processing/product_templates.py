"""Core's product templates (ADR 0066 §6): generic, for any dataset, read like a plugin's.

A template tied to one source or downstream format is that plugin's own, in its
``product_templates`` module.
"""

from georiva.processing.workflows.templates import Match, ProductTemplate, TemplateInput, workflow_file

#: Quantities whose average over time means something: not a direction, a category or a code.
AVERAGEABLE = (
    "air_temperature",
    "air_pressure_at_mean_sea_level",
    "atmosphere_mass_content_of_water_vapor",
    "cloud_area_fraction",
    "dew_point_temperature",
    "eastward_wind",
    "lwe_thickness_of_precipitation_amount",
    "northward_wind",
    "precipitation_amount",
    "precipitation_flux",
    "relative_humidity",
    "sea_surface_temperature",
    "specific_humidity",
    "surface_air_pressure",
    "wind_speed",
    "wind_speed_of_gust",
)

TEMPLATES = [
    ProductTemplate(
        id="core:areas-above-or-below-thresholds",
        name="Areas above or below thresholds",
        summary=(
            "For every forecast run, the areas where a value is above (or below) the levels you choose, "
            "day by day: outlines to start a warning from."
        ),
        workflow=workflow_file(__file__, "workflows/library/areas_above_or_below_thresholds.json"),
        inputs=[
            TemplateInput(
                "load",
                "Forecast",
                help="One Variable of a forecast collection. A running total is undone first, then summed per day.",
                # Any continuous quantity of a forecast: not a direction, a category or a code.
                match=Match(standard_names=AVERAGEABLE, forecast=True),
            ),
        ],
        arguments={
            "levels": [],
            "direction": "above",
            "statistic": "max",
            "days": 5,
            "close_km": 10,
            "min_area_km2": 100,
            "simplify_km": 2,
            "holes": True,
        },
        run_mode="per_run",
        display={"slug": "threshold-areas"},
    ),
    ProductTemplate(
        id="core:mean-over-range",
        name="Mean over a range",
        summary=(
            "The average of each place over a range of time you choose: a typical value "
            "to compare a single day, month or season against."
        ),
        workflow=workflow_file(__file__, "workflows/library/mean_over_range.json"),
        inputs=[
            TemplateInput(
                "load",
                "Data to average",
                help="One Variable of a collection; its values are averaged.",
                # Not a running total from a forecast run's start, whose values grow with lead
                # time, nor a forecast: a product reads analysed or observed data (ADR 0066 §16).
                match=Match(
                    standard_names=AVERAGEABLE,
                    statistic_windows=("", "preceding_interval"),
                    forecast=False,
                ),
            ),
        ],
        run_mode="fixed",
    ),
]
