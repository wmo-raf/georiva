"""Core's product templates (ADR 0066 §6): generic, for any dataset, read like a plugin's.

A template tied to one source or downstream format is that plugin's own, in its
``product_templates`` module.
"""

from georiva.processing.workflows.climate import DIVERGING, DRY_TO_WET
from georiva.processing.workflows.templates import Match, ProductTemplate, TemplateInput, workflow_file

#: Quantities whose average over time means something: not a direction, a category or a code.
AVERAGEABLE = (
    "air_temperature",
    "air_pressure_at_mean_sea_level",
    "atmosphere_mass_content_of_water_vapor",
    "cloud_area_fraction",
    "convective_precipitation_amount",
    "convective_precipitation_flux",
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
    "surface_temperature",
    "wind_speed",
    "wind_speed_of_gust",
)

#: Quantities a threshold makes sense of on its own: an amount or an intensity — rain, a wind's speed — or a
#: temperature. Not a vector component (eastward_wind: its sign is a direction), a fraction (cloud cover,
#: humidity), a category, a code or a direction: "above 0.5" of any of those says nothing a warning needs.
THRESHOLDABLE = (
    "air_temperature",
    "convective_precipitation_amount",
    "convective_precipitation_flux",
    "dew_point_temperature",
    "lwe_thickness_of_precipitation_amount",
    "precipitation_amount",
    "precipitation_flux",
    "sea_surface_temperature",
    "surface_temperature",
    "wind_speed",
    "wind_speed_of_gust",
)

#: How the areas' outlines are cleaned up, by default, in cells of the data read (filled in kilometres when a
#: product is made, from the input's grid): gaps of about two cells closed, parts under about four cells
#: dropped, outlines simplified within half a cell — the size of what the grid can tell apart.
AREAS_PER_CELL = {"close_km": (2, 1), "min_area_km2": (4, 2), "simplify_km": (0.5, 1)}

#: Quantities measured from zero, whose ratio to a normal means something: a season with half its usual rain.
RATIO_SCALE = (
    "lwe_thickness_of_precipitation_amount",
    "precipitation_amount",
    "precipitation_flux",
)

#: How the areas are shown: a Variable of their own, not named after the data they outline.
AREAS_DISPLAY = {"slug": "threshold-areas", "output_variable": "areas", "name": "Areas above or below thresholds"}

#: How a departure is drawn, by default: diverging from zero — less in blues, more in reds; an amount (rain)
#: drier in browns, wetter in blues. Only rain's ratio to its normal is a relative anomaly.
DEPARTURE = {"styles": {"": {"diverging": DIVERGING, "amounts": {"diverging": DRY_TO_WET}}}}
RAIN_DEPARTURE = {"styles": {"": {"diverging": DRY_TO_WET}}}

#: Analysed or observed data a product may average: not a running total from a forecast run's start, whose
#: values grow with lead time, nor a forecast (ADR 0066 §16).
NOT_A_FORECAST = {"statistic_windows": ("", "preceding_interval"), "forecast": False}

#: The baseline an anomaly is measured against, by default: WMO's current climate normal period.
BASELINE = ["1991-01-01T00:00:00Z", "2021-01-01T00:00:00Z"]


def is_amount(variable) -> bool:
    """Whether ``variable`` holds an amount — what fell or was gained over a time, as rain in mm — whose
    total over a day means something: summed over its time (ADR 0051), or a CF ``…_amount``. A rate (a
    flux) or a temperature is not one."""
    return getattr(variable, "time_statistic", "") == "sum" or (variable.standard_name or "").endswith("_amount")


def day_statistic(variable) -> dict:
    """How a forecast day of ``variable`` is told, by default: an amount's total, anything else's highest."""
    return {"statistic": "sum" if is_amount(variable) else "max"}


def _input(label: str, help_text: str, standard_names, also=()) -> TemplateInput:
    return TemplateInput(
        "load",
        label,
        help=help_text,
        match=Match(standard_names=standard_names, **NOT_A_FORECAST),
        also=also,
    )


TEMPLATES = [
    # Two templates under one name: one for forecast runs, one for every new period of anything else.
    # A collection is offered the one that fits it — a forecast the first, observations and the outputs
    # of other products the second — matched on whether it is a forecast (ADR 0066 §22).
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
                match=Match(standard_names=THRESHOLDABLE, forecast=True),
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
        per_cell=AREAS_PER_CELL,
        from_input=day_statistic,
        run_mode="per_run",
        display=AREAS_DISPLAY,
    ),
    ProductTemplate(
        id="core:areas-above-or-below-thresholds-per-period",
        name="Areas above or below thresholds",
        summary=(
            "For every new period, the areas where a value is above (or below) the levels you choose: a "
            "month's rain above a level, or drought outlines where an SPI is below -1.5."
        ),
        workflow=workflow_file(__file__, "workflows/library/areas_above_or_below_thresholds_per_period.json"),
        inputs=[
            TemplateInput(
                "load",
                "Data",
                help=(
                    "One Variable of a collection that is not a forecast — observations, or what another "
                    "product makes. Each period is drawn as it arrives; to draw a total over several, "
                    "make a product of the totals first."
                ),
                match=Match(standard_names=THRESHOLDABLE, forecast=False, products=True),
            ),
        ],
        arguments={
            "levels": [],
            "direction": "above",
            "close_km": 10,
            "min_area_km2": 100,
            "simplify_km": 2,
            "holes": True,
        },
        per_cell=AREAS_PER_CELL,
        run_mode="per_arrival",
        display=AREAS_DISPLAY,
    ),
    ProductTemplate(
        id="core:mean-over-range",
        name="Mean over a range",
        summary=(
            "The average of each place over a range of time you choose, of every month or of one season "
            "only: a typical value to compare a single day, month or season against."
        ),
        workflow=workflow_file(__file__, "workflows/library/mean_over_range.json"),
        inputs=[_input("Data to average", "One Variable of a collection; its values are averaged.", AVERAGEABLE)],
        arguments={"season": "annual"},
        run_mode="fixed",
    ),
    ProductTemplate(
        id="core:anomaly",
        name="Anomaly against a baseline",
        summary=(
            "How far the average of a range of years is from the average of a baseline, for every month "
            "or one season: warmer or cooler, wetter or drier than the normal, in the data's own unit."
        ),
        workflow=workflow_file(__file__, "workflows/library/anomaly.json"),
        inputs=[
            _input(
                "Data to compare",
                "One Variable of a collection, read over the range and over the baseline.",
                AVERAGEABLE,
                also=("baseline_load",),
            )
        ],
        arguments={"season": "annual", "baseline": BASELINE},
        run_mode="fixed",
        display=DEPARTURE,
    ),
    ProductTemplate(
        id="core:relative-anomaly",
        name="Relative anomaly against a baseline",
        summary=(
            "The difference between the average of a range of years and the average of a baseline, as a "
            "fraction of that baseline: 0.2 is a fifth more rain than normal, -0.5 half as much."
        ),
        workflow=workflow_file(__file__, "workflows/library/relative_anomaly.json"),
        inputs=[
            _input(
                "Data to compare",
                "One Variable of a collection, read over the range and over the baseline.",
                RATIO_SCALE,
                also=("baseline_load",),
            )
        ],
        arguments={"season": "annual", "baseline": BASELINE},
        run_mode="fixed",
        display=RAIN_DEPARTURE,
    ),
    ProductTemplate(
        id="core:linear-trend",
        name="Trend over a range",
        summary=(
            "How much each place has changed per year over a range of years, for every month or one season: "
            "the slope of a straight line through the years' averages."
        ),
        workflow=workflow_file(__file__, "workflows/library/linear_trend.json"),
        inputs=[_input("Data to follow", "One Variable of a collection; its yearly averages are fitted.", AVERAGEABLE)],
        arguments={"season": "annual"},
        run_mode="fixed",
    ),
]
