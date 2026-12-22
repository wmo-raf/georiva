"""Why a model run is open, as its page says it (ADR 0062).

Read from the run's recorded Shortfall and its expected steps, never worked out
again here: one row per Variable that is short, with how many steps it is
expected at and holds, the ones it lacks, and — for a harvested store — where
the store declares its array otherwise than the Variable does, or that its
array is mapped as a Fixed field though it is a statistic. A harvest feed's
run links each Variable to its Time statistic through the feed (ADR 0061), and
offers the feed's Run now: a fix takes effect when the store is asked again.
"""

from dataclasses import dataclass
from datetime import timedelta

from django.urls import reverse

from georiva.core.time_statistic import SINCE_RESET

#: How many missing steps a row names before it counts the rest.
NAMED_STEPS = 12

TIME_STATISTIC_TAB = "time-statistic"

MAPPING_TAB = "mapping"


@dataclass
class ShortRow:
    variable: object
    expected: int
    held: int
    #: The first missing steps as "+3h", and how many more there are.
    missing: list
    more: int
    #: Where its Time statistic is changed.
    url: str
    #: What the store declares of its array and what the Variable does, in words, when they differ; else "".
    store_says: str = ""
    variable_says: str = ""
    #: Mapped as a Fixed field though a statistic, which has no first step: no run of it is ever complete.
    fixed_statistic: bool = False


@dataclass
class Shortfall:
    rows: list
    #: The harvest feed the run's collection is harvested by, for its Run now; or None.
    feed: object = None
    run_now_url: str = ""


def lead_label(lead: timedelta) -> str:
    hours = lead.total_seconds() / 3600
    return f"+{hours:g}h"


def declared_label(declared) -> str:
    """A time statistic and its window in words, as the Time statistic tab names them."""
    from georiva.core.models import Variable

    statistic = Variable.TimeStatistic(declared.statistic).label.split(" (")[0].lower()
    if not declared.window:
        return statistic
    if declared.window == SINCE_RESET and declared.reset_hours:
        return f"{statistic}, since its last reset, every {declared.reset_hours} hours of the run"
    return f"{statistic}, {Variable.StatisticWindow(declared.window).label.lower()}"


def explain(run) -> Shortfall | None:
    """Why ``run`` is open, or None when it records nothing to say."""
    from georiva.core.models import Variable
    from georiva.core.views import feed_settings
    from georiva.core.views.variable_settings import variable_settings
    from georiva.harvest.models import HarvestFeed, VariableMapping

    short = run.shortfall_by_variable()
    if not run.is_open or not short:
        return None
    expected = run.decode_expected_by_variable(run.expected_steps_by_variable)
    harvested_by = run.collection.harvested_by
    feed = harvested_by.get_real_instance() if harvested_by is not None else None
    if not isinstance(feed, HarvestFeed):
        feed = None
    mappings = (
        {m.variable_id: m for m in VariableMapping.objects.filter(feed=feed, variable_id__in=short)} if feed else {}
    )
    rows = []
    for variable in Variable.objects.filter(pk__in=short).order_by("name"):
        missing = short[variable.pk]
        wanted = len(expected.get(variable.pk, ()))
        mapping = mappings.get(variable.pk)
        if mapping is not None:
            mapping.variable = variable
        disagrees = mapping is not None and mapping.store_disagrees
        fixed_statistic = mapping is not None and mapping.fixed_statistic
        rows.append(
            ShortRow(
                variable=variable,
                expected=wanted,
                held=wanted - len(missing),
                missing=[lead_label(lead) for lead in missing[:NAMED_STEPS]],
                more=max(0, len(missing) - NAMED_STEPS),
                url=(
                    feed_settings.variable_url(feed, variable, MAPPING_TAB if fixed_statistic else TIME_STATISTIC_TAB)
                    if feed
                    else variable_settings.tab_url(variable, TIME_STATISTIC_TAB)
                ),
                store_says=declared_label(mapping.declared_by_store) if disagrees else "",
                variable_says=declared_label(variable.declared) if disagrees else "",
                fixed_statistic=fixed_statistic,
            )
        )
    return Shortfall(
        rows=rows,
        feed=feed,
        run_now_url=reverse("data_feed_detail", kwargs={"pk": feed.pk}) if feed else "",
    )
