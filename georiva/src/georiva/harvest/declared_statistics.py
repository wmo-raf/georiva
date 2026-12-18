"""Harvest Variables corrected to the running total their store declares (ADR 0051, ADR 0062).

Setup takes each array's declaration as its Variable's time statistic (#818); a
Variable created before that says `instant` of an array its store declares a total
since the run started, and every product made from it treats a running total as an
amount per step. Its mapping keeps what the store said (`store_declared`), so the
correction needs nothing fetched.

The Variable's own statistic still decides: one an operator saved on its Time
statistic tab is theirs, whatever the store says, and is left alone.
"""

#: What a store says of a running total, as a mapping keeps it.
RUNNING_TOTAL = {"statistic": "sum", "window": "run_start"}

#: The tab a Variable's time statistic is saved on, and its fields, as its admin log entries name them.
TIME_STATISTIC_TAB = "time-statistic"
TIME_STATISTIC_FIELDS = ("time_statistic", "statistic_window")


def correct_running_totals(variable_model, mapping_model, log_entry_model, content_type_model) -> int:
    """Make each instant harvest Variable whose store declares a running total
    one, unless an operator chose its time statistic. How many were corrected."""
    candidates = set(
        mapping_model.objects.filter(
            store_declared__statistic=RUNNING_TOTAL["statistic"],
            store_declared__window=RUNNING_TOTAL["window"],
            variable__time_statistic="instant",
        ).values_list("variable_id", flat=True)
    )
    if not candidates:
        return 0
    kind = content_type_model.objects.filter(app_label="georivacore", model="variable").first()
    if kind is not None:
        saves = log_entry_model.objects.filter(
            content_type=kind,
            object_id__in=[str(pk) for pk in candidates],
            data__settings_tab=TIME_STATISTIC_TAB,
        ).values_list("object_id", "data")
        candidates -= {
            int(object_id)
            for object_id, data in saves
            if any(name in (data.get("fields") or ()) for name in TIME_STATISTIC_FIELDS)
        }
    return variable_model.objects.filter(pk__in=candidates).update(
        time_statistic=RUNNING_TOTAL["statistic"], statistic_window=RUNNING_TOTAL["window"]
    )
