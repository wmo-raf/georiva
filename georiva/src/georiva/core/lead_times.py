"""A forecast lead time — a step's valid time less its run's — written out exactly.

A step is not always a whole number of hours from its run: a nowcast's are
minutes apart. So a lead is never rounded to hours, and step 0 is a lead like
any other. Anything that shows or serves one asks here.
"""

from datetime import timedelta


def lead_label(lead: timedelta) -> str:
    """As people read it: ``+6h``, ``+0h``, ``+30min``, ``+1h30min``."""
    return ("-" if lead < timedelta(0) else "+") + _written(lead, hours="h", minutes="min", seconds="s")


def iso_duration(lead: timedelta) -> str:
    """As an ISO 8601 duration: ``PT6H``, ``PT0H``, ``PT30M``, ``PT1H30M``."""
    return ("-PT" if lead < timedelta(0) else "PT") + _written(lead, hours="H", minutes="M", seconds="S")


def _written(lead: timedelta, *, hours: str, minutes: str, seconds: str) -> str:
    """The lead's size in the units it needs, to the second; hours are not carried into days."""
    left = int(abs(lead).total_seconds())
    parts = []
    for size, unit in ((3600, hours), (60, minutes), (1, seconds)):
        count, left = divmod(left, size)
        if count:
            parts.append(f"{count}{unit}")
    return "".join(parts) or f"0{hours}"
