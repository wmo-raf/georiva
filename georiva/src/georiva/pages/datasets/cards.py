"""The time a dataset card says it covers.

A forecast's ``time_end`` is its last *valid* time, days ahead of today, so a
card showing it reads as data from the future. A card holding a forecast
collection says which run it has instead: the latest complete one, the same run
the collection page opens on and ``/api/runs/`` calls ``latest_complete``. A
card holding none says the range its data spans.

A catalog card holding any forecast collection is a forecast card, and names the
newest of its collections' latest runs. One with no run yet says nothing rather
than fall back to a range, which would be the future date again.

The run is the latest this portal *has*, not necessarily the latest the source
has published. Every card says it the same short way, "Run 01 Mar 06:00 UTC ·
8h ago", short enough not to wrap; the age tells a visitor whether it is stale,
and the tooltip says it is the newest run here and the source may be ahead.
"""

from dataclasses import dataclass
from datetime import datetime

from django.db.models import Max, Min
from django.utils import timezone
from django.utils.timesince import timesince

from georiva.pages.datasets import runs


@dataclass(frozen=True)
class CardTime:
    """A card's time: a run for a forecast, else the range ``start`` – ``end``.

    Every field is None when there is nothing to say.
    """

    run: datetime | None = None
    start: datetime | None = None
    end: datetime | None = None

    def __bool__(self):
        return any((self.run, self.start, self.end))

    @property
    def run_age(self) -> str:
        """How long ago the run started, to one unit ("8 hours"), for the tooltip."""
        return timesince(self.run, depth=1) if self.run else ""

    @property
    def run_age_short(self) -> str:
        """The same, short enough for a card ("8h"), so a stalled feed shows."""
        if not self.run:
            return ""
        minutes = max(int((timezone.now() - self.run).total_seconds() // 60), 0)
        if minutes < 60:
            return f"{minutes}m"
        if minutes < 48 * 60:
            return f"{minutes // 60}h"
        return f"{minutes // (24 * 60)}d"


def catalog_card_time(collections) -> CardTime:
    """What a catalog card says, over ``collections``: those of the catalog its visitor may see."""
    forecasts = [collection for collection in collections if collection.is_forecast]
    if forecasts:
        latest = (runs.latest_run(collection) for collection in forecasts)
        return CardTime(run=max((run for run in latest if run is not None), default=None))
    span = collections.aggregate(start=Min("time_start"), end=Max("time_end"))
    return CardTime(start=span["start"], end=span["end"])


def collection_card_time(collection) -> CardTime:
    """What a collection card says."""
    if collection.is_forecast:
        return CardTime(run=runs.latest_run(collection))
    return CardTime(start=collection.time_start, end=collection.time_end)
