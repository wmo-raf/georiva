"""A feed's tick, one collection at a time (ADR 0068, #1036).

`georiva-ingestion` runs one pool process, so a tick runs one due collection per
task and hands the rest on: each next collection is enqueued behind the
extractions the previous one's fetch set off. A `FeedTick` is what is left of a
tick — the feed, the collections it has still to reach, and whether an earlier
collection found the source down. Its `task_args` are what the continuation
task is sent; `resume` reads them back.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SourceDown:
    """A collection of this tick found the source unavailable: the rest are not attempted against it (#478)."""

    aborted_in: str  # that collection's name

    def __str__(self) -> str:
        return f"source unavailable — aborted in {self.aborted_in}"


@dataclass(frozen=True)
class FeedTick:
    data_feed: object  # DataFeed
    link_ids: list[int]
    source_down: SourceDown | None = None

    @classmethod
    def begin(cls, data_feed_id) -> FeedTick | None:
        """A new tick over all the feed's collections, or None for a feed switched off, deleted
        or left without a catalog."""
        from georiva.sources.models import DataFeedCollectionLink

        data_feed = _active_feed(data_feed_id)
        if data_feed is None:
            return None
        links = DataFeedCollectionLink.objects.filter(data_feed=data_feed).select_related("collection", "data_feed")
        return cls(data_feed, [link.pk for link in sorted(links, key=_turn)])

    @classmethod
    def resume(cls, data_feed_id, link_ids, aborted_in=None) -> FeedTick | None:
        """The tick `task_args` described, or None if its feed can no longer run, as for `begin`."""
        data_feed = _active_feed(data_feed_id)
        if data_feed is None:
            return None
        return cls(data_feed, list(link_ids), SourceDown(aborted_in) if aborted_in else None)

    def task_args(self) -> tuple:
        """What the continuation task is sent: plain values only."""
        return (self.data_feed.pk, self.link_ids, self.source_down.aborted_in if self.source_down else None)

    def run_next(self) -> tuple[dict | None, FeedTick | None]:
        """Run the first due collection; return its run and what is left of the tick (None when nothing is).

        Due-ness is asked now, not when the tick began: a collection another tick
        has run since is no longer due, and one unlinked since is gone. Either is
        passed over in this same call, as is one not due: asking costs nothing.
        """
        from georiva.sources.models import DataFeedCollectionLink

        links = DataFeedCollectionLink.objects.filter(data_feed=self.data_feed, pk__in=self.link_ids)
        by_pk = {link.pk: link for link in links.select_related("collection", "data_feed")}

        for i, link_id in enumerate(self.link_ids):
            link = by_pk.get(link_id)
            if link is None:
                continue
            link = link.get_real_instance()
            if not link.is_due():
                logger.debug("Skipping collection %s (not due yet)", link.collection.slug)
                continue

            result, source_down = self._run(link.collection)
            if result.cancelled:
                # Whoever cancelled the run wanted the fetch to stop, as a job's does (ADR 0031 §11).
                # The collections not reached are still due: the feed's next wake-up runs them.
                return result.to_dict(), None
            rest = self.link_ids[i + 1 :]
            remainder = FeedTick(self.data_feed, rest, source_down) if rest else None
            return result.to_dict(), remainder

        return None, None

    def _run(self, collection):
        loader = self.data_feed.get_loader(collection)
        if self.source_down:
            return loader.record_not_attempted(f"not attempted: {self.source_down}"), self.source_down
        result = loader.run()
        return result, SourceDown(collection.name) if result.source_unavailable else None


def _turn(link):
    """Where a collection comes in its feed's tick. The due ones go least recently run first: one
    that kills its worker each time ends the tick there, and would otherwise keep those after it
    from ever running (ADR 0071). Those not due come before them, passed over in the first task."""
    last_run = link.last_run_at.timestamp() if link.last_run_at else 0
    return link.get_real_instance().is_due(), last_run, link.pk


def _active_feed(data_feed_id):
    from georiva.sources.models import DataFeed

    data_feed = DataFeed.objects.filter(pk=data_feed_id, is_active=True).first()
    if data_feed is not None and data_feed.catalog_id is None:
        # Its catalog was deleted, and its collections with it: the feed and its schedule stay.
        logger.warning("Data feed %s has no catalog to fetch into: nothing run", data_feed_id)
        return None
    return data_feed
