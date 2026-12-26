"""A feed's Collections tab: the collections it fills, to look at (ADR 0061 §2, amended).

One card per collection, each opening its Collection page. What a card says —
badges, how many Items and how recent, each Variable's colours — is the Catalogs
tree's own (``catalog_tree.py``), so the two cannot disagree. Nothing is changed
here: a collection is added, removed and set up in the feed's Settings, which the
tab's one button leads to. A derived product's output is not the feed's, even in
its catalog: the Derived products tab leads to those.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass

from django.shortcuts import render
from django.urls import path, reverse
from django.utils.translation import gettext as _

from georiva.core.models import Variable
from georiva.harvest.models import HarvestFeed
from georiva.organisations.ownership import scope_rows
from georiva.sources.views import _humanize_minutes

from .badges import Badge
from .catalog_tree import (
    collection_badges,
    in_tree_order,
    items_by_collection,
    latest_label,
    legend_label,
    with_styles,
)
from .collection_settings import collection_settings
from .feed_page import COLLECTIONS, shell_context
from .feed_settings import COLLECTION as COLLECTION_STEP
from .feed_settings import COLLECTIONS as COLLECTIONS_STEP
from .feed_settings import get_feed, settings_url, steps
from .feeds import PULL, PUSH

#: A card shows its Variables open up to this many; past it they are folded under their count.
OPEN_VARIABLES = 6


@dataclass
class VariableLine:
    name: str
    #: Its default style as a CSS gradient, or None; and what that says on hover.
    swatch: str | None
    swatch_label: str
    is_active: bool


@dataclass
class CollectionCard:
    name: str
    url: str
    badges: list[Badge]
    item_count: int
    latest: str
    latest_exact: str
    #: Its time resolution, and its own cadence where it is not the feed's.
    meta: list[str]
    variables: list[VariableLine]
    dimmed: bool

    @property
    def variables_open(self) -> bool:
        return len(self.variables) <= OPEN_VARIABLES


def collection_cards(request, feed, feed_cadence=None) -> list[CollectionCard]:
    """A card for each collection ``feed`` fills, in the Catalogs tree's order, in a fixed number of queries.
    ``feed_cadence`` is the cadence its header says, in minutes: a card repeats none that is the same."""
    collections = list(scope_rows(request, in_tree_order(feed.filled_collections())))
    ids = [collection.pk for collection in collections]
    items_of = items_by_collection(ids)
    variables_of = defaultdict(list)
    for variable in with_styles(Variable.objects.filter(collection_id__in=ids)):
        variables_of[variable.collection_id].append(variable)
    runs_every = {}
    if hasattr(feed, "collection_links"):
        runs_every = {
            collection_id: own or feed.interval_minutes
            for collection_id, own in feed.collection_links.values_list("collection_id", "interval_minutes")
        }

    cards = []
    for collection in collections:
        items = items_of.get(collection.pk, {})
        latest, latest_exact = latest_label(collection, items.get("newest_time"), items.get("newest_run"))
        meta = [collection.get_time_resolution_display()] if collection.time_resolution else []
        interval = runs_every.get(collection.pk)
        if interval and interval != feed_cadence:
            meta.append(_("every %s") % _humanize_minutes(interval))
        cards.append(
            CollectionCard(
                name=collection.name,
                url=reverse("collection_items_list", args=[collection.pk]),
                badges=collection_badges(collection),
                item_count=items.get("count", 0),
                latest=latest,
                latest_exact=latest_exact,
                meta=meta,
                variables=[_variable_line(variable) for variable in variables_of[collection.pk]],
                dimmed=not collection.is_active,
            )
        )
    return cards


def _variable_line(variable) -> VariableLine:
    style = variable.default_style
    return VariableLine(
        name=variable.name,
        swatch=(style.css_gradient() or None) if style else None,
        swatch_label=legend_label(variable, style),
        is_active=variable.is_active,
    )


def _offered_count(feed) -> int:
    """How many collections a pull feed's source offers that the feed does not fill yet."""
    real_feed = feed.get_real_instance() if hasattr(feed, "get_real_instance") else feed
    if not hasattr(real_feed, "collection_links") or isinstance(real_feed, HarvestFeed):
        return 0
    added = set(real_feed.collection_links.values_list("definition_key", flat=True))
    return sum(definition.key not in added for definition in type(real_feed).get_collection_definitions())


def _manage_url(request, feed) -> str:
    """The Settings step where the feed's collections are changed; Settings itself when it has none yet."""
    step = next((s for s in steps(request, feed) if s.slug in (COLLECTIONS_STEP, COLLECTION_STEP)), None)
    return step.url if step else settings_url(feed)


def feed_collections(request, pk, kind):
    feed = get_feed(request, kind, pk)
    may_manage = collection_settings.may_change(request.user)
    shell = shell_context(request, feed, COLLECTIONS)
    # How often it runs, as its header says it: its wake-ups can be more frequent. A push feed has none.
    cadence = getattr(shell["feed_page"].row.feed, "cadence_minutes", None)
    return render(
        request,
        "core/feeds/page/collections.html",
        {
            **shell,
            "feed": feed,
            "cards": collection_cards(request, feed, cadence),
            "manage_url": _manage_url(request, feed) if may_manage else None,
            "offered_count": _offered_count(feed) if may_manage else 0,
        },
    )


def urls() -> list:
    return [
        path("data-feeds/<int:pk>/collections/", feed_collections, {"kind": PULL}, name="data_feed_collections"),
        path("push-feeds/<int:pk>/collections/", feed_collections, {"kind": PUSH}, name="push_feed_collections"),
    ]
