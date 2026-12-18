"""Products where the data is (ADR 0066 §22): what uses some collections, and what is suggested for them.

One context, drawn by the same partials in the four places that show it — the end of
the pull feed wizard, a feed's Derived products tab, the Collection page and the empty
products listing — and read from one list of suggestions (``processing.suggestions``).
"""

from dataclasses import dataclass

from django.shortcuts import render
from django.utils.translation import gettext as _

from georiva.organisations.access import get_org_object_or_404, require_active_org
from georiva.processing import products
from georiva.processing.models import DerivedProduct
from georiva.processing.suggestions import suggestions

from .product_page import last_runs, may, run_mode_text, status_of


@dataclass(frozen=True)
class UsingRow:
    """A product reading one of the collections, as its card shows it."""

    product: object
    status: object
    run_mode: str
    reads: list


def using(collections, organisation) -> list[UsingRow]:
    """The products of ``organisation`` reading any of ``collections``, by name."""
    wanted = {collection.pk for collection in collections}
    found = []
    for product in DerivedProduct.objects.filter(organisation=organisation).order_by("name", "pk"):
        reads = [entry.collection for entry in products.inputs(product) if entry.collection is not None]
        if any(collection.pk in wanted for collection in reads):
            found.append((product, reads))
    latest = last_runs([product for product, _reads in found])
    return [
        UsingRow(
            product=product,
            status=status_of(product, latest.get(product.engine_type)),
            run_mode=run_mode_text(product),
            reads=[collection.name for collection in reads],
        )
        for product, reads in found
    ]


@dataclass(frozen=True)
class MakerRow:
    """The product writing a collection, as the Collection page names it: what it is derived from."""

    product: object
    status: object
    reads: list


def maker(request, collection) -> MakerRow | None:
    """The product of the collection's organisation writing ``collection``, with the datasets it reads —
    to someone who may see products; ``None`` when no product writes it (ADR 0066 §23)."""
    product = products.producer_of(collection)
    if product is None or product.organisation_id != collection.catalog.organisation_id:
        return None
    if not may(request.user, "view"):
        return None
    reads = [entry.collection for entry in products.inputs(product) if entry.collection is not None]
    status = status_of(product, last_runs([product]).get(product.engine_type))
    return MakerRow(product=product, status=status, reads=reads)


def context(request, collections, organisation) -> dict:
    """What the partials draw for ``collections``: ``using_products`` (to someone who may see
    products), ``suggestions``, and ``may_add_product`` — whether each suggestion offers to create it."""
    collections = list(collections)
    return {
        "using_products": using(collections, organisation) if may(request.user, "view") else [],
        "suggestions": suggestions(collections, organisation),
        "may_add_product": may(request.user, "add"),
    }


def _feed(request, kind, pk):
    from georiva.ingestion.models import PushFeed
    from georiva.sources.models import DataFeed

    if kind == "push":
        feed = get_org_object_or_404(request, PushFeed, pk=pk)
        return feed, list(feed.collections().select_related("catalog"))
    from georiva.core.models import Collection

    feed = get_org_object_or_404(request, DataFeed, pk=pk)
    return feed, list(Collection.objects.filter(feed_links__data_feed=feed).select_related("catalog").distinct())


def feed_tab(request, pk, kind="pull"):
    """A feed's Derived products tab: the products reading its collections, then those suggested for them."""
    from georiva.core.views.feed_page import PRODUCTS, shell_context

    organisation = require_active_org(request)
    feed, collections = _feed(request, kind, pk)
    recipe_products = kind == "pull" and feed.derived_products.exists()
    return render(
        request,
        "georivaprocessing/suggestions/feed_tab.html",
        {
            **shell_context(request, feed, PRODUCTS),
            **context(request, collections, organisation),
            "feed": feed,
            # A feed set up before products were workflows may still have its plugin's (ADR 0066).
            "recipe_products": recipe_products,
            "suggested_title": _("Suggested for its data"),
        },
    )


def push_feed_tab(request, pk):
    return feed_tab(request, pk, kind="push")
