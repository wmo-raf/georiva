"""The Derived products listing: every product of the organisation as a card (ADR 0066 §21).

A card listing (``core/views/cards.py``): each card a product with its status,
when it runs and what it reads and makes, opening its page. With no product yet,
it says so and offers to start one from a template.
"""

from dataclasses import dataclass

from django.urls import reverse
from django.utils.functional import cached_property
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy
from wagtail.admin.views.generic.base import BaseListingView
from wagtail.admin.widgets import HeaderButton

from georiva.core.models import Collection
from georiva.core.views.cards import CardListingMixin, CardRow, ChipGroup, ChipOption, SortOption
from georiva.organisations.ownership import scope_rows
from georiva.processing import products
from georiva.processing.models import DerivedProduct

from . import suggested
from .product_page import ICON, STATUSES, last_runs, may, require, run_mode_text, status_of


@dataclass(kw_only=True)
class ProductRow(CardRow):
    product: object
    run_mode: str
    reads: list
    settings_url: str

    @property
    def output(self):
        """Its output collection: the first, when a variant makes several."""
        from georiva.processing import products

        return self.product.output_collection or products.output_collections(self.product).first()


def _rows(request):
    found = list(
        scope_rows(request, DerivedProduct.objects.all()).select_related("organisation", "output_collection__catalog")
    )
    latest = last_runs(found)
    rows = []
    for product in found:
        status = status_of(product, latest.get(product.engine_type))
        reads = [
            entry.collection.name
            for entry in products.distinct_inputs(products.inputs(product))
            if entry.collection is not None
        ]
        rows.append(
            ProductRow(
                name=product.name,
                detail_url=reverse("products_page", args=[product.pk]),
                icon=ICON,
                status=status,
                label=_("Derived product"),
                is_inactive=product.state == DerivedProduct.State.PAUSED,
                search_texts=[product.slug, *reads],
                product=product,
                run_mode=run_mode_text(product),
                reads=reads,
                settings_url=reverse("products_settings", args=[product.pk]),
            )
        )
    return rows


class ProductIndexView(CardListingMixin, BaseListingView):
    paginate_by = 20
    page_title = gettext_lazy("Derived products")
    header_icon = ICON
    index_url_name = "products_list"
    index_results_url_name = "products_list_results"
    template_name = "georivaprocessing/products/listing.html"
    results_template_name = "georivaprocessing/products/listing_results.html"
    noun_plural = gettext_lazy("derived products")
    add_label = gettext_lazy("Start one from a template")

    chip_groups = [
        ChipGroup(
            param="state",
            label=gettext_lazy("Status"),
            all_label=gettext_lazy("Any status"),
            options=[ChipOption(status.key, status.label) for status in STATUSES],
            key_of=lambda row: row.status.key,
        ),
    ]
    sort_options = [
        SortOption("status", gettext_lazy("Status"), lambda row: (row.status.rank, row.name.casefold())),
        SortOption("name", gettext_lazy("Name A–Z"), lambda row: (row.name.casefold(), row.product.pk)),
    ]

    def dispatch(self, request, *args, **kwargs):
        require(request, "view")
        return super().dispatch(request, *args, **kwargs)

    def get_rows(self):
        return _rows(self.request)

    def get_context_data(self, **kwargs):
        context = super().get_context_data(**kwargs)
        # A first visit is not a dead end: with no product yet, what could be made from the
        # organisation's data is suggested (ADR 0066 §22).
        if not context["rows"] and not (self.is_searching or self.has_filters):
            organisation = getattr(self.request, "active_org", None)
            if organisation is not None and not scope_rows(self.request, DerivedProduct.objects.all()).exists():
                collections = scope_rows(self.request, Collection.objects.all()).order_by(
                    "catalog__name", "sort_order", "name"
                )
                context.update(suggested.context(self.request, collections, organisation))
        return context

    def get_add_url(self):
        return reverse("products_new") if may(self.request.user, "add") else None

    @cached_property
    def header_buttons(self):
        if not may(self.request.user, "add"):
            return []
        return [HeaderButton(label=_("New product"), url=reverse("products_new"), icon_name="plus")]

    def get_breadcrumbs_items(self):
        return [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": None, "label": _("Derived products")},
        ]


products_list = ProductIndexView.as_view()
products_list_results = ProductIndexView.as_view(results_only=True)
