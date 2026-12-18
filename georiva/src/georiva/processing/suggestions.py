"""Suggested products: the templates that fit a collection's data (ADR 0066 §19, §22).

A template's inputs say what data they fit (:class:`~.workflows.templates.Match`); a
collection is offered each template one of its active Variables fits, for that
Variable. One list, read wherever the data is shown: the end of the feed wizard, a
feed's Derived products tab, the Collection page and the empty products listing.

A template is not offered again for a Variable a product made from it already reads
in that input: that product is listed as using the collection instead.
"""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlencode

from django.urls import reverse


@dataclass(frozen=True)
class Suggestion:
    """A template the data of one Variable fits, read by one of its inputs."""

    template: object
    input: object
    variable: object

    @property
    def collection(self):
        return self.variable.collection

    @property
    def create_url(self) -> str:
        """The product wizard, started from the template with this Variable chosen for the input."""
        query = urlencode({"template": self.template.id, "input": self.input.node, "variable": self.variable.pk})
        return f"{reverse('products_new')}?{query}"


def _collection_keys(collections) -> dict:
    """Each collection's ``"<feed app label>/<definition key>"``, of every feed that declared it."""
    from georiva.sources.models import DataFeedCollectionLink

    keys: dict[int, set] = {}
    links = (
        DataFeedCollectionLink.objects.filter(collection__in=collections)
        .exclude(definition_key="")
        .select_related("data_feed__polymorphic_ctype")
    )
    for link in links:
        app_label = link.data_feed.polymorphic_ctype.app_label
        keys.setdefault(link.collection_id, set()).add(f"{app_label}/{link.definition_key}")
    return keys


def _made(organisation) -> set:
    """``(template id, input node, Variable pk)`` of each product of ``organisation`` made from a template."""
    from georiva.processing import products
    from georiva.processing.models import DerivedProduct

    made = set()
    for product in DerivedProduct.objects.filter(organisation=organisation).exclude(template=""):
        for entry in products.inputs(product):
            if entry.variable is not None:
                made.add((product.template, entry.node_id, entry.variable.pk))
    return made


def suggestions(collections, organisation, *, templates=None) -> list[Suggestion]:
    """Every template one of ``collections``' active Variables fits, for ``organisation``.

    In the order of ``collections``, then by template name and Variable. ``templates``:
    those to match, every installed one by default.
    """
    from georiva.core.models import Variable
    from georiva.processing.workflows.templates import template_catalogue

    collections = list(collections)
    if templates is None:
        templates = template_catalogue.all()
    offered = [(t, i) for t in templates for i in t.inputs if i.match is not None and i.match.asks()]
    if not collections or not offered:
        return []
    keys = _collection_keys(collections)
    made = _made(organisation)
    variables: dict[int, list] = {}
    found = (
        Variable.objects.filter(collection__in=collections, is_active=True)
        .select_related("collection__catalog")
        .order_by("sort_order", "name", "pk")
    )
    for variable in found:
        variables.setdefault(variable.collection_id, []).append(variable)

    found = []
    for collection in collections:
        held = variables.get(collection.pk, [])
        for template, slot in sorted(offered, key=lambda pair: (pair[0].name.lower(), pair[0].id)):
            for variable in held:
                if (template.id, slot.node, variable.pk) in made:
                    continue
                if slot.match.fits(variable, collection, keys.get(collection.pk, ())):
                    found.append(Suggestion(template, slot, variable))
    return found


def fitting(slot, variable) -> bool:
    """Whether the template input ``slot`` is suggested for ``variable``."""
    if slot.match is None:
        return False
    collection = variable.collection
    return slot.match.fits(variable, collection, _collection_keys([collection]).get(collection.pk, ()))


def suggestions_for(collection, organisation) -> list[Suggestion]:
    """The templates ``collection``'s data fits."""
    return suggestions([collection], organisation)
