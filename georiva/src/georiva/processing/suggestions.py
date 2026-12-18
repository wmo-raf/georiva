"""Suggested products: the templates that fit a collection's data (ADR 0066 §19, §22).

A template's inputs say what data they fit (:class:`~.workflows.templates.Match`); a
collection is offered each template one of its active Variables fits, for that
Variable (:func:`suggestions`). Wherever the data is shown — the end of the feed wizard,
a feed's Derived products tab, the Collection page and the empty products listing — they
are shown a card per template (:func:`by_template`): what it fits there, and the
products already made from it.

A template is not offered again for a Variable a product made from it already reads
in that input: that product is listed as using the collection instead, and the
template's card stays while another Variable there fits it.
"""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlencode

from django.urls import reverse

from georiva.organisations.ownership import rows_of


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


@dataclass(frozen=True)
class SuggestedTemplate:
    """A template, suggested once for some collections: the Variables there it fits and no product made
    from it reads yet, best fit first, and the products already made from it for their data."""

    template: object
    input: object
    fits: tuple
    used_by: tuple = ()
    #: The collections it is suggested for: the wizard offers what fits them first.
    scope: tuple = ()

    #: How many of its fits the card names; the rest are counted.
    NAMED = 2

    @property
    def create_url(self) -> str:
        """The product wizard, started from the template, its input offering only the data that fits it."""
        query = {"template": self.template.id, "input": self.input.node, "fitting": "1"}
        if self.scope:
            query["scope"] = ",".join(str(pk) for pk in self.scope)
        return f"{reverse('products_new')}?{urlencode(query)}"

    @property
    def named(self) -> tuple:
        """The fits the card names, each starting the wizard with its Variable chosen."""
        return self.fits[: self.NAMED]

    @property
    def more(self) -> int:
        """How many fits it names none of."""
        return max(0, len(self.fits) - self.NAMED)

    def _label(self, fit) -> str:
        """``fit``'s Variable by name, its collection's beside it when another fit has the same name."""
        name = fit.variable.name
        if sum(1 for other in self.fits if other.variable.name == name) > 1:
            return f"{name} ({fit.collection.name})"
        return name

    @staticmethod
    def _title(fit) -> str:
        """Where ``fit``'s Variable is, in full: its catalog, collection and name."""
        return f"{fit.collection.catalog.name} › {fit.collection.name} › {fit.variable.name}"

    @property
    def named_fits(self) -> list[tuple]:
        """``(fit, label, title)`` of each fit the card names: told apart by their collections where two
        share a name, and in full on hover."""
        return [(fit, self._label(fit), self._title(fit)) for fit in self.named]

    @property
    def more_title(self) -> str:
        """The fits it names none of, in full, for its "and N more" on hover."""
        return "; ".join(self._title(fit) for fit in self.fits[self.NAMED :])


def collection_keys(collections) -> dict:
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


def _made_by_product(organisation) -> list:
    """``(product, template id, input node, Variable)`` of each input of each product of ``organisation``
    made from a template."""
    from georiva.processing import products
    from georiva.processing.models import DerivedProduct

    made = []
    for product in rows_of(organisation, DerivedProduct.objects.all()).exclude(template="").order_by("name"):
        for entry in products.inputs(product):
            if entry.variable is not None:
                made.append((product, product.template, entry.node_id, entry.variable))
    return made


def _made(organisation) -> set:
    """``(template id, input node, Variable pk)`` of each product of ``organisation`` made from a template."""
    return {(template, node, variable.pk) for _product, template, node, variable in _made_by_product(organisation)}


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
    keys = collection_keys(collections)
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


def by_template(collections, organisation, *, templates=None) -> list[SuggestedTemplate]:
    """:func:`suggestions` for ``collections``, a card per template: each Variable there it fits, in the
    order of ``collections``, and the products already made from it reading their data. A template
    every fitting Variable of which a product already reads is not suggested."""
    collections = list(collections)
    flat = suggestions(collections, organisation, templates=templates)
    if not flat:
        return []
    scope = tuple(collection.pk for collection in collections)
    held = {collection.pk for collection in collections}
    used: dict[str, list] = {}
    for product, template, _node, variable in _made_by_product(organisation):
        if variable.collection_id in held and product not in used.setdefault(template, []):
            used[template].append(product)
    grouped: dict[str, list] = {}
    for suggestion in flat:
        grouped.setdefault(suggestion.template.id, []).append(suggestion)
    found = [
        SuggestedTemplate(
            template=fits[0].template,
            input=fits[0].input,
            fits=tuple(fits),
            used_by=tuple(used.get(template_id, ())),
            scope=scope,
        )
        for template_id, fits in grouped.items()
    ]
    return sorted(found, key=lambda card: (card.template.name.lower(), card.template.id))


def fitting(slot, variable) -> bool:
    """Whether the template input ``slot`` is suggested for ``variable``."""
    if slot.match is None:
        return False
    collection = variable.collection
    return slot.match.fits(variable, collection, collection_keys([collection]).get(collection.pk, ()))


def suggestions_for(collection, organisation) -> list[Suggestion]:
    """The templates ``collection``'s data fits."""
    return suggestions([collection], organisation)
