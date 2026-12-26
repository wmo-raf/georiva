"""How products feed each other, both ways (ADR 0066 §23).

A product whose input is another product's output — made already, or to be made when
that product first runs — is an edge of the chain. The chain is built from an
organisation's products only: a dataset another organisation makes is data here, the
same as one a feed publishes. Items are linked by the engine's ``DerivationLink``.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from georiva.organisations.ownership import rows_of


def _makers(product) -> list:
    """The products of ``product``'s organisation whose output it reads, in its workflow's order,
    itself included when it reads what it makes."""
    from . import products

    found = []
    for entry in products.inputs(product):
        maker = entry.maker
        if maker is not None and maker.organisation_id == product.organisation_id and maker not in found:
            found.append(maker)
    return found


class _Edges:
    """Each product of an organisation and the products it reads the output of, each worked out once.

    ``instead`` stands in for the stored product with its pk: a draft, as it will be once published.
    """

    def __init__(self, organisation, instead=None):
        from .models import DerivedProduct

        self.products = {}
        for product in rows_of(organisation, DerivedProduct.objects.all()).order_by("name", "pk"):
            self.products[product.pk] = instead if instead is not None and instead.pk == product.pk else product
        self.reads = {pk: [maker.pk for maker in _makers(product)] for pk, product in self.products.items()}

    def upstream(self, pk) -> list[int]:
        return [maker for maker in self.reads.get(pk, []) if maker != pk and maker in self.products]

    def downstream(self, pk) -> list[int]:
        return [reader for reader, makers in self.reads.items() if reader != pk and pk in makers]

    def reachable(self, pk, step) -> list[int]:
        """Every product reached from ``pk`` by following ``step``, nearest first; not ``pk`` itself."""
        seen, waiting = [], list(step(pk))
        while waiting:
            current = waiting.pop(0)
            if current == pk or current in seen:
                continue
            seen.append(current)
            waiting.extend(step(current))
        return seen


def upstream(product) -> list:
    """The products ``product`` reads the output of: what it is derived from, one step up."""
    edges = _Edges(product.organisation)
    return [edges.products[pk] for pk in edges.upstream(product.pk)]


def downstream(product) -> list:
    """The products reading what ``product`` makes, or will make when it first runs: what uses it."""
    edges = _Edges(product.organisation)
    return [edges.products[pk] for pk in edges.downstream(product.pk)]


def readers(product) -> list:
    """:func:`downstream`, and the products whose draft only, not published yet, reads what ``product`` makes."""
    from . import products

    edges = _Edges(product.organisation)
    reading = set(edges.downstream(product.pk))
    for pk, other in edges.products.items():
        if pk != product.pk and products.has_draft(other) and product in _makers(products.edited(other)):
            reading.add(pk)
    return [other for pk, other in edges.products.items() if pk in reading]


def address_problem(product, changed) -> str:
    """Why ``product`` cannot become ``changed`` — itself, with another address name or output catalog — or
    ``""``. A product reading what it makes names it by both, and would be left reading nothing."""
    from . import products

    if (changed.slug, products.output_catalog(changed)) == (product.slug, products.output_catalog(product)):
        return ""
    found = readers(product)
    if not found:
        return ""
    names = ", ".join(reader.name for reader in found)
    verb = "reads" if len(found) == 1 else "read"
    return (
        f"{names} {verb} what {product.name} makes by its address name and catalog: they cannot change until "
        f"{'it is' if len(found) == 1 else 'those are'} deleted or changed to read something else"
    )


# ---- the whole chain ----------------------------------------------------------------


@dataclass
class ChainNode:
    """A dataset or a product in a chain. A dataset is ``collection`` (``None`` when its
    organisation can no longer read it); a product is ``product``, with the names of what it reads."""

    name: str
    product: object = None
    collection: object = None
    reads: list = field(default_factory=list)
    #: The product the chain was built from.
    current: bool = False


@dataclass
class Chain:
    """A product's chain, as stages left to right: the data it all starts from, then each product
    one stage after the last of what it reads."""

    stages: list


def chain(product) -> Chain:
    """What ``product`` is built on, back to the data, and what is built on it, onwards."""
    from . import products

    edges = _Edges(product.organisation)
    members = [
        *reversed(edges.reachable(product.pk, edges.upstream)),
        product.pk,
        *edges.reachable(product.pk, edges.downstream),
    ]

    data = {}
    nodes = {}
    for pk in members:
        member = edges.products[pk]
        reads = []
        for entry in products.inputs(member):
            maker = entry.maker
            if maker is not None and maker.pk in members and maker.pk != pk:
                reads.append(maker.name)
                continue
            key = entry.collection.pk if entry.collection is not None else entry.arguments.get("id")
            name = entry.collection.name if entry.collection is not None else str(entry.arguments.get("id"))
            data.setdefault(key, ChainNode(name=name, collection=entry.collection))
            reads.append(name)
        nodes[pk] = ChainNode(name=member.name, product=member, reads=reads, current=pk == product.pk)

    depth = {}

    def depth_of(pk, seen=()):
        if pk not in depth:
            above = [maker for maker in edges.upstream(pk) if maker in nodes and maker not in seen]
            depth[pk] = 1 + max((depth_of(maker, (*seen, pk)) for maker in above), default=0)
        return depth[pk]

    stages = [sorted(data.values(), key=lambda node: node.name)]
    for pk in members:
        at = depth_of(pk)
        while len(stages) <= at:
            stages.append([])
        stages[at].append(nodes[pk])
    for stage in stages[1:]:
        stage.sort(key=lambda node: (node.name, node.product.pk))
    return Chain(stages=[stage for stage in stages if stage])


# ---- cycles -------------------------------------------------------------------------


def cycle(product) -> list:
    """The products a cycle through ``product`` passes, ``product`` first, each reading the
    next and the last reading ``product`` — or ``[]`` when it closes none. ``product`` may be
    a draft as it will be once published (``products.edited``)."""
    if product.pk is None:
        return []
    edges = _Edges(product.organisation, instead=product)
    if product.pk in edges.reads.get(product.pk, []):
        return [product]

    def path_back(pk, seen):
        for maker in edges.upstream(pk):
            if maker == product.pk:
                return [pk]
            if maker in seen:
                continue
            seen.add(maker)
            found = path_back(maker, seen)
            if found:
                return [pk, *found]
        return []

    return [edges.products[pk] for pk in path_back(product.pk, {product.pk})]


def cycle_problem(product) -> str:
    """Why publishing ``product`` would close a cycle, in words, or ``""``."""
    found = cycle(product)
    if not found:
        return ""
    if len(found) == 1:
        return f"{product.name} reads what it makes: a product cannot be derived from its own output"
    steps = ", ".join(
        f"{reader.name} reads {made.name}" for reader, made in zip(found, [*found[1:], found[0]], strict=True)
    )
    return f"Publishing it would close a cycle: {steps}. A product cannot be derived from its own output"


# ---- items --------------------------------------------------------------------------


def made_from(item):
    """The Items ``item`` was made from, by collection and time."""
    from georiva.core.models import Item

    return (
        Item.objects.filter(derived_into__derived_item=item)
        .select_related("collection__catalog")
        .order_by("collection__name", "time", "pk")
        .distinct()
    )


def used_to_make(item):
    """The Items made from ``item``, by collection and time."""
    from georiva.core.models import Item

    return (
        Item.objects.filter(derivation_links__source_item=item)
        .select_related("collection__catalog")
        .order_by("collection__name", "time", "pk")
        .distinct()
    )


#: The most Items an Item's page lists either way; it says how many more there are.
ITEMS_SHOWN = 50


@dataclass
class ItemLineage:
    """What an Item's page says of where it came from and what came of it."""

    #: The product that made it, when one of its organisation's did.
    made_by: object
    made_from: list
    made_from_count: int
    used_to_make: list
    used_to_make_count: int

    def __bool__(self) -> bool:
        return bool(self.made_by or self.made_from_count or self.used_to_make_count)


def item_lineage(item) -> ItemLineage:
    """``item``'s product, the Items it was made from and those made from it, each list cut at
    :data:`ITEMS_SHOWN`. An Item of another organisation is listed, never linked: ``linked`` says which."""
    from . import products

    organisation_id = item.collection.catalog.organisation_id
    maker = products.producer_of(item.collection)
    if maker is not None and maker.organisation_id != organisation_id:
        maker = None

    def listed(found):
        shown = list(found[:ITEMS_SHOWN])
        for other in shown:
            other.linked = other.collection.catalog.organisation_id == organisation_id
        return shown, found.count()

    made_from_shown, made_from_count = listed(made_from(item))
    used_shown, used_count = listed(used_to_make(item))
    return ItemLineage(maker, made_from_shown, made_from_count, used_shown, used_count)
