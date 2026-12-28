"""What a product reads, and who reads what it makes."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass

from django.db import transaction
from django.db.models import Exists, OuterRef

from georiva.organisations.ownership import rows_of

from ..workflows import load
from ..workflows import run as workflow
from . import create, unit_list


@dataclass
class ProductInput:
    """One dataset a product reads: its ``load_collection`` step, and what that step finds."""

    node_id: str
    #: What the step says it reads, from the workflow ("The data to average"); may be "".
    description: str
    arguments: dict
    #: ``None`` when the organisation can no longer read it.
    collection: object = None
    variable: object = None
    problem: str = ""
    #: The product that writes it (or will, when it first runs), if one does.
    maker: object = None


def inputs(product) -> list[ProductInput]:
    """The datasets ``product`` reads, in its workflow's order."""
    found = []
    graph_nodes = workflow.nodes(product.graph)
    loads = workflow.load_nodes(product.graph, create._parameters_known(product.graph, product.arguments))
    for node_id, arguments in loads.items():
        entry = ProductInput(node_id, graph_nodes[node_id].get("description", ""), arguments)
        try:
            entry.collection = load.find_collection(product.organisation, arguments.get("id"))
            entry.variable = load.find_variable(entry.collection, arguments.get("bands"))
        except (load.CollectionNotFound, ValueError) as e:
            entry.maker = maker_of(product.organisation, arguments.get("id"))
            if entry.maker is not None and entry.maker != product:
                entry.problem = f"Made by {entry.maker.name} when it first runs"
            else:
                entry.problem = str(e)
        else:
            entry.maker = producer_of(entry.collection)
        found.append(entry)
    return found


def distinct_inputs(entries) -> list[ProductInput]:
    """``entries`` with each dataset once: several steps reading one collection (an index reading each band
    of a fit) are one dataset, said where it is first read."""
    seen, found = set(), []
    for entry in entries:
        collection = getattr(entry, "collection", None)
        maker = getattr(entry, "maker", None)
        if collection is not None:
            key = ("collection", collection.pk)
        elif maker is not None:
            key = ("maker", maker.pk)
        else:
            key = ("arguments", str(entry.arguments.get("id")))
        if key in seen:
            continue
        seen.add(key)
        found.append(entry)
    return found


def output_collections(product):
    """The collections ``product`` writes: one, or one per value of a variant making collections."""
    from georiva.core.models import Collection

    return Collection.objects.filter(derived_by=product.engine_type).select_related("catalog").order_by("pk")


def producer_of(collection):
    """The product writing ``collection``, or ``None``."""
    from ..models import DerivedProduct

    if collection is None:
        return None
    return DerivedProduct.for_origin(collection.derived_by or "")


def maker_of(organisation, collection_id):
    """The product of ``organisation`` that will write the collection ``collection_id`` names when it
    first runs — its output catalog and address name — or ``None``."""
    from ..models import DerivedProduct

    try:
        ref = load.CollectionRef.parse(collection_id)
    except load.CollectionNotFound:
        return None
    if ref.organisation not in (None, organisation.slug):
        return None
    for product in rows_of(organisation, DerivedProduct.objects.all()).select_related("output_catalog"):
        try:
            catalog = create.output_catalog(product)
        except (load.CollectionNotFound, ValueError):
            continue
        if catalog is not None and catalog.slug == ref.catalog and ref.collection in _output_slugs(product):
            return product
    return None


def _output_slugs(product) -> set[str]:
    return {unit_list.variant_collection(product, unit)[0] for unit in unit_list._variant_combinations(product)}


def readers_of(collection, organisation) -> list:
    """The products of ``organisation`` that read ``collection``: its direct neighbours downstream."""
    from ..models import DerivedProduct

    readers = []
    for product in rows_of(organisation, DerivedProduct.objects.all()).select_related("organisation"):
        if any(entry.collection == collection for entry in inputs(product)):
            readers.append(product)
    return readers


@dataclass
class MadeShapes:
    """A Variable of Shapes (ADR 0067) a product makes, and the Variable it is made from."""

    product: object
    source_variable: object
    variable: object


def shapes_made_from(collection) -> list[MadeShapes]:
    """The Shapes made straight from ``collection``: each Variable holding some, with the Variable of
    ``collection`` its product reads. An app offers them over the data they outline.

    Nothing on the output says what it outlines; its product does. A product reading several Variables of
    ``collection`` is left out, as which one its areas are of cannot be told. One that has made nothing yet is too.
    """
    from georiva.core.models import Asset, Variable
    from georiva.core.storage.asset_location import shapes_q

    made = []
    for product in readers_of(collection, collection.catalog.organisation):
        sources = {entry.variable.pk: entry.variable for entry in inputs(product) if entry.collection == collection}
        if len(sources) != 1:
            continue
        (source,) = sources.values()
        holding = Asset.objects.filter(shapes_q(), variable=OuterRef("pk"))
        variables = Variable.objects.filter(
            Exists(holding), collection__in=output_collections(product), is_active=True
        ).select_related("collection__catalog")
        made += [MadeShapes(product, source, variable) for variable in variables.order_by("pk")]
    return made


@dataclass
class Losing:
    """A product that loses something when collections are deleted: its outputs, or what it reads."""

    product: object
    collections: list


@dataclass
class LosingProducts:
    """The products a deletion takes something from, by what: its page names them (``_losing_products.html``)."""

    outputs: list[Losing]
    inputs: list[Losing]


def losing_with(collections, organisation) -> LosingProducts:
    """The products of ``organisation`` writing any of ``collections``, and those reading any, each with
    which. A product writing one and reading another is in both."""
    from ..models import DerivedProduct

    collections = list(collections)
    if not collections:
        return LosingProducts([], [])
    outputs, inputs_lost = {}, {}
    by_origin = {}
    for collection in collections:
        if collection.derived_by:
            by_origin.setdefault(collection.derived_by, []).append(collection)
    for product in rows_of(organisation, DerivedProduct.objects.all()).select_related("organisation"):
        if product.engine_type in by_origin:
            outputs[product.pk] = Losing(product, by_origin[product.engine_type])
        read = [entry.collection for entry in inputs(product) if entry.collection in collections]
        read = [c for c in read if c.derived_by != product.engine_type]
        if read:
            inputs_lost[product.pk] = Losing(product, list(dict.fromkeys(read)))
    return LosingProducts(list(outputs.values()), list(inputs_lost.values()))


@contextmanager
def pausing_those_losing(collections, organisation):
    """Delete ``collections`` inside: the live products losing one are paused in the same transaction, for
    they would fail at every run without it. They are kept, for the user to change and resume (ADR 0066 §14)."""
    from ..models import DerivedProduct

    losing = losing_with(collections, organisation)
    with transaction.atomic():
        for entry in [*losing.outputs, *losing.inputs]:
            product = entry.product
            product.refresh_from_db(fields=["state"])
            if product.state == DerivedProduct.State.LIVE:
                product.state = DerivedProduct.State.PAUSED
                product.save(update_fields=["state", "modified"])
        yield
