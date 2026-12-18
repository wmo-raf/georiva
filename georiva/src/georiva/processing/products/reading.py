"""What a product reads, and who reads what it makes."""

from __future__ import annotations

from dataclasses import dataclass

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
    for product in DerivedProduct.objects.filter(organisation=organisation).select_related("output_catalog"):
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
    for product in DerivedProduct.objects.filter(organisation=organisation).select_related("organisation"):
        if any(entry.collection == collection for entry in inputs(product)):
            readers.append(product)
    return readers
