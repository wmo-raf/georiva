"""Product templates: ready-made products core and plugins offer (ADR 0066 §1, §5, §6).

A template never runs. Accepting one (``products.from_template``) copies its workflow
into a product the user owns, with the datasets and arguments the user chose; a later
version of the template changes no product already made from it.

Where templates come from is a convention, not a list, like processes: core's own
(:data:`CORE_MODULES`), and each plugin's ``product_templates`` module, found the way
``api_urls`` and ``web_app`` are (ADR 0028, ADR 0039). Such a module lists its
templates in ``TEMPLATES``; a workflow is openEO JSON, inline or read from a file
beside the module with :func:`workflow_file`. A plugin whose module will not import,
or whose template takes an id already taken, loses that template only, and is logged.

**Inputs.** A template names the ``load_collection`` steps a user fills with a dataset
(:class:`TemplateInput`): accepting it writes the chosen collection and Variable into
that step, and the unit it reads in.

**Dependencies.** An input may read what a product made from another template makes
(``made_by``: an anomaly reads a normal). The wizard offers the organisation's products
made from that template, or walks through making one first, and wires it in.

**Suggestions.** An input may say what data it fits (:class:`Match`); the templates a
collection's data fits are listed by ``processing.suggestions`` (ADR 0066 §22).
"""

from __future__ import annotations

import copy
import importlib
import json
import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

logger = logging.getLogger(__name__)

#: Core's own templates, read when the catalogue is first used.
CORE_MODULES = ("georiva.processing.product_templates",)

#: The module a plugin publishes to contribute templates, and the list in it.
TEMPLATES_MODULE = "product_templates"
TEMPLATES_ATTRIBUTE = "TEMPLATES"


@dataclass(frozen=True)
class Match:
    """What data a template's input is suggested for (ADR 0066 §19, §22).

    Each field given must hold, and holds when the Variable or its collection has one of
    its values; a field left empty asks nothing. A Match asking nothing matches nothing:
    a template is suggested only for data it says it fits.

    Core's templates match on what the data is — ``standard_names`` with
    ``time_statistics``, ``statistic_windows`` and ``cadences`` — so a pushed or harvested
    collection is offered them as a plugin's is. A plugin's own template may instead name
    the collections its feed declares, as ``"<feed app label>/<definition key>"``.
    """

    #: CF standard names, any of (``Variable.standard_name``).
    standard_names: tuple = ()
    #: ``Variable.time_statistic`` values, any of (ADR 0051).
    time_statistics: tuple = ()
    #: ``Variable.statistic_window`` values, any of; ``""`` is an instantaneous value's.
    statistic_windows: tuple = ()
    #: ``Collection.time_resolution`` values, any of.
    cadences: tuple = ()
    #: Whether the collection holds forecasts; ``None`` asks nothing.
    forecast: bool | None = None
    #: A plugin's own collections: ``"<app label of its feed model>/<definition key>"``, any of.
    collections: tuple = ()
    #: Also the field a derived product writes, whatever its standard name (an anomaly, an SPI): one
    #: value per place — not areas, not a fit's several parameters. Whether it is a forecast still holds.
    products: bool = False

    def asks(self) -> bool:
        return bool(
            self.standard_names
            or self.time_statistics
            or self.statistic_windows
            or self.cadences
            or self.forecast is not None
            or self.collections
            or self.products
        )

    def fits(self, variable, collection, collection_keys=()) -> bool:
        """Whether ``variable`` of ``collection`` is data this input may read. ``collection_keys``:
        the collection's ``"<app label>/<definition key>"`` of each feed that declared it."""
        if not self.asks():
            return False
        if self.forecast is not None and collection.is_forecast != self.forecast:
            return False
        if self.products and collection.derived_by:
            return writes_one_field(collection)
        checks = [
            (self.standard_names, variable.standard_name),
            (self.time_statistics, variable.time_statistic),
            (self.statistic_windows, variable.statistic_window),
            (self.cadences, collection.time_resolution),
        ]
        if any(wanted and value not in wanted for wanted, value in checks):
            return False
        return not self.collections or bool(set(self.collections) & set(collection_keys))


def writes_one_field(collection) -> bool:
    """Whether the product writing ``collection`` writes one field per place and time: not areas (a
    vector result), not the several parameters of a fit (a result along bands)."""
    from georiva.processing.products import producer_of
    from georiva.processing.workflows import run as workflow

    from .processes import Kind, process_registry

    product = producer_of(collection)
    if product is None:
        return False
    node = workflow.nodes(product.graph).get(workflow.result_node(product.graph) or "", {})
    entry = process_registry.get(node.get("process_id", ""))
    return entry is not None and entry.produces == Kind.RASTER and not entry.bands


@dataclass(frozen=True)
class TemplateInput:
    """A dataset the user chooses: which ``load_collection`` step of the workflow reads it."""

    #: The id of the ``load_collection`` node in the template's workflow.
    node: str
    #: What the wizard calls it ("Daily rainfall").
    label: str
    help: str = ""
    #: What data it is suggested for; ``None``: it is never suggested, only chosen.
    match: Match | None = None
    #: The id of the template whose product's output this input reads: a product, not a dataset, is chosen.
    made_by: str = ""
    #: Other ``load_collection`` steps that read the same data, over another range (an anomaly's
    #: baseline): filled with it when the template is accepted, without asking again. Each is a
    #: dataset of the product of its own, and may be changed apart on the product's Settings.
    also: tuple = ()

    @property
    def nodes(self) -> tuple:
        """Every step it fills: its own, then those reading the same data."""
        return (self.node, *self.also)


@dataclass(frozen=True)
class ProductTemplate:
    """A ready-made product: its workflow, the datasets it reads, suggested arguments and run mode."""

    #: Unique across core and every plugin, ``<source>:<name>`` by convention (``core:mean-over-range``).
    id: str
    name: str
    #: What the product shows, in plain words, and why it is useful.
    summary: str
    #: The openEO process graph; copied, never shared, by each product made from it.
    workflow: dict = field(repr=False)
    inputs: list = field(default_factory=list)
    #: Suggested values of the workflow's parameters, changed in the wizard.
    arguments: dict = field(default_factory=dict)
    run_mode: str = "fixed"
    #: Arguments sized by the grid of the data read, filled over ``arguments`` when a product is made from it:
    #: ``{name: (cells, power)}`` — ``cells`` cells of the first input's grid, in km (power 1) or km²
    #: (power 2). Left as ``arguments`` says where the grid cannot be told.
    per_cell: dict = field(default_factory=dict)
    #: Arguments decided by what the first input's Variable is, filled over ``arguments`` (and under what
    #: the person gives) when a product is made from it: ``(variable) -> {name: value}`` — a day's total of
    #: an amount, the highest of a temperature.
    from_input: Callable | None = field(default=None, repr=False)
    #: Which list-valued arguments are variants, and what each becomes (``DerivedProduct.variants``):
    #: the template decides, not the user (ADR 0066 §10).
    variants: dict = field(default_factory=dict)
    #: How the output is shown: ``output_variable`` (its slug; the first input's when absent),
    #: ``name`` (its Variable's name; its collection's when absent),
    #: ``slug`` (the address name the wizard suggests; from the product's name when absent),
    #: ``statistic``: what one value is over time (ADR 0051) — ``"instant"`` or ``[statistic, window]`` —
    #: over what its workflow gives (``products.output_statistic``),
    #: and ``styles``: how each output Variable is drawn when first made, by band (``""`` for one field) —
    #: ``{"stops": [[value, colour], …]}``, ``{"colours": […]}`` over the first field or ``{"diverging": […]}``
    #: about zero, with ``"amounts"``: the hint for an output that is a total instead — over what the result's
    #: process says (ADR 0066 §14; ``products.display``).
    display: dict = field(default_factory=dict)

    def graph(self) -> dict:
        """A copy of the workflow, for a product to own."""
        return copy.deepcopy(self.workflow)

    @property
    def requires(self) -> list[str]:
        """The ids of templates this one needs a product of (an anomaly needs a normal)."""
        return sorted({i.made_by for i in self.inputs if i.made_by})

    def input(self, node: str) -> TemplateInput | None:
        """The input that fills step ``node``: its own, or one it reads the same data as."""
        return next((i for i in self.inputs if node in i.nodes), None)

    def filled(self, chosen: dict) -> dict:
        """``chosen`` (a dataset by input step) with each step that reads the same data given it too."""
        filled = dict(chosen)
        for entry in self.inputs:
            if entry.node in chosen:
                for node in entry.also:
                    filled.setdefault(node, chosen[entry.node])
        return filled


def workflow_file(module_file: str, name: str) -> dict:
    """The workflow in the JSON file ``name``, beside the module whose ``__file__`` is ``module_file``."""
    return json.loads((Path(module_file).parent / name).read_text())


class TemplateCatalogue:
    """Every template core and the installed plugins offer, by id. Discovered on first use."""

    def __init__(self):
        self._templates: dict[str, ProductTemplate] = {}
        self._discovered = False
        self._lock = threading.Lock()

    def _add_module(self, module) -> None:
        for template in getattr(module, TEMPLATES_ATTRIBUTE, None) or []:
            if not isinstance(template, ProductTemplate):
                logger.error("%s: %r is not a ProductTemplate", module.__name__, template)
            elif template.id in self._templates:
                logger.error("%s: template id %r is already taken", module.__name__, template.id)
            else:
                self._templates[template.id] = template

    def _discover(self) -> None:
        if self._discovered:
            return
        with self._lock:
            if self._discovered:
                return
            from django.conf import settings

            from georiva.core.plugins import import_plugin_module

            for name in CORE_MODULES:
                self._add_module(importlib.import_module(name))
            for plugin in getattr(settings, "GEORIVA_PLUGIN_NAMES", []) or []:
                module = import_plugin_module(plugin, TEMPLATES_MODULE, logger, "product templates")
                if module is not None:
                    self._add_module(module)
            self._discovered = True

    def all(self) -> list[ProductTemplate]:
        """Every template, by name."""
        self._discover()
        return sorted(self._templates.values(), key=lambda t: (t.name.lower(), t.id))

    def get(self, template_id: str) -> ProductTemplate | None:
        self._discover()
        return self._templates.get(template_id)


#: The templates the admin offers.
template_catalogue = TemplateCatalogue()
