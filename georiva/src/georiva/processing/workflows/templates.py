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
"""

from __future__ import annotations

import copy
import importlib
import json
import logging
import threading
from dataclasses import dataclass, field
from pathlib import Path

logger = logging.getLogger(__name__)

#: Core's own templates, read when the catalogue is first used.
CORE_MODULES = ("georiva.processing.product_templates",)

#: The module a plugin publishes to contribute templates, and the list in it.
TEMPLATES_MODULE = "product_templates"
TEMPLATES_ATTRIBUTE = "TEMPLATES"


@dataclass(frozen=True)
class TemplateInput:
    """A dataset the user chooses: which ``load_collection`` step of the workflow reads it."""

    #: The id of the ``load_collection`` node in the template's workflow.
    node: str
    #: What the wizard calls it ("Daily rainfall").
    label: str
    help: str = ""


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
    #: Which list-valued arguments are variants, and what each becomes (``DerivedProduct.variants``):
    #: the template decides, not the user (ADR 0066 §10).
    variants: dict = field(default_factory=dict)
    #: How the output is shown: ``output_variable`` (its slug; the first input's when absent),
    #: ``slug`` (the address name the wizard suggests; from the product's name when absent),
    #: and later its name, unit and styling (ADR 0066 §14).
    display: dict = field(default_factory=dict)
    #: The ids of templates this one needs a product of (an anomaly needs a normal).
    requires: list = field(default_factory=list)

    def graph(self) -> dict:
        """A copy of the workflow, for a product to own."""
        return copy.deepcopy(self.workflow)

    def input(self, node: str) -> TemplateInput | None:
        return next((i for i in self.inputs if i.node == node), None)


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
