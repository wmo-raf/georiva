"""A derived product's page: an Object page (``core/views/object_page.py``; ADR 0066 §21).

Its header says what its card on the Derived products listing says — its name,
its status, its facts — and offers one action: Publish while it is a draft or
has a draft waiting, Resume while it is paused. Its tabs: Overview, Workflow,
Inputs & outputs, Runs and Settings (``settings.py``). Publishing, pausing,
discarding a draft and deleting are pages under a tab, each confirming before it
acts; so is a preview (``preview.py``), under Workflow.

Who may do what is Wagtail's model permissions on ``DerivedProduct`` (ADR 0066
§26): ``view`` to open anything here, ``add`` to create, ``change`` to change its
Settings, discard its draft and preview it, ``publish`` to publish, pause and
resume, ``delete`` to delete it, ``view_json`` to see its workflow's JSON.
Which product an address names goes through the tenancy dispatcher: another
organisation's is not found.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from django.contrib import messages
from django.core.exceptions import PermissionDenied
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy, ngettext
from django.views.decorators.http import require_POST
from wagtail.permission_policies import ModelPermissionPolicy

from georiva.core.models import Item
from georiva.core.views.object_page import ActivityRow, Fact, ObjectPage, Tab, activity
from georiva.core.views.object_page import shell_context as object_shell_context
from georiva.organisations.access import get_org_object_or_404
from georiva.processing import lineage, products
from georiva.processing.models import DerivationRun, DerivedProduct, ProductOutputPublished
from georiva.processing.workflows.templates import template_catalogue

from . import publishing
from .steps import step_cards

OVERVIEW, WORKFLOW, NEIGHBOURS, RUNS, SETTINGS = "overview", "workflow", "neighbours", "runs", "settings"

#: The icon of a derived product, on its card and its page.
ICON = "cogs"

# ---- who may ----------------------------------------------------------------------


def may(user, action: str) -> bool:
    """``view``, ``add``, ``change``, ``publish``, ``delete`` or ``view_json`` a derived product."""
    return ModelPermissionPolicy(DerivedProduct).user_has_permission(user, action)


def require(request, action: str) -> None:
    if not may(request.user, action):
        raise PermissionDenied


def get_product(request, pk, action="view"):
    """The organisation's product ``pk``, or 404; refused without permission to ``action`` it."""
    product = get_org_object_or_404(
        request, DerivedProduct.objects.select_related("organisation", "output_collection__catalog"), pk=pk
    )
    require(request, action)
    return product


# ---- its status -------------------------------------------------------------------


@dataclass(frozen=True)
class ProductStatus:
    """How a product is doing, as its card and its page's header show it. Ranked low is worse."""

    key: str
    label: str
    color: str
    icon: str
    rank: int


FAILING = ProductStatus("failing", gettext_lazy("Failing"), "critical", "cross", 10)
RUNNING = ProductStatus("running", gettext_lazy("Running"), "info", "spinner", 20)
LIVE = ProductStatus("live", gettext_lazy("Live"), "positive", "check", 30)
DRAFT = ProductStatus("draft", gettext_lazy("Draft"), "grey", "edit", 40)
PAUSED = ProductStatus("paused", gettext_lazy("Paused"), "grey", "no-view", 50)
STATUSES = [FAILING, RUNNING, LIVE, DRAFT, PAUSED]


def last_runs(product_list) -> dict:
    """The latest unit run of each product, by its engine type, in one query."""
    types = [p.engine_type for p in product_list]
    latest = {}
    for found in DerivationRun.objects.filter(engine_type__in=types).order_by("engine_type", "-modified"):
        latest.setdefault(found.engine_type, found)
    return latest


def status_of(product, last_run) -> ProductStatus:
    if product.state == DerivedProduct.State.DRAFT:
        return DRAFT
    if product.state == DerivedProduct.State.PAUSED:
        return PAUSED
    if last_run is not None and last_run.status == DerivationRun.Status.FAILED:
        return FAILING
    if last_run is not None and last_run.status in (DerivationRun.Status.PENDING, DerivationRun.Status.RUNNING):
        return RUNNING
    return LIVE


def run_mode_text(product) -> str:
    """When it runs, in words: "Once over 2026-01-01 → 2026-02-01"."""
    from georiva.processing import products

    from .forms import RangeForm

    if product.run_mode == DerivedProduct.RunMode.PER_ARRIVAL:
        arriving = products.arrival_collection(product)[0]
        count = products.lookback(product)
        if arriving is None:
            return str(product.get_run_mode_display())
        if count == 1:
            return _("For each period of %(name)s, as it arrives") % {"name": arriving.name}
        return _("For each period of %(name)s, as it arrives, over %(count)s periods up to it") % {
            "name": arriving.name,
            "count": count,
        }
    if product.run_mode == product.RunMode.PER_RUN:
        days = (product.arguments or {}).get(products.DAYS) or products.DEFAULT_DAYS
        return _("As each forecast run closes, for %(days)s days of it") % {"days": days}
    span = RangeForm.initial_from(product.arguments)
    if span:
        return _("Once over %(start)s → %(end)s") % {"start": span["start"], "end": span["end"]}
    return str(product.get_run_mode_display())


def template_name(product) -> str:
    if not product.template:
        return ""
    template = template_catalogue.get(product.template)
    return template.name if template else product.template


# ---- the shell ---------------------------------------------------------------------


def tabs(product) -> list[Tab]:
    return [
        Tab(OVERVIEW, _("Overview"), reverse("products_page", args=[product.pk])),
        Tab(WORKFLOW, _("Workflow"), reverse("products_workflow", args=[product.pk])),
        Tab(NEIGHBOURS, _("Inputs & outputs"), reverse("products_neighbours", args=[product.pk])),
        Tab(RUNS, _("Runs"), reverse("products_runs", args=[product.pk])),
        Tab(SETTINGS, _("Settings"), reverse("products_settings", args=[product.pk])),
    ]


@dataclass(kw_only=True)
class ProductPage(ObjectPage):
    product: object
    #: Its ⋯ menu's links: ``[(label, icon, url), …]``.
    menu: list


def product_page(request, product, active) -> ProductPage:
    last = last_runs([product]).get(product.engine_type)
    status = status_of(product, last)
    publisher = may(request.user, "publish")

    facts = [Fact(_("Runs"), run_mode_text(product))]
    outputs = list(products.output_collections(product))
    for collection in outputs:
        facts.append(
            Fact(
                _("Output"),
                f"{collection.catalog.name} › {collection.name}",
                url=reverse("collection_items_list", args=[collection.pk]),
            )
        )
    if product.template:
        facts.append(Fact(_("Made from"), template_name(product)))

    reason, tone = "", "critical"
    if products.has_draft(product):
        reason = _("A draft is waiting: the live version runs as published until you publish or discard it.")
        tone = "note"
    elif products.changed_since_published(product):
        reason, tone = _("Changed since it was published: publish it to apply the changes."), "note"
    elif status is FAILING:
        reason = _("Its last run failed: %(error)s") % {"error": last.error or _("no reason was recorded")}

    primary = None
    if publisher and (product.state == DerivedProduct.State.DRAFT or products.changed_since_published(product)):
        primary = {"label": _("Publish"), "url": reverse("products_publish", args=[product.pk]), "icon": "upload"}
    elif publisher and product.state == DerivedProduct.State.PAUSED:
        primary = {
            "label": _("Resume"),
            "url": reverse("products_resume", args=[product.pk]),
            "icon": "resubmit",
            "post": True,
        }

    menu = []
    if may(request.user, "change"):
        menu.append((_("Preview"), "view", reverse("products_preview", args=[product.pk])))
        if products.has_draft(product):
            menu.append((_("Discard draft"), "bin", reverse("products_discard", args=[product.pk])))
    if publisher and product.state == DerivedProduct.State.LIVE:
        menu.append((_("Pause"), "no-view", reverse("products_pause", args=[product.pk])))
    if outputs:
        output = reverse("collection_items_list", args=[outputs[0].pk])
        menu.append((_("Open its output"), "folder-open-inverse", output))
    if may(request.user, "delete"):
        menu.append((_("Delete"), "bin", reverse("products_delete", args=[product.pk])))

    page = ProductPage(
        product=product,
        name=product.name,
        icon=ICON,
        kind_label=_("Derived product"),
        status=status,
        inactive=status is PAUSED,
        tabs=tabs(product),
        url=reverse("products_page", args=[product.pk]),
        facts=facts,
        reason=reason,
        reason_tone=tone,
        primary=primary,
        menu=menu,
        menu_template="georivaprocessing/products/_menu.html" if menu else "",
    )
    return page.activate(active)


def shell_context(request, product, active, *, trail=(), title=None) -> dict:
    """What a template extending ``georivaprocessing/products/base.html`` needs."""
    page = product_page(request, product, active)
    parents = [
        {"url": reverse("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse("products_list"), "label": _("Derived products")},
    ]
    context = object_shell_context(page, parents=parents, trail=trail, title=title)
    context["product"] = product
    context["outputs"] = list(products.output_collections(product))
    context["may_change"] = may(request.user, "change")
    context["may_publish"] = may(request.user, "publish")
    return context


# ---- the tabs ----------------------------------------------------------------------


def _output_catalog(product):
    """Where its collections will be made, while none is."""
    if products.output_collections(product).exists():
        return None
    return products.output_catalog(product)


def _number(value) -> str:
    return "—" if value is None else f"{value:,.3f}".rstrip("0").rstrip(".")


def _value(value) -> str:
    """A value read from a field, as a person reads it: two decimals at most, thousands separated."""
    return "—" if value is None else f"{value:,.2f}".rstrip("0").rstrip(".")


def _km2(value) -> str:
    """An area in km²: whole square kilometres, thousands separated; a tenth below ten."""
    if value is None:
        return "—"
    return f"{value:,.0f}" if value >= 10 else f"{value:.1f}".rstrip("0").rstrip(".")


def output_facts(summary: dict) -> tuple[list[tuple[str, str]], str]:
    """``(facts, empty)``: an output's summary (ADR 0066 §15) as ``(label, value)`` pairs in words, and,
    when it holds nothing — no cell with a value, or no area at any level — that, in words. Areas say, per
    level, how many, how large and the most extreme value inside: the highest above a level, the lowest
    below one."""
    summary = summary or {}
    if "levels" in summary:
        facts = []
        above = summary.get("direction", "above") == "above"
        direction = _("Above") if above else _("Below")
        units = summary.get("units") or ""
        if units == "dimensionless":
            units = ""
        for level in summary.get("levels") or []:
            label = f"{direction} {_value(level.get('level'))} {units}".strip()
            if level.get("empty"):
                facts.append((label, _("no area")))
                continue
            count = level.get("polygons", 0)
            value = ngettext("%(n)s area, %(km2)s km²", "%(n)s areas, %(km2)s km²", count) % {
                "n": count,
                "km2": _km2(level.get("area_km2")),
            }
            extreme = level.get("max") if above else level.get("min")
            if extreme is not None:
                inside = _("highest inside") if above else _("lowest inside")
                value = f"{value}, {inside} {_value(extreme)} {units}".strip()
            facts.append((label, value))
        return facts, _("It holds no areas: no place is beyond any level.") if summary.get("empty") else ""
    if not summary:
        return [], ""
    if not summary.get("valid_cells"):
        return [], _("It holds no values: no cell of it has one.")
    facts = [
        (_("Lowest"), _number(summary.get("min"))),
        (_("Highest"), _number(summary.get("max"))),
        (_("Mean"), _number(summary.get("mean"))),
        (_("Cells with a value"), f"{summary['valid_cells']:,}"),
    ]
    return facts, ""


def overview(request, pk):
    product = get_product(request, pk)
    latest = ProductOutputPublished.objects.filter(product=product).order_by("-occurred_at").first()
    facts, empty = output_facts(latest.output_summary if latest else {})
    template = template_catalogue.get(product.template) if product.template else None
    return render(
        request,
        "georivaprocessing/products/overview.html",
        {
            **shell_context(request, product, OVERVIEW),
            "template": template,
            "template_label": template_name(product),
            "run_mode": run_mode_text(product),
            "latest": latest,
            "latest_facts": facts,
            "latest_empty": empty,
            "output_catalog": _output_catalog(product),
        },
    )


def workflow(request, pk):
    """The live version's steps; a draft's are on Settings, and either is previewed from here."""
    product = get_product(request, pk)
    return render(
        request,
        "georivaprocessing/products/workflow.html",
        {
            **shell_context(request, product, WORKFLOW),
            "steps": step_cards(product.graph, product.arguments, products.inputs(product)),
            "graph_json": json.dumps(product.graph, indent=2) if may(request.user, "view_json") else "",
            "has_draft": products.has_draft(product),
            "preview_url": reverse("products_preview", args=[product.pk]) if may(request.user, "change") else "",
        },
    )


def neighbours(request, pk):
    """Inputs & outputs: what it is derived from, what it makes, which products read that, and
    the whole chain it is part of (ADR 0066 §23)."""
    product = get_product(request, pk)
    inputs = products.inputs(product)
    for entry in inputs:
        maker = entry.maker
        entry.made_by = maker if maker is not None and maker.organisation_id == product.organisation_id else None
    return render(
        request,
        "georivaprocessing/products/neighbours.html",
        {
            **shell_context(request, product, NEIGHBOURS),
            "inputs": inputs,
            "used_by": lineage.downstream(product),
            "chain": lineage.chain(product),
            "output_catalog": _output_catalog(product),
        },
    )


#: Each unit run's outcome on the Runs tab, and its colour.
RUN_OUTCOMES = [
    (DerivationRun.Status.FAILED, gettext_lazy("Failed"), "critical"),
    (DerivationRun.Status.NOT_READY, gettext_lazy("Not ready"), "warning"),
    (DerivationRun.Status.RUNNING, gettext_lazy("Running"), "info"),
    (DerivationRun.Status.PENDING, gettext_lazy("Waiting"), "info"),
    (DerivationRun.Status.COMPLETED, gettext_lazy("Completed"), "positive"),
    (DerivationRun.Status.SKIPPED, gettext_lazy("Up to date"), "grey"),
]


def runs(request, pk):
    """Each unit's state and, for a failure, why (ADR 0066 §23)."""
    product = get_product(request, pk)
    labels = {value: (label, colour) for value, label, colour in RUN_OUTCOMES}
    here = reverse("products_runs", args=[product.pk])

    titles = products.unit_titler(product)

    def row(found):
        label, colour = labels.get(found.status, (found.get_status_display(), "grey"))
        details = [found.error] if found.error else []
        links = []
        output = reverse("item_preview", args=[found.produced_item_id]) if found.produced_item_id else ""
        if output:
            # The Item's own page: the output drawn, the product that made it and what it was made from.
            links.append((_("Its output and what it was made from"), output))
            links.append((_("Its history"), reverse("item_trace", args=[found.produced_item_id])))
        return ActivityRow(
            when=found.completed_at or found.modified,
            url=output or here,
            outcome=found.status,
            outcome_label=label,
            colour=colour,
            summary=titles(found.unit_key),
            details=details,
            links=links,
            number=str(found.attempts),
        )

    records = DerivationRun.objects.filter(engine_type=product.engine_type).order_by("-modified", "-pk")
    return render(
        request,
        "georivaprocessing/products/runs.html",
        {
            **shell_context(request, product, RUNS),
            "activity": activity(
                request,
                records,
                outcome_field="status",
                outcomes=[(value, label) for value, label, _colour in RUN_OUTCOMES],
                row=row,
                number_heading=_("Attempts"),
                date_field="modified",
            ),
        },
    )


# ---- publishing, pausing, resuming ---------------------------------------------------------


def publish(request, pk):
    """Validate the product — its draft, if it has one — say how many units will run and how many
    outputs are withdrawn, and publish it on confirmation (ADR 0066 §12).

    A fixed product runs as it is published (§9)."""
    product = get_product(request, pk, "publish")
    planned = publishing.planned(product)
    if request.method == "POST" and publishing.publish(request, planned):
        messages.success(request, _("%(name)s is published.") % {"name": product.name})
        return redirect("products_page", product.pk)

    return render(
        request,
        "georivaprocessing/products/publish.html",
        {
            **shell_context(
                request, product, OVERVIEW, trail=[{"url": None, "label": _("Publish")}], title=_("Publish")
            ),
            **planned.context(),
            "has_draft": products.has_draft(product),
        },
    )


def discard(request, pk):
    """Drop the product's draft, confirmed first; the live version is all there is again."""
    product = get_product(request, pk, "change")
    if not products.has_draft(product):
        return redirect("products_page", product.pk)
    if request.method == "POST":
        products.discard_draft(product)
        messages.success(request, _("The draft of %(name)s is discarded.") % {"name": product.name})
        return redirect("products_page", product.pk)
    return render(
        request,
        "georivaprocessing/products/discard.html",
        shell_context(
            request, product, OVERVIEW, trail=[{"url": None, "label": _("Discard draft")}], title=_("Discard draft")
        ),
    )


#: What deleting a product does with its outputs.
KEEP, RETRACT = "keep", "retract"


def delete(request, pk):
    """Delete the product, asking whether its outputs are kept as plain data or retracted (ADR 0066 §14)."""
    product = get_product(request, pk, "delete")
    error = ""
    readers = lineage.downstream(product)
    if request.method == "POST" and readers:
        error = _("It cannot be deleted while other products read what it makes.")
    elif request.method == "POST":
        choice = request.POST.get("outputs")
        if products.output_collections(product).exists() and choice not in (KEEP, RETRACT):
            error = _("Choose what happens to what it made.")
        else:
            name = product.name
            products.delete(product, keep_outputs=choice != RETRACT)
            messages.success(request, _("%(name)s is deleted.") % {"name": name})
            return redirect("products_list")
    return render(
        request,
        "georivaprocessing/products/delete.html",
        {
            **shell_context(request, product, OVERVIEW, trail=[{"url": None, "label": _("Delete")}], title=_("Delete")),
            "error": error,
            "readers": readers,
            "output_names": ", ".join(c.name for c in products.output_collections(product)),
            "output_count": Item.objects.filter(collection__in=products.output_collections(product)).count(),
            "keep": KEEP,
            "retract": RETRACT,
        },
    )


def pause(request, pk):
    """Stop the product running, its outputs kept; confirmed first."""
    product = get_product(request, pk, "publish")
    if request.method == "POST":
        try:
            products.pause(product)
        except ValueError as e:
            messages.error(request, str(e))
        else:
            messages.success(request, _("%(name)s is paused.") % {"name": product.name})
        return redirect("products_page", product.pk)
    return render(
        request,
        "georivaprocessing/products/pause.html",
        shell_context(request, product, OVERVIEW, trail=[{"url": None, "label": _("Pause")}], title=_("Pause")),
    )


@require_POST
def resume(request, pk):
    product = get_product(request, pk, "publish")
    try:
        products.resume(product)
    except ValueError as e:
        messages.error(request, str(e))
    else:
        messages.success(request, _("%(name)s is live again.") % {"name": product.name})
    return redirect("products_page", product.pk)
