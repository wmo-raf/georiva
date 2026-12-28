"""A product's preview page, under its Workflow tab (ADR 0066 §25).

One unit of the product as it would be published — its draft, if it has one —
computed up to a chosen step on ``georiva-processing`` and drawn on a MapLibre map
with its value range and unit, saying when it was read at reduced resolution. A
preview already made is shown at once; one not made yet is asked for, and the page
waits for it.

Previewing costs compute, so seeing a product is not enough. One rule says who may ask for
a preview, wait for it and read it (:func:`may_preview`): who may ``change`` products; and who
may ``add`` them, for the draft their own wizard is making.
"""

from __future__ import annotations

from django.contrib import messages
from django.core.exceptions import PermissionDenied
from django.http import Http404, HttpResponse, JsonResponse
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils.http import urlencode
from django.utils.translation import gettext as _
from django.views.decorators.http import require_GET

from georiva.processing import previews, products
from georiva.processing.workflows import run as workflow

from .product_page import WORKFLOW, get_org_product, may, output_facts, shell_context
from .steps import every_card, step_cards


def may_preview(request, product) -> bool:
    """Whether the request's user may run and read ``product``'s previews: the wizard's Preview step, the
    product's Preview page, and the addresses both read."""
    from .wizard import is_being_made

    return may(request.user, "change") or (may(request.user, "add") and is_being_made(request, product))


def _get_previewed(request, pk):
    """The organisation's product ``pk``, or 404; refused to who may not preview it."""
    product = get_org_product(request, pk)
    if not may_preview(request, product):
        raise PermissionDenied
    return product


def _choices(request, target):
    """The step and the unit the address names, each defaulting to the first: the output, the first unit."""
    cards = every_card(step_cards(target.graph, target.arguments, products.inputs(target)))
    result = workflow.result_node(target.graph)
    step = request.GET.get("step") or result or ""
    if step not in {card.node_id for card in cards}:
        raise Http404
    units = products.units(target)
    labels = [products.unit_label(unit) for unit in units]
    label = request.GET.get("unit") or (labels[0] if labels else "")
    unit = next((u for u, found in zip(units, labels, strict=True) if found == label), None)
    if units and unit is None:
        raise Http404
    return cards, (None if step == result else step), step, units, labels, unit, label


def preview_context(request, product, base_url):
    """The preview of ``product`` — as it would be published — at the step and unit ``request`` names,
    the page at ``base_url`` (its own under the Workflow tab, or the wizard's Preview step). A POST asks for
    it and answers with a redirect back; otherwise the page's context."""
    target = products.edited(product)
    cards, step, step_id, units, labels, unit, label = _choices(request, target)
    here = f"{base_url}?{urlencode({'step': step_id, 'unit': label})}"

    found, error = None, ""
    if unit is None:
        error = products.why_no_units(target)
    else:
        try:
            if request.method == "POST":
                if previews.request(product, unit, step).state == previews.RUNNING:
                    messages.success(request, _("The preview is being computed."))
                return redirect(here)
            found = previews.find(product, unit, step)
        except (workflow.UnknownProcess, ValueError) as e:
            error = str(e)

    titles = products.unit_titler(target)
    context = {
        "steps": _steps(product, target, cards, unit if not error else None, label, base_url),
        "step_id": step_id,
        "unit_choices": [(found_label, titles(u)) for u, found_label in zip(units, labels, strict=True)],
        "unit_labels": labels,
        "unit_label": label,
        "preview": found,
        "error": error,
        "draft": products.has_draft(product),
        "published": bool(product.published_digest),
        "max_width": previews.max_width(),
    }
    if found is not None:
        context["state_url"] = reverse("products_preview_state", args=[product.pk, found.key])
        if found.done:
            context["map"] = {
                "image": reverse("products_preview_image", args=[product.pk, found.key]),
                "corners": found.facts.get("corners"),
                "ramp": found.facts.get("ramp"),
            }
            if found.facts.get("has_areas"):
                context["map"]["areas"] = reverse("products_preview_areas", args=[product.pk, found.key])
            if found.facts.get("areas"):
                levels = [level["level"] for level in found.facts["areas"].get("levels") or []]
                context["map"]["levels"] = products.level_styles.shown(product.level_styles, levels)
                context["preview_areas"] = output_facts(found.facts["areas"], product.level_styles)[0]
    return context


def preview(request, pk):
    product = _get_previewed(request, pk)
    answer = preview_context(request, product, reverse("products_preview", args=[product.pk]))
    if not isinstance(answer, dict):
        return answer
    context = shell_context(
        request, product, WORKFLOW, trail=[{"url": None, "label": _("Preview")}], title=_("Preview")
    )
    context.update(answer)
    return render(request, "georivaprocessing/products/preview.html", context)


def _steps(product, target, cards, unit, label, base) -> list[dict]:
    """Each step to preview up to, its address and whether its preview is made yet: moving to
    one already made shows it at once, computing nothing."""
    result = workflow.result_node(target.graph)
    asked = [None if card.node_id == result else card.node_id for card in cards]
    seen = previews.states(product, unit, asked) if unit is not None else {}
    return [
        {
            "card": card,
            "state": seen.get(step, ""),
            "url": f"{base}?{urlencode({'step': card.node_id, 'unit': label})}",
        }
        for card, step in zip(cards, asked, strict=True)
    ]


@require_GET
def preview_state(request, pk, key):
    """Whether the preview ``key`` is made yet: what its page waits on."""
    product = _get_previewed(request, pk)
    try:
        found = previews.read(previews.Preview(key, product.organisation.slug))
    except ValueError as e:
        raise Http404 from e
    return JsonResponse({"state": found.state})


@require_GET
def preview_image(request, pk, key):
    """The preview's picture, from the organisation's own prefix of the ``previews`` bucket."""
    product = _get_previewed(request, pk)
    try:
        picture = previews.read_image(previews.Preview(key, product.organisation.slug))
    except ValueError as e:
        raise Http404 from e
    if picture is None:
        raise Http404
    response = HttpResponse(picture, content_type="image/png")
    response["Cache-Control"] = "private, max-age=3600"
    return response


@require_GET
def preview_areas(request, pk, key):
    """The preview's areas, a GeoJSON document, from the organisation's own prefix of the ``previews`` bucket."""
    product = _get_previewed(request, pk)
    try:
        document = previews.read_areas(previews.Preview(key, product.organisation.slug))
    except ValueError as e:
        raise Http404 from e
    if document is None:
        raise Http404
    response = HttpResponse(document, content_type="application/geo+json")
    response["Cache-Control"] = "private, max-age=3600"
    return response
