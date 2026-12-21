"""The inputs behind a Derivation attempt's product (ADR 0030).

A Timeline follows what *triggered* an attempt. Inputs that went into the product
without triggering it are not in the chain; they are reached through
``DerivationLink`` lineage, which is what this page lists.
"""

from django.http import Http404
from django.shortcuts import render
from django.urls import reverse
from django.utils.translation import gettext as _

from georiva.organisations.ownership import scope_rows
from georiva.processing.models import DerivationAttemptFinished, DerivationLink


def attempt_inputs(request, event_id):
    attempt = scope_rows(request, DerivationAttemptFinished.objects.filter(pk=event_id)).first()
    if attempt is None:
        raise Http404("No such attempt.")

    inputs = []
    if attempt.produced_item_id is not None:
        links = DerivationLink.objects.filter(derived_item_id=attempt.produced_item_id).select_related(
            "source_item__collection"
        )
        inputs = [
            {"collection": link.source_item.collection.slug, "time": link.source_item.time_label} for link in links
        ]

    return render(
        request,
        "georivaprocessing/attempt_inputs.html",
        {
            "attempt": attempt,
            "inputs": inputs,
            "breadcrumbs_items": [
                {"url": reverse("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse("events_timeline", args=[attempt.correlation_id]), "label": _("Timeline")},
                {"url": None, "label": _("Inputs")},
            ],
            "header_title": _("Inputs"),
            "header_icon": "doc-full",
        },
    )
