"""The draft beside a published product's live version (ADR 0066 §21)."""

from __future__ import annotations

import copy

from django.db import transaction

from ..workflows import run as workflow


def has_draft(product) -> bool:
    """Whether ``product`` has edits waiting to be published."""
    return product.draft is not None


def edited(product):
    """``product`` as it is once its draft is published: itself when it has none.

    A copy, never saved: only :func:`publish` makes a draft live.
    """
    if product.draft is None:
        return product
    shown = copy.copy(product)
    shown.graph = product.draft["graph"]
    shown.arguments = product.draft["arguments"]
    shown.variants = product.draft.get("variants", product.variants)
    shown.draft = None
    return shown


def lock(product) -> None:
    """Read ``product`` again and hold its row until the transaction ends: what is changed next is changed on
    what is stored now, not on what a request read before another one saved."""
    product.refresh_from_db(from_queryset=type(product).objects.select_for_update(no_key=True))


def edit(product, *, graph=None, arguments=None, variants=None) -> None:
    """Change ``product``'s workflow, its arguments or its variants (which arguments multiply its units).

    A product never published changes as it stands. A published one keeps
    running as it was published: the change goes into its draft, which a later
    change adds to, and which goes away when edited back to the live version. An
    edit made while the product is being published waits, then drafts beside the
    version that made live: its live version is written by :func:`publish` only.
    """
    with transaction.atomic():
        lock(product)
        current = edited(product)
        graph = current.graph if graph is None else graph
        arguments = current.arguments if arguments is None else arguments
        variants = (current.variants or {}) if variants is None else variants
        if not product.published_digest:
            product.graph, product.arguments, product.variants, product.draft = graph, arguments, variants, None
            product.save(update_fields=["graph", "arguments", "variants", "draft", "modified"])
            return
        if (graph, arguments, variants) == (product.graph, product.arguments, product.variants or {}):
            product.draft = None
        else:
            product.draft = {"graph": graph, "arguments": arguments, "variants": variants}
        product.save(update_fields=["draft", "modified"])


def discard_draft(product) -> None:
    """Drop ``product``'s draft: the live version is all there is again."""
    product.draft = None
    product.save(update_fields=["draft", "modified"])


def changed_since_published(product) -> bool:
    """Whether publishing ``product`` again changes it: it has a draft, or its live version changed
    otherwise than by a later version of a process it calls — which it follows by itself
    (:func:`follow_process_versions`)."""
    if not product.published_digest:
        return False
    if has_draft(product):
        return True
    try:
        return product.digest() != product.published_digest and not _only_versions_changed(product)
    except workflow.UnknownProcess:
        return True


def _only_versions_changed(product) -> bool:
    """Whether ``product``'s digest differs from its published one only because a process it calls has a
    later version: its graph, arguments and variants are as published."""
    if not product.published_digest or not product.published_versions:
        return False
    try:
        current = product.digest()
    except workflow.UnknownProcess:
        return False
    return current != product.published_digest and (
        product.digest(versions=product.published_versions) == product.published_digest
    )


#: The arguments saying when a product runs, and over how many periods each output reads.
_SCHEDULE = ("range", "days")
_LOOKBACK = "lookback"


def what_changed(product) -> list[str]:
    """What differs between ``product``'s live version and its draft, in words, in the order a product is set
    up: "Its steps", "When it runs", "The periods each output reads", "Its several values", "The values its
    steps take". With no draft, and a digest changed by a later version of a process it calls only, that."""
    if not has_draft(product):
        if _only_versions_changed(product):
            return ["A process it uses has a later version"]
        return []
    draft = edited(product)
    live_arguments, draft_arguments = product.arguments or {}, draft.arguments or {}
    found = []
    if draft.graph != product.graph:
        found.append("Its steps")
    if any(live_arguments.get(k) != draft_arguments.get(k) for k in _SCHEDULE):
        found.append("When it runs")
    if live_arguments.get(_LOOKBACK) != draft_arguments.get(_LOOKBACK):
        found.append("The periods each output reads")
    variants = set(product.variants or {}) | set(draft.variants or {})
    if (product.variants or {}) != (draft.variants or {}) or any(
        live_arguments.get(k) != draft_arguments.get(k) for k in variants
    ):
        found.append("Its several values")
    others = (set(live_arguments) | set(draft_arguments)) - set(_SCHEDULE) - {_LOOKBACK} - variants
    if any(live_arguments.get(k) != draft_arguments.get(k) for k in others):
        found.append("The values its steps take")
    return found
