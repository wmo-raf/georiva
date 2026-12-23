"""How the assets bucket policy in storage differs from the settings it is generated from (ADR 0057 §6).

A change of Download access is applied by a task after it commits, so storage
follows the settings a little later, or once a failed attempt has been repeated.
This module says where it does not follow them yet: to
the Download access page (:func:`not_applied`), to the Failures page
(:func:`record_not_applied`), and to a writer about to put a file under a
prefix that is to be denied (:func:`ensure_denied`).
"""

from __future__ import annotations

from dataclasses import dataclass, field

from django.conf import settings
from django.db import transaction

from georiva.core.models import Catalog, Collection

from .access import is_gated
from .bucket_policy import (
    apply_assets_policy,
    catalog_prefix,
    collection_prefix,
    prefixes_denied_in_storage,
    restricted_prefixes,
    variable_prefix,
)
from .models import AssetsPolicyNotApplied, AssetsPolicyState


def _not_covered(prefixes, by) -> list[str]:
    """Those of ``prefixes`` that no prefix in ``by`` holds."""
    by = tuple(by)
    return [prefix for prefix in prefixes if not prefix.startswith(by)] if by else list(prefixes)


def _applied_prefixes(state: AssetsPolicyState) -> list[str]:
    """The prefixes storage denies: those last put, or until a put has succeeded, those storage says it denies."""
    return state.applied_prefixes if state.applied_at else prefixes_denied_in_storage()


def node_prefix(node) -> str:
    """The key prefix holding a catalog's, collection's or variable's files."""
    if isinstance(node, Catalog):
        return catalog_prefix(node)
    return collection_prefix(node) if isinstance(node, Collection) else variable_prefix(node)


@dataclass(frozen=True)
class NotApplied:
    """The prefixes storage does not treat as the settings say. Falsy when there are none."""

    #: To be denied, and not denied yet.
    readable: list[str] = field(default_factory=list)
    #: No longer to be denied whole, and still blocked.
    blocked: list[str] = field(default_factory=list)
    error: str = ""

    def __bool__(self):
        return bool(self.readable or self.blocked)

    def around(self, node) -> NotApplied:
        """The part of it that bears on ``node``'s files."""
        own = node_prefix(node)

        def touching(prefixes):
            return [p for p in prefixes if p.startswith(own) or own.startswith(p)]

        return NotApplied(touching(self.readable), touching(self.blocked), self.error)


def not_applied(organisation=None) -> NotApplied:
    """What the policy in storage does not say yet, for one organisation or for all of them."""
    if settings.GEORIVA_STORAGE_BACKEND != "s3":
        return NotApplied()
    state = AssetsPolicyState.current()
    applied = _applied_prefixes(state)
    if organisation is not None:
        applied = [prefix for prefix in applied if prefix.startswith(f"{organisation.slug}/")]
    wanted = restricted_prefixes(organisation=organisation)
    return NotApplied(
        readable=_not_covered(wanted, by=applied),
        blocked=_not_covered(applied, by=wanted),
        error=state.error,
    )


def record_not_applied(error: Exception) -> None:
    """Record that the policy could not be put, for each organisation whose restrictions it leaves unapplied.

    Once per organisation while the failures last: an attempt is made every few
    minutes, and each would otherwise be another failure of the same thing.
    """
    from georiva.events.context import new_chain
    from georiva.events.recording import record
    from georiva.organisations.models import Organisation

    readable: dict[str, list[str]] = {}
    for prefix in not_applied().readable:
        readable.setdefault(prefix.split("/", 1)[0], []).append(prefix)
    organisations = list(Organisation.objects.filter(slug__in=readable)) or [None]

    with transaction.atomic():
        state = AssetsPolicyState.objects.select_for_update().filter(failing_since__isnull=False).first()
        if state is None:
            # Applied by another writer since.
            return
        for organisation in organisations:
            told = AssetsPolicyNotApplied.objects.filter(
                organisation=organisation, occurred_at__gte=state.failing_since
            )
            if told.exists():
                continue
            with new_chain(organisation_id=organisation.pk if organisation else None):
                record(
                    AssetsPolicyNotApplied,
                    prefixes=readable.get(organisation.slug, []) if organisation else [],
                    error=str(error),
                )


def ensure_denied(variables) -> None:
    """Make storage deny the gated ones among ``variables`` before a file of theirs is written.

    A collection made ``private`` a moment ago is denied by a task that may not
    have run yet. So the policy is put here when it does not cover them, and the
    caller writes nothing if that fails. Call it outside a transaction (see
    ``apply_assets_policy``).
    """
    if settings.GEORIVA_STORAGE_BACKEND != "s3":
        return
    gated = {variable_prefix(variable) for variable in variables if is_gated(variable)}
    if gated and _not_covered(gated, by=_applied_prefixes(AssetsPolicyState.current())):
        apply_assets_policy()
