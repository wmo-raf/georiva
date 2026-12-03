"""Granting access and looking after Data users (ADR 0057 §2, §4).

What the Data access page does when an org admin grants, revokes, finds or
creates a person, or resets a Data user's password. The views decide who may;
this module decides what happens, so another surface (a shell, a later API)
does the same.

A person is found by their exact email and nothing else: an admin never browses
or searches another organisation's people. There is one account per person
across the instance, so a grant to someone who already has an account, whoever
created it, lands on that account.
"""

from __future__ import annotations

from django.contrib.auth import get_user_model
from django.db import models, transaction

from .models import CreatedDataUser, DownloadGrant


def find_account(email: str):
    """The account whose email is exactly ``email`` (case aside), or ``None``.

    Never a partial match, and ``None`` when the address is ambiguous, so the
    answer reveals nothing beyond whether that one address has an account.
    """
    email = (email or "").strip()
    if not email:
        return None
    matches = list(get_user_model().objects.filter(email__iexact=email, is_active=True)[:2])
    return matches[0] if len(matches) == 1 else None


def data_users(organisation):
    """The people ``organisation`` looks after without their belonging to it.

    Everyone it has granted to, and everyone it created as a data user, less its
    own members (they need no grant). Someone who belongs to *another*
    organisation and holds this one's grant is listed: here they are a data user.
    """
    return (
        get_user_model()
        .objects.filter(
            models.Q(download_grants__organisation=organisation)
            | models.Q(created_as_data_user__organisation=organisation)
        )
        .exclude(organisation_memberships__organisation=organisation)
        .distinct()
        .order_by("email")
    )


def may_reset_password(organisation, user) -> bool:
    """Whether ``organisation``'s admins may set ``user``'s password (ADR 0057 §4).

    Only a data user's, and only one this organisation answers for: it holds
    one of its grants, or it created the account. Never anyone who belongs to
    an organisation (their own admins look after them) or the instance admin.
    """
    if user.is_superuser or user.is_staff or user.organisation_memberships.exists():
        return False
    return (
        DownloadGrant.objects.filter(organisation=organisation, user=user).exists()
        or CreatedDataUser.objects.filter(organisation=organisation, user=user).exists()
    )


@transaction.atomic
def grant(nodes, user, *, ends_at=None, valid_from=None, valid_until=None, created_by=None) -> list[DownloadGrant]:
    """One grant to ``user`` on each of ``nodes``, all made or none."""
    grants = []
    for node in nodes:
        field = type(node).__name__.lower()
        grants.append(
            DownloadGrant.objects.create(
                user=user,
                ends_at=ends_at,
                valid_from=valid_from,
                valid_until=valid_until,
                created_by=created_by,
                **{field: node},
            )
        )
    return grants
