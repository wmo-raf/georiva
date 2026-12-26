"""One account per person, told apart by email (ADR 0057 §4).

A grant and a membership both find a person by their exact email, and an address
two accounts share finds nobody. ``User.email`` is not unique in the database, so
the rule is kept here, where an account is made or its email changed.
"""

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.utils.translation import gettext_lazy as _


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


def email_is_taken(email: str, *, besides=None) -> bool:
    """Whether an account, active or not, other than ``besides`` has ``email`` (case aside)."""
    email = (email or "").strip()
    if not email:
        return False
    return get_user_model().objects.filter(email__iexact=email).exclude(pk=getattr(besides, "pk", None)).exists()


def refuse_taken_emails():
    """Have every form that saves an account refuse an email another has. Called once, at startup.

    Wagtail's Users and Account pages and Django's admin each bring a form of
    their own, and the Account page's cannot be replaced by a setting; all of them
    run the model's ``clean``. An account that already shares its email can still
    be saved while the email is left as it is.
    """
    User = get_user_model()
    stock_clean = User.clean

    def clean(self):
        stock_clean(self)
        stored = User.objects.filter(pk=self.pk).values_list("email", flat=True).first() if self.pk else None
        if stored is not None and stored.lower() == self.email.lower():
            return
        if email_is_taken(self.email, besides=self):
            # Any member reaches the Account page, so it does not say why.
            raise ValidationError({"email": _("This email cannot be used. Ask the instance admin if it is yours.")})

    User.clean = clean
