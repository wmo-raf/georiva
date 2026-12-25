"""The forms behind granting on the Download access page (ADR 0057 §2, §4).

Dates, not times: an admin grants "until 30 June" or "for 2024", and the form
turns each date into the instant the grant reads. An end date lasts through
that day in the instance's timezone; a window covers whole UTC days, because
valid times are UTC.
"""

from datetime import UTC, datetime, time, timedelta

from django import forms
from django.contrib.auth import get_user_model
from django.contrib.auth.forms import BaseUserCreationForm
from django.db import transaction
from django.utils import timezone
from django.utils.translation import gettext_lazy as _

from georiva.accounts.emails import email_is_taken

from .models import AccessGroup, DataUserLink


class DataUserForm(BaseUserCreationForm):
    """A new Data user: an account with no membership (ADR 0057 §4).

    The account is instance-wide, so an email that already has one is refused
    here; grant to that account instead. Its username is its email, which is
    what a data user signs in with. Like a member, a data user is given their
    first password by the admin, out of band: there is no outgoing email (#257).
    """

    class Meta:
        model = get_user_model()
        fields = ["email", "first_name", "last_name"]

    def __init__(self, *args, organisation=None, created_by=None, **kwargs):
        self.organisation = organisation
        self.created_by = created_by
        super().__init__(*args, **kwargs)
        self.fields["email"].required = True

    def clean_email(self):
        email = self.cleaned_data["email"].strip()
        # Their email becomes their username, so neither may be taken.
        if email_is_taken(email) or get_user_model().objects.filter(username__iexact=email).exists():
            raise forms.ValidationError(_("That email already has an account. Grant to it instead."))
        return email

    @transaction.atomic
    def save(self, commit=True):
        user = super().save(commit=False)
        user.username = user.email.lower()
        user.save()
        DataUserLink.objects.create(
            organisation=self.organisation, user=user, created_account=True, added_by=self.created_by
        )
        return user


class AccessGroupForm(forms.ModelForm):
    """An Access group's name, unique within its organisation (ADR 0057 §2)."""

    class Meta:
        model = AccessGroup
        fields = ["name"]

    def __init__(self, *args, organisation=None, created_by=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.organisation = organisation or self.instance.organisation
        if self.instance.pk is None:
            self.instance.organisation = self.organisation
            self.instance.created_by = created_by

    def clean_name(self):
        name = self.cleaned_data["name"].strip()
        taken = AccessGroup.objects.filter(organisation=self.organisation, name__iexact=name)
        if taken.exclude(pk=self.instance.pk).exists():
            raise forms.ValidationError(_("This organisation already has a group with that name."))
        return name


class GrantForm(forms.Form):
    """Who a grant goes to (a person by exact email, or an Access group) and its limits."""

    email = forms.EmailField(label=_("Email"), required=False)
    group = forms.ModelChoiceField(label=_("Group"), queryset=AccessGroup.objects.none(), required=False)
    ends_on = forms.DateField(label=_("Ends after"), required=False, help_text=_("Empty: the grant does not end."))
    valid_from = forms.DateField(label=_("Valid times from"), required=False)
    valid_until = forms.DateField(label=_("Valid times until"), required=False)

    def __init__(self, *args, organisation=None, **kwargs):
        super().__init__(*args, **kwargs)
        # Only this organisation's groups: another's is "not one of the choices".
        self.fields["group"].queryset = AccessGroup.objects.filter(organisation=organisation)

    def clean_ends_on(self):
        day = self.cleaned_data["ends_on"]
        if day is not None and day < timezone.localdate():
            raise forms.ValidationError(_("The end date has already passed."))
        return day

    def clean(self):
        data = super().clean()
        start, end = data.get("valid_from"), data.get("valid_until")
        if start and end and start > end:
            raise forms.ValidationError(_("The window ends before it starts."))
        if "group" in self.errors:
            return data
        if bool(data.get("email")) == bool(data.get("group")):
            raise forms.ValidationError(_("Grant to one person or to one group."))
        return data

    @property
    def ends_at(self):
        """The first instant the grant no longer holds: midnight after its end date."""
        day = self.cleaned_data.get("ends_on")
        if day is None:
            return None
        return timezone.make_aware(datetime.combine(day + timedelta(days=1), time.min))

    @property
    def window(self) -> dict:
        """``valid_from`` / ``valid_until`` as the grant stores them, both inclusive."""
        start, end = self.cleaned_data.get("valid_from"), self.cleaned_data.get("valid_until")
        return {
            "valid_from": datetime.combine(start, time.min, tzinfo=UTC) if start else None,
            "valid_until": datetime.combine(end, time.max, tzinfo=UTC) if end else None,
        }
