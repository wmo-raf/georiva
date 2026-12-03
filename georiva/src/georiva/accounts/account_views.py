"""The ``/account/`` area (ADR 0057 §4): sign in, see your grants, keep your keys.

For Data users first, who have no membership and so no admin, and for members
too. Everything here is about the signed-in person and is looked up by
``request.user`` alone, never by the host's organisation: a person's grants come
from every organisation that made one, and their keys carry no organisation at
all. That is why none of it goes through the tenancy dispatcher, and why it is
served the same on every host.

Sign-in and password change are Django's own views, kept for what they already
get right: ``LoginView`` only follows a ``next`` that is safe and on this host,
and ``PasswordChangeView`` re-keys the current session after the change, so every
other session of the user's stops being accepted on its next request.
"""

from django.contrib import messages
from django.contrib.auth import views as auth_views
from django.contrib.auth.decorators import login_required
from django.shortcuts import redirect, render
from django.urls import reverse_lazy
from django.utils.translation import gettext as _
from django.views.decorators.http import require_POST

from georiva.downloads.models import DownloadGrant

from .forms import ApiKeyCreateForm
from .models import ApiKey
from .views import own_key

account_login_required = login_required(login_url=reverse_lazy("account:login"))


class SignInView(auth_views.LoginView):
    template_name = "accounts/account/login.html"
    redirect_authenticated_user = True
    next_page = reverse_lazy("account:home")


class SignOutView(auth_views.LogoutView):
    next_page = reverse_lazy("account:login")


class PasswordChangeView(auth_views.PasswordChangeView):
    template_name = "accounts/account/password_change.html"
    success_url = reverse_lazy("account:home")
    login_url = reverse_lazy("account:login")

    def dispatch(self, request, *args, **kwargs):
        if not request.user.is_authenticated:
            return auth_views.redirect_to_login(request.get_full_path(), self.login_url)
        return super().dispatch(request, *args, **kwargs)

    def form_valid(self, form):
        response = super().form_valid(form)
        messages.success(self.request, _("Your password has been changed. Your other sessions are signed out."))
        return response


def held_grants(user):
    """Every grant ``user`` holds, across all organisations, each marked ``ended`` or not.

    Grants held through an Access group are listed too; ``grant.group`` names it.

    Ended grants stay listed, so a person can see that access they had has run
    out rather than wonder where it went.
    """
    grants = list(
        DownloadGrant.objects.held_by(user).select_related(
            "organisation",
            "group",
            "catalog",
            "collection__catalog",
            "variable__collection__catalog",
        )
    )
    live = set(DownloadGrant.objects.filter(pk__in=[g.pk for g in grants]).live().values_list("pk", flat=True))
    for grant in grants:
        grant.ended = grant.pk not in live
    return grants


@account_login_required
def home(request):
    """The person's grants and keys; a POST mints a key.

    As on the admin's key panel, a new secret is rendered into this response and
    nowhere else: it is shown once and reloading loses it.
    """
    new_secret = None
    form = ApiKeyCreateForm()

    if request.method == "POST":
        form = ApiKeyCreateForm(request.POST)
        if form.is_valid():
            new_key, new_secret = ApiKey.objects.mint(
                user=request.user,
                name=form.cleaned_data["name"],
                expires_at=form.cleaned_data["expires_at"],
            )
            form = ApiKeyCreateForm()
            messages.success(request, _("'%s' created. Copy it now — it is shown once.") % new_key.name)

    return render(
        request,
        "accounts/account/home.html",
        {
            "grants": held_grants(request.user),
            "memberships": request.user.organisation_memberships.select_related("organisation"),
            "keys": ApiKey.objects.filter(user=request.user).order_by("-created"),
            "form": form,
            "new_secret": new_secret,
        },
    )


@require_POST
@account_login_required
def key_revoke(request, pk):
    """Retire one of the person's own keys. Somebody else's is reported as absent."""
    key = own_key(request, pk)
    key.revoke(by=request.user)
    messages.success(request, _("'%s' will no longer be accepted.") % key.name)
    return redirect("account:home")
