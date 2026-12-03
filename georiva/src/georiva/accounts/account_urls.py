"""``/account/``: where a person manages their own access, outside the admin (ADR 0057 §4).

Mounted in ``config/urls.py`` under the ``account`` namespace. Plain Django
session views on the public plane, so ``OrganisationMiddleware``'s admin guard
never sees them and a Data user, who has no membership to pass it, is answered
on every organisation's host: the session is instance-wide.
"""

from django.urls import path

from . import account_views

app_name = "account"

urlpatterns = [
    path("", account_views.home, name="home"),
    path("login/", account_views.SignInView.as_view(), name="login"),
    path("logout/", account_views.SignOutView.as_view(), name="logout"),
    path("password/", account_views.PasswordChangeView.as_view(), name="password_change"),
    path("keys/<int:pk>/revoke/", account_views.key_revoke, name="key_revoke"),
]
