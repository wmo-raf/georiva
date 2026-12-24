"""The operator's ``TIME_ZONE`` and ``LANGUAGE_CODE``: what the admin starts in (#1085).

They are not Django's settings of those names, which stay UTC and English:

- Django reads a datetime without a zone in its ``TIME_ZONE``. Data times are UTC, and
  code that leaves the zone off one, a plugin's included, would store or look for it hours
  away. The dataset pages and the APIs would also change what they answer.
- Wagtail keeps the language content is written in as a database row, made from
  ``LANGUAGE_CODE`` at the first migration. Another value later names a row that is not
  there.

So they apply where a person reads the admin and has not chosen their own under Account.
"""

import zoneinfo

from django.conf import settings
from django.utils import timezone, translation
from django.utils.functional import lazy
from django.utils.translation import get_language_info
from django.utils.translation import gettext as _


class AdminLocaleMiddleware:
    """Runs after authentication: it needs the user."""

    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        if not request.path.startswith(settings.GEORIVA_ADMIN_PATH_PREFIX):
            return self.get_response(request)
        zone = settings.GEORIVA_ADMIN_TIME_ZONE
        if request.user.is_authenticated and not hasattr(request.user, "wagtail_userprofile"):
            from wagtail.users.models import UserProfile

            # Wagtail asks the profile for the time zone, and takes TIME_ZONE for a user without
            # one. This one is for the request, and is not saved.
            request.user.wagtail_userprofile = UserProfile(user=request.user)
        with timezone.override(zoneinfo.ZoneInfo(zone)), translation.override(settings.GEORIVA_ADMIN_LANGUAGE):
            return self.get_response(request)


def use_admin_defaults():
    """Have Wagtail fall back to the operator's choices, and name them on the Account page. Called once, at startup."""
    from wagtail.admin.forms import account
    from wagtail.users.models import UserProfile

    def get_current_time_zone(profile):
        return profile.current_time_zone or settings.GEORIVA_ADMIN_TIME_ZONE

    UserProfile.get_current_time_zone = get_current_time_zone

    fields = account.LocalePreferencesForm.base_fields
    server_zone = lazy(lambda: settings.GEORIVA_ADMIN_TIME_ZONE, str)()
    fields["current_time_zone"].widget.attrs["data-w-locale-server-time-zone-param"] = server_zone

    def language_choices():
        name = get_language_info(settings.GEORIVA_ADMIN_LANGUAGE)["name_local"]
        server = ("", _("Use server language: %(language_name)s") % {"language_name": name})
        return [server, *account._get_language_choices()[1:]]

    fields["preferred_language"].choices = language_choices
