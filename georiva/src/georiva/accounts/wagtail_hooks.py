from django.urls import path, reverse
from django.utils.translation import gettext_lazy as _
from wagtail import hooks

from .views import api_key_revoke, api_keys


@hooks.register("register_admin_urls")
def register_api_key_urls():
    return [
        path("api-keys/", api_keys, name="api_keys"),
        path("api-keys/<int:pk>/revoke/", api_key_revoke, name="api_key_revoke"),
    ]


@hooks.register("register_account_menu_item")
def register_api_keys_account_item(request):
    """A link on the Account page, beside the person's other account settings.

    Not in Settings: the keys are a person's own credentials, not configuration
    of the organisation or the instance. Shown to everybody who reaches the
    admin at all, with no role gate — a key grants its holder exactly what they
    already have, so managing one's own keys is not an administrative act.
    """
    return {
        "url": reverse("api_keys"),
        "label": _("API keys"),
        "help_text": _("Keys that let your scripts and tools call the GeoRiva API as you."),
    }
