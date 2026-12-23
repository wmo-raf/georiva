"""The site settings page, for the host organisation's site only.

Which site may be opened is decided by ``scoping.OrgNamedObjectMiddleware``. This
is the other half: the page offers no switch between sites, because a host has
one organisation, and an organisation one site.
"""

from wagtail.contrib.settings.views import EditView


class OrgScopedSettingEditView(EditView):
    """Claimed in ``config/urls.py``: the page takes no hook that could drop the switch."""

    def get_context_data(self, **kwargs):
        return {**super().get_context_data(**kwargs), "site_switcher": None, "site_for_header": None}
