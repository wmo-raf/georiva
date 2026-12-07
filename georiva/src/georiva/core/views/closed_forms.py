"""A viewset without Wagtail's default add and edit forms (#920).

Wagtail has a switch for a viewset's copy and inspect views and none for its
add and edit views, so this takes them out of everything the viewset hands
on: its routes, the URL names its remaining views build links from, and the
finder the rest of the admin asks for a row's edit address.

The addresses do not resolve, which refuses the instance admin as it does
everyone else. ``core/tests/test_no_default_forms.py`` holds the rule for the
models it lists.
"""

from django.http import Http404
from django.utils.functional import cached_property
from wagtail.admin.admin_url_finder import NullAdminURLFinder

#: The route names of the two default forms, on a ModelViewSet and a SnippetViewSet alike.
DEFAULT_FORM_ROUTE_NAMES = frozenset({"add", "edit"})


def _closed(request, *args, **kwargs):
    raise Http404


class _NoEditButtonMixin:
    """Wagtail's history view puts an Edit button in its header, with or without an address."""

    @cached_property
    def header_buttons(self):
        return [button for button in super().header_buttons if button.url]


class NoDefaultFormsViewSetMixin:
    """Mix in ahead of a ``ModelViewSet`` or ``SnippetViewSet``: no add view, no edit view."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.history_view_class = type(
            f"NoEdit{self.history_view_class.__name__}",
            (_NoEditButtonMixin, self.history_view_class),
            {},
        )

    def get_common_view_kwargs(self, **kwargs):
        # A view given no URL name offers no link: the listing has no Add
        # button and no Edit action, the other pages no way back to a form.
        return super().get_common_view_kwargs(**{"add_url_name": None, "edit_url_name": None, **kwargs})

    # Wagtail builds every route before this can drop two, and building a form
    # view needs the form fields a viewset without forms does not declare.
    add_view = property(lambda self: _closed)
    edit_view = property(lambda self: _closed)

    def get_urlpatterns(self):
        return [pattern for pattern in super().get_urlpatterns() if pattern.name not in DEFAULT_FORM_ROUTE_NAMES]

    @property
    def url_finder_class(self):
        # Usage listings, search results and the like ask this for a row's
        # edit address. There is none.
        return NullAdminURLFinder
