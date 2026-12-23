"""Bulk actions, on the host organisation's rows only.

Wagtail serves every bulk action, over pages and snippets alike, from one route
that names its rows in the query string: ``?id=`` repeated, or ``?id=all`` for
the whole listing. No viewset or hook stands between it and the model's manager,
so it is scoped at the route.

The route is claimed here (see ``config/urls.py``), and every registered
action class runs with :class:`OrgScopedBulkActionMixin` in front of it. An action
or a model registered later is scoped the same way without being named.
"""

from django.apps import apps
from django.http import Http404
from django.shortcuts import redirect
from django.urls import path
from django.utils.translation import gettext as _
from wagtail.admin import messages
from wagtail.admin.views.bulk_action.registry import bulk_action_registry
from wagtail.models import Page

from .access import has_global_tier, may_change_org_object, scope_form_fields
from .claimed_routes import as_wagtail_serves_it
from .ownership import is_scopable, is_shared_reference, scope_rows

#: How a bulk action says "every row in the listing" rather than naming them.
ALL_IN_LISTING = "all"

#: Query parameters that arrive beside ``id=all`` without narrowing the listing: the
#: listing's own address is passed on whole, with ``childOf`` and ``next`` added.
#: Any other one is a search or a filter, which the action does not apply.
_NOT_A_FILTER = frozenset({"id", "childOf", "next", "p", "per_page", "ordering"})

#: The search, which page actions do apply.
_PAGE_SEARCH = frozenset({"q"})


class OrgScopedBulkActionMixin:
    """Narrows the rows a bulk action resolves, and the choices its form offers."""

    @property
    def acts_on_whole_listing(self):
        return ALL_IN_LISTING in self.request.GET.getlist("id")

    @property
    def listing_is_filtered(self):
        """Whether the listing shows fewer rows than the action would resolve from ``id=all``."""
        applied = _NOT_A_FILTER | _PAGE_SEARCH if issubclass(self.model, Page) else _NOT_A_FILTER
        return any(any(values) for name, values in self.request.GET.lists() if name not in applied)

    def dispatch(self, request, *args, **kwargs):
        if self.acts_on_whole_listing and self.listing_is_filtered:
            messages.error(
                request,
                _("A filtered listing cannot be selected whole. Select the rows on each page, or clear the filters."),
            )
            return redirect(self.next_url)
        return super().dispatch(request, *args, **kwargs)

    def get_queryset(self, model, object_ids):
        named = model._default_manager.filter(pk__in=object_ids)
        owned = scope_rows(self.request, named)
        if not self.acts_on_whole_listing and named.exclude(pk__in=owned.values("pk")).exists():
            raise Http404("Not every row named is this organisation's.")
        objects = super().get_queryset(model, owned.values("pk"))
        if has_global_tier(model):
            # Rows every organisation reads and only the instance admin changes.
            objects = [obj for obj in objects if may_change_org_object(self.request, obj)]
        return objects

    def get_form(self, *args, **kwargs):
        return scope_form_fields(self.request, super().get_form(*args, **kwargs))


def org_scoped_bulk_action(request, app_label, model_name, action):
    """Wagtail's bulk-action dispatcher, with the action's class scoped."""
    try:
        model = apps.get_model(app_label, model_name)
    except LookupError as e:
        raise Http404 from e
    action_class = bulk_action_registry.get_bulk_action_class(app_label, model_name, action)
    if action_class is None or not is_scopable(model):
        # A model that names no organisation has nobody whose rows could be acted on.
        raise Http404
    if not is_shared_reference(model):
        action_class = type(f"OrgScoped{action_class.__name__}", (OrgScopedBulkActionMixin, action_class), {})
    return action_class(request, model).dispatch(request)


def bulk_action_urlpatterns(admin_prefix):
    """The claim on Wagtail's one bulk-action route, under ``admin_prefix``."""
    return [
        path(
            f"{admin_prefix}bulk/<str:app_label>/<str:model_name>/<str:action>/",
            as_wagtail_serves_it(org_scoped_bulk_action),
            name="georiva_org_scoped_bulk_action",
        )
    ]
