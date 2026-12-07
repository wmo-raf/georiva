"""Settings tabs (ADR 0059): a Catalog, Collection or Variable is changed one concern at a time.

A **Settings tab** is a page of its own: one concern, one short form, one Save,
one address. The tabs of one object are joined by a tab strip, which is
navigation only — Wagtail's tabbed interface (one form across tabs, one Save)
is deliberately not used.

Two pieces:

- :class:`SettingsTab` — one tab. Declare ``slug``, ``label`` and ``fields``;
  the form is built from the model's own fields, so the tab accepts those
  fields and no others, and validates through the model's own cleaning —
  whose faults in fields the tab does not hold are not the tab's to raise
  (:class:`OwnFieldsForm`).
- :class:`SettingsArea` — one kind of object's settings: which object an
  address names (through the tenancy dispatcher), the permission that gates
  it, its tabs in strip order, and where a save returns to.

Adding a tab is a subclass listed in its area's ``tabs``; adding an area is a
subclass whose ``urls()`` are registered in ``core/wagtail_hooks.py``. A tab
that does not apply to an object (``applies_to``) is absent from its strip and
its address is "not found".
"""

from dataclasses import dataclass
from urllib.parse import urlencode

from django.contrib.contenttypes.models import ContentType
from django.core.exceptions import NON_FIELD_ERRORS, FieldDoesNotExist, PermissionDenied, ValidationError
from django.db import transaction
from django.forms.models import modelform_factory
from django.http import Http404
from django.shortcuts import redirect, render
from django.urls import path, reverse
from django.utils.translation import gettext_lazy as _
from wagtail.admin import messages
from wagtail.admin.forms import WagtailAdminModelForm
from wagtail.admin.utils import get_valid_next_url_from_request
from wagtail.log_actions import log
from wagtail.permission_policies import ModelPermissionPolicy

#: The key, in an admin log entry's data, naming the Settings tab a save came from: its slug.
#: Read back by :func:`tab_save_of`, the one reader of these keys.
SETTINGS_TAB_LOG_KEY = "settings_tab"
#: The key naming whose settings they were, where the History shown is not that object's own.
SETTINGS_OF_LOG_KEY = "settings_of"

#: Each model's area, by the model its tabs change: how a logged save finds its tab again.
_AREAS = {}


@dataclass(frozen=True)
class TabSave:
    """What an admin log entry says of a Settings tab's save."""

    #: What the tab is called now, in the reader's language.
    tab: str
    #: Whose settings they were, where the entry names it; else ``""``.
    of: str


def tab_save_of(entry) -> TabSave | None:
    """The Settings tab save an admin log entry records, or ``None`` when it records something else.

    The entry keeps the tab's slug, and its label is looked up here, as it is
    read: a History is in its reader's language, not its saver's. A slug no tab
    answers to any more — a tab since removed, or an entry written when the
    label itself was kept — is shown as it was written.
    """
    data = entry.data or {}
    named = data.get(SETTINGS_TAB_LOG_KEY)
    if not named:
        return None
    area = _AREAS.get(ContentType.objects.get_for_id(entry.content_type_id).model_class())
    tab = next((tab for tab in area.tabs if tab.slug == named), None) if area else None
    return TabSave(tab=str(tab.label) if tab else named, of=data.get(SETTINGS_OF_LOG_KEY, ""))


class OwnFieldsForm(WagtailAdminModelForm):
    """Every tab's form: a fault in a field the tab does not hold is not this tab's to raise.

    A model's ``clean()`` judges the whole object and reports each fault
    against the field at fault. When that field is another tab's or another
    surface's (a Collection's chunk override is its Timeseries tab's, a
    Variable's range the Styling surface's, its sources its feed's), this tab
    neither changed it nor can show it: the fault is left out, and a change on
    this tab is not blocked by it. Faults against the tab's own fields, and
    faults against no field, are reported as usual.

    A tab that needs a form of its own (``SettingsTab.form_class``) extends it.
    """

    def _update_errors(self, errors):
        if hasattr(errors, "error_dict"):
            kept = {
                field: messages
                for field, messages in errors.error_dict.items()
                if field == NON_FIELD_ERRORS or field in self.fields
            }
            if not kept:
                return
            errors = ValidationError(kept)
        super()._update_errors(errors)


class SettingsTab:
    """One concern of one object: a short form with its own address and its own Save."""

    #: The last segment of the tab's address.
    slug = ""
    #: What the strip calls it.
    label = ""
    #: The model fields this tab changes — these and no others, whatever is posted.
    fields = ()
    #: A sentence or two above the form, in the data manager's language.
    intro = ""
    #: Extends ``core/settings/tab.html``; override to explain a field beside it.
    template_name = "core/settings/tab.html"
    #: The form's base class. A tab whose fields need cleaning of their own extends :class:`OwnFieldsForm`.
    form_class = OwnFieldsForm
    #: Passed to the form factory: ``{field: widget}``, ``{field: label}``, ``{field: help text}``.
    widgets = None
    labels = None
    help_texts = None

    def __init__(self, area, obj):
        self.area = area
        self.object = obj

    @classmethod
    def applies_to(cls, obj) -> bool:
        """Whether ``obj`` has this tab at all. When not, it is off the strip and its address is not found."""
        return True

    @classmethod
    def surface_url(cls, obj) -> str | None:
        """The address of a surface that already exists and is this tab, or ``None`` for a tab with a form here.

        Such a tab is on the strip and its address among the tabs leads to the
        surface, which renders the strip itself (``SettingsArea.strip`` with its
        slug as ``active``) and keeps its own forms and saves.
        """
        return None

    def get_form_class(self):
        return modelform_factory(
            type(self.object),
            form=self.form_class,
            fields=list(self.fields),
            widgets=self.widgets,
            labels=self.labels,
            help_texts=self.help_texts,
        )

    def get_form(self, request):
        # A post of nothing is still a post: a tab of tick boxes with none ticked sends no field at all.
        return self.get_form_class()(request.POST if request.method == "POST" else None, instance=self.object)

    def save(self, request, form):
        """Write the tab's fields, and nothing else, with an admin log entry of the save."""
        model = type(self.object)
        with transaction.atomic():
            obj = form.save(commit=False)
            columns = [name for name in form.fields if not model._meta.get_field(name).many_to_many]
            obj.save(update_fields=[*columns, *_modified_field(model)])
            form.save_m2m()
            log(
                obj,
                "wagtail.edit",
                user=request.user,
                content_changed=form.has_changed(),
                data={
                    SETTINGS_TAB_LOG_KEY: self.slug,
                    "fields": list(form.changed_data),
                    **self.log_data(obj),
                },
            )
        return obj

    def log_data(self, obj) -> dict:
        """More to keep in the save's admin log entry. ``{SETTINGS_OF_LOG_KEY: name}`` names the object
        in a History that is not the object's own (a Variable's save, in its Collection's History)."""
        return {}

    def success_message(self, obj):
        return _("%(tab)s settings of %(object)s saved.") % {"tab": self.label, "object": self.area.title(obj)}

    def after_save(self, request, obj, form):
        """A response to give instead of returning to where the tab was launched from, or ``None``.

        For a save with a consequence that needs a question of its own.
        """
        return None

    def get_context(self, request, form) -> dict:
        """Extra template context, for a tab with a template of its own. ``form`` is the one being shown."""
        return {}


def _modified_field(model) -> list[str]:
    """``update_fields`` leaves a modification stamp alone unless it is named."""
    try:
        model._meta.get_field("modified")
    except FieldDoesNotExist:
        return []
    return ["modified"]


class SettingsArea:
    """The settings of one kind of object: its tabs, who may open them, and how its addresses name it."""

    #: The model the tabs change.
    model = None
    #: The model whose ``change`` permission gates the area. Defaults to ``model``.
    permission_model = None
    #: The tabs, in strip order.
    tabs = ()
    #: The address every tab sits under, with the kwargs that name the object.
    url_prefix = ""
    #: The tab route's name; the area's own address (which opens the first tab) is ``<url_name>_home``.
    url_name = ""
    icon = "cog"

    def __init__(self):
        _AREAS[self.model] = self

    # -- what a subclass says about its object ---------------------------------

    def get_object(self, request, **kwargs):
        """The object the address names, through the tenancy dispatcher, or 404."""
        raise NotImplementedError

    def url_kwargs(self, obj) -> dict:
        """The kwargs of ``url_prefix`` that name ``obj``."""
        raise NotImplementedError

    def home_url(self, obj) -> str:
        """Where a save returns to when the tab was not launched from somewhere else."""
        raise NotImplementedError

    def breadcrumbs(self, obj) -> list[dict]:
        """The trail down to the object; "Settings" is added after it."""
        raise NotImplementedError

    def title(self, obj) -> str:
        return str(obj)

    # -- what everything else asks of an area -----------------------------------

    def may_change(self, user) -> bool:
        """The one answer both the address and every link to it are gated by."""
        return ModelPermissionPolicy(self.permission_model or self.model).user_has_permission(user, "change")

    def tabs_for(self, obj) -> list[type[SettingsTab]]:
        return [tab for tab in self.tabs if tab.applies_to(obj)]

    def settings_url(self, obj, *, next_url="") -> str:
        """The area's address: it opens the object's first tab."""
        return _with_next(reverse(f"{self.url_name}_home", kwargs=self.url_kwargs(obj)), next_url)

    def tab_url(self, obj, slug, *, next_url="") -> str:
        surface = next((tab.surface_url(obj) for tab in self.tabs if tab.slug == slug), None)
        return _with_next(surface or reverse(self.url_name, kwargs={**self.url_kwargs(obj), "tab": slug}), next_url)

    def tab_links(self, obj, user, *, next_url="") -> dict[str, str]:
        """The address of each tab ``obj`` has, for a page that shows what the tabs change.

        Keyed by the tab's slug with ``_`` for ``-``, so a template can ask for
        ``links.forecast_retention``. Empty for a user the tabs would refuse, and
        without a tab that does not apply: a link is offered exactly when its
        address would open.
        """
        if not self.may_change(user):
            return {}
        return {
            tab.slug.replace("-", "_"): self.tab_url(obj, tab.slug, next_url=next_url) for tab in self.tabs_for(obj)
        }

    def strip(self, obj, *, active="", next_url="") -> list[dict]:
        """The tab strip: one entry per tab that applies to ``obj``.

        Rendered by ``core/settings/_tab_strip.html``. A surface that already
        exists and is a tab (``SettingsTab.surface_url``) renders the strip
        with its own slug as ``active``.
        """
        return [
            {"label": tab.label, "url": self.tab_url(obj, tab.slug, next_url=next_url), "active": tab.slug == active}
            for tab in self.tabs_for(obj)
        ]

    def urls(self) -> list:
        return [
            path(self.url_prefix, self.home_view, name=f"{self.url_name}_home"),
            path(f"{self.url_prefix}<slug:tab>/", self.tab_view, name=self.url_name),
        ]

    # -- the two views -----------------------------------------------------------

    def _resolve(self, request, kwargs):
        obj = self.get_object(request, **kwargs)
        if not self.may_change(request.user):
            raise PermissionDenied
        return obj

    def home_view(self, request, **kwargs):
        obj = self._resolve(request, kwargs)
        tabs = self.tabs_for(obj)
        if not tabs:
            raise Http404
        return redirect(self.tab_url(obj, tabs[0].slug, next_url=get_valid_next_url_from_request(request)))

    def tab_view(self, request, tab, **kwargs):
        obj = self._resolve(request, kwargs)
        tab_class = next((candidate for candidate in self.tabs_for(obj) if candidate.slug == tab), None)
        if tab_class is None:
            raise Http404
        next_url = get_valid_next_url_from_request(request)
        if tab_class.surface_url(obj):
            return redirect(self.tab_url(obj, tab, next_url=next_url))
        current = tab_class(self, obj)
        return_url = next_url or self.home_url(obj)

        form = current.get_form(request)
        if request.method == "POST" and form.is_valid():
            saved = current.save(request, form)
            messages.success(request, current.success_message(saved))
            return current.after_save(request, saved, form) or redirect(return_url)

        title = self.title(obj)
        return render(
            request,
            current.template_name,
            {
                "object": obj,
                "tab": current,
                "form": form,
                "settings_tabs": self.strip(obj, active=current.slug, next_url=next_url),
                "next_url": next_url,
                "cancel_url": return_url,
                "breadcrumbs_items": [
                    *self.breadcrumbs(obj),
                    {"url": None, "label": _("Settings — %(tab)s") % {"tab": current.label}},
                ],
                "header_title": _("%(tab)s settings — %(object)s") % {"tab": current.label, "object": title},
                "header_icon": self.icon,
                **current.get_context(request, form),
            },
        )


def _with_next(url, next_url):
    return f"{url}?{urlencode({'next': next_url}, safe='/')}" if next_url else url
