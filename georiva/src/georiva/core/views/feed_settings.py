"""A feed's Settings (ADR 0061): where everything set up through a feed is changed.

A feed's Settings tab is a strip of **steps** that follow its wizard, each with
its own address and Save, then what the wizard did not ask. The kinds' steps are
declared here, in :func:`steps`. A step's own page is drawn by its app's view, in a
template extending ``core/feeds/settings/base.html`` with :func:`settings_context`.

A step that covers many objects lists them, and each opens a **sub-page** under
the step: the object's own Settings tabs (the very ``SettingsTab`` its own page
uses, served through :class:`FeedFrame`), with the tabs only a feed has beside
them (:class:`FeedTab`). Whatever the feed set up — its Catalog, the Collections
in it and their Variables — is reached here; anything else is not found.
"""

from dataclasses import dataclass, field
from urllib.parse import urlencode, urlparse

from django.contrib import messages
from django.http import Http404
from django.shortcuts import redirect, render
from django.urls import path, reverse
from django.utils.translation import gettext as _

from georiva.core import feed_permissions
from georiva.core.models import Catalog, Collection, Variable
from georiva.organisations.access import get_org_object_or_404, is_org_admin

#: How a feed's kind is spelled in its Settings' addresses: a push feed is not a DataFeed.
PULL, PUSH = "pull", "push"

#: The steps' slugs.
UPSTREAM, VARIABLES, SCHEDULE = "upstream", "variables", "schedule"
CATALOG, COLLECTION, COLLECTIONS = "catalog", "collection", "collections"
FEED, FILE_FORMAT, DOWNLOAD_ACCESS = "feed", "file-format", "download-access"


# -- Which feed, and its addresses ---------------------------------------------


def url_kind(feed) -> str:
    from georiva.ingestion.models import PushFeed

    return PUSH if isinstance(feed, PushFeed) else PULL


def get_feed(request, kind, feed_pk):
    """The organisation's feed of ``kind`` numbered ``feed_pk``, or 404."""
    if kind == PUSH:
        from georiva.ingestion.push_feed_tabs import get_feed as get_push_feed

        return get_push_feed(request, feed_pk)
    if kind == PULL:
        from georiva.sources.models import DataFeed

        return get_org_object_or_404(request, DataFeed, pk=feed_pk)
    raise Http404


def _real(feed):
    return feed.get_real_instance() if url_kind(feed) == PULL else feed


def _is_harvest(feed) -> bool:
    from georiva.harvest.models import HarvestFeed

    return isinstance(feed, HarvestFeed)


def _kwargs(feed, **more):
    return {"kind": url_kind(feed), "feed_pk": feed.pk, **more}


def settings_url(feed) -> str:
    """The feed's Settings tab: it opens the first step."""
    return reverse("feed_settings", kwargs=_kwargs(feed))


def catalog_url(feed, tab="") -> str:
    if tab:
        return reverse("feed_settings_catalog_tab", kwargs=_kwargs(feed, tab=tab))
    return reverse("feed_settings_catalog", kwargs=_kwargs(feed))


def collection_url(feed, collection, tab="") -> str:
    if tab:
        return reverse("feed_settings_collection_tab", kwargs=_kwargs(feed, collection_pk=collection.pk, tab=tab))
    return reverse("feed_settings_collection", kwargs=_kwargs(feed, collection_pk=collection.pk))


def variable_url(feed, variable, tab="") -> str:
    kwargs = _kwargs(feed, collection_pk=variable.collection_id, variable_pk=variable.pk)
    if tab:
        return reverse("feed_settings_variable_tab", kwargs={**kwargs, "tab": tab})
    return reverse("feed_settings_variable", kwargs=kwargs)


def download_access_url(feed) -> str:
    return reverse("feed_settings_download_access", kwargs=_kwargs(feed))


# -- The steps -----------------------------------------------------------------


@dataclass
class Step:
    slug: str
    label: str
    url: str


def steps(request, feed) -> list[Step]:
    """The feed's Settings steps, in its wizard's order, then what the wizard did not ask (ADR 0061 §2)."""
    real = _real(feed)
    if url_kind(feed) == PUSH:
        found = [
            Step(CATALOG, _("Catalog"), catalog_url(feed)),
            Step(FEED, _("Feed"), reverse("push_feed_edit", args=[feed.pk])),
            Step(FILE_FORMAT, _("File format"), reverse("push_feed_file_format", args=[feed.pk])),
            Step(COLLECTIONS, _("Collections"), reverse("push_feed_settings_collections", args=[feed.pk])),
        ]
    elif _is_harvest(real):
        found = [
            Step(UPSTREAM, _("Upstream"), reverse("harvest_settings_upstream", args=[feed.pk])),
            Step(VARIABLES, variables_step_label(real), reverse("harvest_settings_variables", args=[feed.pk])),
            Step(SCHEDULE, _("Schedule"), reverse("data_feed_edit", kwargs={"pk": feed.pk})),
            Step(CATALOG, _("Catalog"), catalog_url(feed)),
        ]
        if real.collection is not None:
            found.append(Step(COLLECTION, _("Collection"), collection_url(feed, real.collection)))
    else:
        found = [
            Step(CATALOG, _("Catalog"), catalog_url(feed)),
            Step(FEED, _("Feed"), reverse("data_feed_edit", kwargs={"pk": feed.pk})),
            Step(COLLECTIONS, _("Collections"), reverse("data_feed_settings_collections", kwargs={"pk": feed.pk})),
        ]
    if feed.catalog_id is None:
        found = [step for step in found if step.slug not in (CATALOG, COLLECTION)]
    elif is_org_admin(request):
        found.append(Step(DOWNLOAD_ACCESS, _("Download access"), download_access_url(feed)))
    return found


def variables_step_label(harvest) -> str:
    """The Harvest wizard's own name for the step its Variables are chosen in."""
    return _("Maps and places") if harvest.is_store else _("Images and files")


def settings_context(request, feed, step, *, trail=(), title=None) -> dict:
    """What a step's page, or a page under one, needs: the feed's page shell with Settings
    current, and the strip of steps with ``step`` current. ``trail`` is the breadcrumbs past
    the step, for a page under one, the last with ``url`` None."""
    from .feed_page import SETTINGS, shell_context

    all_steps = steps(request, feed)
    current = next((s for s in all_steps if s.slug == step), None)
    if current is None:
        raise Http404
    crumbs = [{"url": current.url if trail else None, "label": _("Settings — %s") % current.label}, *trail]
    context = shell_context(request, feed, SETTINGS, trail=crumbs, title=title or current.label)
    context["feed_steps"] = [{"label": s.label, "url": s.url, "active": s.slug == step} for s in all_steps]
    context["feed"] = feed
    return context


def home(request, kind, feed_pk):
    """The Settings tab's own address: its first step."""
    feed = get_feed(request, kind, feed_pk)
    found = steps(request, feed)
    if not found:
        raise Http404
    return redirect(found[0].url)


# -- Objects under a step ------------------------------------------------------


@dataclass
class FeedTab:
    """A tab only a feed has, beside an object's own Settings tabs: its view draws it with the frame."""

    slug: str
    label: str
    #: ``view(request, feed, obj, frame)`` → a response.
    view: object
    #: ``applies(feed, obj)``: whether the object has the tab under this feed.
    applies: object = field(default=lambda feed, obj: True)
    #: Before the object's own tabs, or after them.
    first: bool = False


class FeedFrame:
    """Where an object's Settings tab is drawn under a feed (ADR 0061 §2–3): inside the feed's
    page, Settings current, with the object's tabs and the feed's own beside them."""

    template_name = "core/feeds/settings/base.html"
    next_url = ""

    def __init__(self, request, feed, area, obj, *, step, url, trail, name, extra_tabs=(), shared=(), page_url=""):
        self.request = request
        self.feed = feed
        self.area = area
        self.object = obj
        self.step = step
        #: ``url(slug)``: the address of the object's tab ``slug`` under the feed.
        self.url = url
        #: The breadcrumbs from the step down to the object.
        self.trail = list(trail)
        self.name = name
        self.extra_tabs = [tab for tab in extra_tabs if tab.applies(feed, obj)]
        self.shared = list(shared)
        #: The object's own page, where its data is looked at, when it has one.
        self.page_url = page_url

    def may_change(self, user):
        return self.area.may_change(user)

    def tab_url(self, slug):
        own = next((tab for tab in self.area.tabs if tab.slug == slug), None)
        surface = own.surface_url(self.object) if own else None
        if surface:
            # A surface of its own (Styling) opens at its own address, and comes back here (ADR 0061 §2).
            return f"{surface}?{urlencode({'next': self.url(self.first_tab())}, safe='/')}"
        return self.url(slug)

    def tabs(self) -> list[tuple[str, str]]:
        """(slug, label) of every tab, the feed's own in their places."""
        own = [(tab.slug, str(tab.label)) for tab in self.area.tabs_for(self.object)]
        before = [(tab.slug, tab.label) for tab in self.extra_tabs if tab.first]
        after = [(tab.slug, tab.label) for tab in self.extra_tabs if not tab.first]
        return [*before, *own, *after]

    def first_tab(self) -> str:
        return self.tabs()[0][0]

    def strip(self, active):
        return [{"label": label, "url": self.tab_url(slug), "active": slug == active} for slug, label in self.tabs()]

    def return_url(self, slug):
        # A save stays where it was made, saying so.
        return self.url(slug)

    def cancel_url(self):
        return next((s.url for s in steps(self.request, self.feed) if s.slug == self.step), settings_url(self.feed))

    def context(self, request, current):
        label = str(current.label) if current is not None else ""
        trail = [*self.trail, {"url": None, "label": label}] if label else self.trail
        return {
            **settings_context(request, self.feed, self.step, trail=trail, title=f"{label} — {self.name}"),
            "settings_object": {"name": self.name, "shared": self.shared, "page_url": self.page_url},
        }

    def serve(self, request, slug):
        """Draw the tab ``slug``: the feed's own, or one of the object's Settings tabs."""
        extra = next((tab for tab in self.extra_tabs if tab.slug == slug), None)
        if extra is not None:
            return extra.view(request, self.feed, self.object, self)
        return self.area.serve_tab(request, self.object, slug, self)

    def render(self, request, template, slug, context):
        """Draw the feed's own tab ``slug`` with ``template`` (which extends
        ``core/feeds/settings/base.html``) and ``context``."""
        tab = next(tab for tab in self.extra_tabs if tab.slug == slug)
        return render(
            request,
            template,
            {
                **self.context(request, tab),
                "settings_frame": self.template_name,
                "settings_tabs": self.strip(slug),
                "object": self.object,
                "editable": self.may_change(request.user),
                **context,
            },
        )


def _feed_catalog(feed):
    if feed.catalog_id is None:
        raise Http404
    return Catalog.objects.get(pk=feed.catalog_id)


def _collection_of(request, feed, collection_pk):
    """One of the Collections the feed set up: those in its catalog."""
    return get_org_object_or_404(
        request, Collection.objects.select_related("catalog"), pk=collection_pk, catalog_id=feed.catalog_id
    )


def _variable_of(request, feed, collection_pk, variable_pk):
    return get_org_object_or_404(
        request,
        Variable.objects.select_related("collection__catalog", "unit", "source_unit"),
        pk=variable_pk,
        collection_id=collection_pk,
        collection__catalog_id=feed.catalog_id,
    )


def also_used_by(feed, collection) -> list[str]:
    """The derived products reading ``collection`` (ADR 0061 §4, ADR 0066 §7): a change to it reaches them."""
    from georiva.processing.products import readers_of

    return sorted(product.name for product in readers_of(collection, collection.catalog.organisation))


def _collection_step(feed) -> str:
    return COLLECTION if _is_harvest(_real(feed)) else COLLECTIONS


def collection_frame(request, feed, collection) -> FeedFrame:
    from .collection_settings import collection_settings

    step = _collection_step(feed)
    # A harvest's one Collection is its step; a Collection among several is named under its step.
    trail = [] if step == COLLECTION else [{"url": collection_url(feed, collection), "label": collection.name}]
    return FeedFrame(
        request,
        feed,
        collection_settings,
        collection,
        step=step,
        url=lambda slug: collection_url(feed, collection, slug),
        trail=trail,
        name=collection.name,
        extra_tabs=COLLECTION_TABS,
        shared=also_used_by(feed, collection),
        page_url=reverse("collection_items_list", args=[collection.pk]),
    )


def variable_frame(request, feed, variable) -> FeedFrame:
    from .variable_settings import variable_settings

    real = _real(feed)
    if _is_harvest(real):
        # A harvest's Variables are its Images and files step's.
        step, trail = VARIABLES, []
    else:
        step = COLLECTIONS
        collection = variable.collection
        trail = [{"url": collection_url(feed, collection), "label": collection.name}]
    return FeedFrame(
        request,
        feed,
        variable_settings,
        variable,
        step=step,
        url=lambda slug: variable_url(feed, variable, slug),
        trail=[*trail, {"url": variable_url(feed, variable), "label": variable.name}],
        name=variable.name,
        extra_tabs=VARIABLE_TABS,
    )


def catalog_frame(request, feed, catalog) -> FeedFrame:
    from .catalog_settings import catalog_settings

    return FeedFrame(
        request,
        feed,
        catalog_settings,
        catalog,
        step=CATALOG,
        url=lambda slug: catalog_url(feed, slug),
        trail=[],
        name=catalog.name,
        extra_tabs=CATALOG_TABS,
    )


def _open_first(frame):
    return redirect(frame.url(frame.first_tab()))


def catalog_home(request, kind, feed_pk):
    feed = get_feed(request, kind, feed_pk)
    return _open_first(catalog_frame(request, feed, _feed_catalog(feed)))


def catalog_tab(request, kind, feed_pk, tab):
    feed = get_feed(request, kind, feed_pk)
    return catalog_frame(request, feed, _feed_catalog(feed)).serve(request, tab)


def collection_home(request, kind, feed_pk, collection_pk):
    feed = get_feed(request, kind, feed_pk)
    return _open_first(collection_frame(request, feed, _collection_of(request, feed, collection_pk)))


def collection_tab(request, kind, feed_pk, collection_pk, tab):
    feed = get_feed(request, kind, feed_pk)
    return collection_frame(request, feed, _collection_of(request, feed, collection_pk)).serve(request, tab)


def variable_frame_for(request, variable, next_url) -> FeedFrame | None:
    """The frame of ``variable`` under the feed ``next_url`` is an address in, when it is one of
    the variable's pages there: a page reached from a feed's Settings (Styling) keeps the feed's
    tabs, so a click on one does not leave the feed (ADR 0061 §2)."""
    from django.urls import Resolver404, resolve

    try:
        match = resolve(urlparse(next_url or "").path)
    except Resolver404:
        return None
    if match.url_name not in ("feed_settings_variable", "feed_settings_variable_tab"):
        return None
    if match.kwargs.get("variable_pk") != variable.pk:
        return None
    try:
        feed = get_feed(request, match.kwargs["kind"], match.kwargs["feed_pk"])
        # The variable is the feed's: the address names it under the feed's catalog.
        variable = _variable_of(request, feed, match.kwargs["collection_pk"], variable.pk)
    except Http404:
        return None
    return variable_frame(request, feed, variable)


def variable_home(request, kind, feed_pk, collection_pk, variable_pk):
    feed = get_feed(request, kind, feed_pk)
    return _open_first(variable_frame(request, feed, _variable_of(request, feed, collection_pk, variable_pk)))


def variable_tab(request, kind, feed_pk, collection_pk, variable_pk, tab):
    feed = get_feed(request, kind, feed_pk)
    return variable_frame(request, feed, _variable_of(request, feed, collection_pk, variable_pk)).serve(request, tab)


# -- The tabs only a feed has ----------------------------------------------------


def _catalog_identity(request, feed, catalog, frame):
    """What the wizard fixed about the catalog: shown, with why it cannot change (ADR 0061 §5)."""
    from georiva.ingestion.upload_wizard_views import _CATALOG_FORMAT_LABEL

    return frame.render(
        request,
        "core/feeds/settings/catalog_identity.html",
        "identity",
        {
            "catalog": catalog,
            "format_label": _CATALOG_FORMAT_LABEL.get(catalog.file_format, catalog.file_format),
        },
    )


def _collection_variables(request, feed, collection, frame):
    """A Collection's Variables, each opening its own sub-page under the feed."""
    from georiva.ingestion.derived_variables import is_direction, primary_source_name, read_derived

    def row(variable):
        derived = read_derived(variable)
        if derived:
            derived = {**derived, "is_direction": is_direction(derived["transform"])}
        return {
            "name": variable.name,
            "slug": variable.slug,
            "active": variable.is_active,
            "derived": derived,
            "source_name": primary_source_name(variable),
            "source_long_name": variable.source_long_name,
            "incoming": variable.source_unit.symbol if variable.source_unit_id else "",
            "unit": variable.unit.symbol if variable.unit_id else "",
            "url": variable_url(feed, variable),
        }

    variables = [
        row(v) for v in collection.variables.select_related("unit", "source_unit").order_by(*Variable.display_order())
    ]
    actions = []
    real = _real(feed)
    may_change = feed_permissions.may_change(request.user, feed)
    if may_change and url_kind(feed) == PUSH:
        actions.append({"label": _("Add from a sample file"), "url": reverse("push_feed_add_sample", args=[feed.pk])})
        actions.append(
            {
                "label": _("Add a derived variable"),
                "url": reverse("push_feed_settings_collections", args=[feed.pk]) + "#derived",
            }
        )
    elif may_change:
        link = real.collection_links.filter(collection=collection).first()
        definition = _definition_of(real, link)
        if link is not None and definition is not None and len(definition.variables) > 1:
            actions.append(
                {
                    "label": _("Choose variables"),
                    "url": reverse("definition_collection_vars_edit", kwargs={"feed_pk": feed.pk, "link_pk": link.pk}),
                }
            )
    return frame.render(
        request,
        "core/feeds/settings/collection_variables.html",
        "variables",
        {"variables": variables, "actions": actions},
    )


def _definition_of(real_feed, link):
    if link is None or not link.definition_key:
        return None
    return next((d for d in type(real_feed).get_collection_definitions() if d.key == link.definition_key), None)


def _pull_source(request, feed, collection, frame):
    from georiva.sources.views import collection_source_tab

    return collection_source_tab(request, feed, collection, frame)


def _has_source_link(feed, collection):
    return (
        url_kind(feed) == PULL
        and not _is_harvest(_real(feed))
        and feed.collection_links.filter(collection=collection).exists()
    )


def _harvest_mapping(request, feed, variable, frame):
    from georiva.harvest.settings_views import variable_mapping_tab

    return variable_mapping_tab(request, _real(feed), variable, frame)


def _has_mapping_tab(feed, variable):
    """Whether what a Variable is read from is asked on a tab: a harvest's is. A vector is computed from two others (ADR
    0048), so it has no Mapping tab — unless it was mapped by mistake before, to unmap it (#1077)."""
    real = _real(feed)
    if not _is_harvest(real):
        return False
    return not variable.is_vector or real.variable_mappings.filter(variable=variable).exists()


CATALOG_TABS = [FeedTab("identity", _("Identity"), _catalog_identity)]
COLLECTION_TABS = [
    FeedTab("source", _("Source"), _pull_source, applies=_has_source_link, first=True),
    # A harvest's Variables are its Images and files step.
    FeedTab(
        "variables",
        _("Variables"),
        _collection_variables,
        applies=lambda feed, collection: not _is_harvest(_real(feed)),
    ),
]
VARIABLE_TABS = [
    FeedTab("mapping", _("Mapping"), _harvest_mapping, applies=_has_mapping_tab),
]


# -- Download access -------------------------------------------------------------


def download_access(request, kind, feed_pk):
    """The Download access of the feed's Catalog, Collections and Variables (ADR 0061 §3): set
    through the Download access page's own proposal, with its confirmation before anything
    becomes Restricted. For organisation admins only, as there."""
    from django.core.exceptions import PermissionDenied, ValidationError

    from georiva.downloads.admin_views import SETTING_LABELS
    from georiva.downloads.datasets import KIND_LABELS, DatasetTree, InvalidChange, choices_for, kind_of, ref_of

    feed = get_feed(request, kind, feed_pk)
    if not is_org_admin(request):
        raise PermissionDenied
    catalog = _feed_catalog(feed)
    tree = DatasetTree.for_request(request)
    root = tree.node("catalog", catalog.pk)
    if root is None:
        raise Http404
    here = download_access_url(feed)

    if request.method == "POST":
        ref, setting = request.POST.get("node", ""), request.POST.get("setting", "")
        if ref not in {ref_of(node) for node in tree.beneath(root)}:
            raise Http404
        try:
            change = tree.propose([ref], setting)
        except InvalidChange as refused:
            messages.error(request, str(refused))
            return redirect(here)
        if change.restricts_anything and request.POST.get("confirmed") != "1":
            return render(
                request,
                "core/feeds/settings/download_access_confirm.html",
                {
                    **settings_context(request, feed, DOWNLOAD_ACCESS, trail=[{"url": None, "label": _("Confirm")}]),
                    "rows": [{**row, "kind_label": KIND_LABELS[row["kind"]]} for row in change.summary()],
                    "losing": change.vectors_lost(),
                    "setting_label": SETTING_LABELS[change.setting],
                    "node": ref,
                    "setting": setting,
                    "cancel_url": here,
                },
            )
        try:
            change.save()
        except ValidationError as refused:
            # Measured in propose(); this is a concurrent change that grew the policy since.
            messages.error(request, " ".join(refused.messages))
            return redirect(here)
        messages.success(
            request,
            _("Download access of %(name)s set to %(setting)s.")
            % {"name": change.nodes[0].name, "setting": SETTING_LABELS[change.setting]},
        )
        return redirect(here)

    def row(node, depth):
        access = tree.access(node)
        return {
            "ref": ref_of(node),
            "name": node.name,
            "kind_label": KIND_LABELS[kind_of(node)],
            "depth": depth,
            "own": node.download_access or "inherit",
            "choices": [(choice, SETTING_LABELS[choice]) for choice in choices_for(node)],
            "restricted": access.is_restricted,
            "restricted_by": [part.name for part in access.restricted_by],
            "source": access.source.name if access.source is not None and access.source is not node else "",
        }

    rows = [row(root, 0)]
    for collection in tree.children(root):
        rows.append(row(collection, 1))
        rows += [row(variable, 2) for variable in tree.children(collection)]
    return render(
        request,
        "core/feeds/settings/download_access.html",
        {
            **settings_context(request, feed, DOWNLOAD_ACCESS),
            "rows": rows,
            "data_access_url": f"{reverse('data_access')}?{urlencode({'node': ref_of(root)})}",
        },
    )


# -- Back from an object's own settings page ---------------------------------------


def feed_of_catalog(catalog_id):
    """The feed that set up the catalog numbered ``catalog_id``, or None (ADR 0034: at most one)."""
    from georiva.ingestion.models import PushFeed
    from georiva.sources.models import DataFeed

    if catalog_id is None:
        return None
    return (
        DataFeed.objects.non_polymorphic().filter(catalog_id=catalog_id).first()
        or PushFeed.objects.filter(catalog_id=catalog_id).first()
    )


def set_up_by(request, obj, tab="") -> dict | None:
    """When a feed set ``obj`` (a Catalog, Collection or Variable) up: the feed's name and the
    same tab under it (ADR 0061 §3). None when no feed did."""
    if isinstance(obj, Catalog):
        catalog_id = obj.pk
    elif isinstance(obj, Collection):
        catalog_id = obj.catalog_id
    else:
        catalog_id = obj.collection.catalog_id
    feed = feed_of_catalog(catalog_id)
    if feed is None:
        return None
    if isinstance(obj, Catalog):
        url = catalog_url(feed, tab)
    elif isinstance(obj, Collection):
        url = collection_url(feed, obj, tab)
    else:
        url = variable_url(feed, obj, tab)
    return {"name": feed.name, "url": url}


def urls() -> list:
    prefix = "feeds/<str:kind>/<int:feed_pk>/settings/"
    collection = f"{prefix}collections/<int:collection_pk>/"
    variable = f"{collection}variables/<int:variable_pk>/"
    return [
        path(prefix, home, name="feed_settings"),
        path(f"{prefix}catalog/", catalog_home, name="feed_settings_catalog"),
        path(f"{prefix}catalog/<slug:tab>/", catalog_tab, name="feed_settings_catalog_tab"),
        path(f"{prefix}download-access/", download_access, name="feed_settings_download_access"),
        path(collection, collection_home, name="feed_settings_collection"),
        path(variable, variable_home, name="feed_settings_variable"),
        path(f"{variable}<slug:tab>/", variable_tab, name="feed_settings_variable_tab"),
        path(f"{collection}<slug:tab>/", collection_tab, name="feed_settings_collection_tab"),
    ]
