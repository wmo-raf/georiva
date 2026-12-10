"""Page routes a plugin contributes — where an app built on GeoRiva is served
from (ADR 0039).

ADR 0036 puts a whole application in a plugin's repository: a ``plugin/`` half
that runs inside GeoRiva and a ``web/`` half that is a built bundle. ADR 0028
gave the first half a public route, under ``/api/``. This gives the second half
an *address*: a path a plugin declares, an operator may rename, that serves the
bundle's entry document and falls back to it for unknown sub-paths.

Without it a bundle shipped in a plugin's ``static/`` folder is reachable at
exactly one URL — ``/static/<app>/index.html`` — which names the build output
rather than the application, cannot be moved, inherits the caching the static
tier chose for fingerprinted assets, and rewrites nothing, so client-side
routing has nowhere to land.

Three rules shape what is here:

**A page route lives under a reserved prefix.** ``/api/`` is a tenant's whole
public data service and ADR 0028 kept plugins from taking a path core already
answers by appending their patterns to core's. A page shares its space with
something less orderly still: Wagtail's page tree, whose slugs are an editor's
to choose at any time. So the mounts are confined to one prefix (``/app/`` by
default) and matched after core's own routes — an operator who empties the
prefix is choosing to share a space with their own page slugs, which is a choice
only they can make.

**The label is the operator's.** The plugin declares a slug, and that is a
default. The address an organisation gives its users is theirs to pick, through
``GEORIVA_WEB_APP_MOUNTS``; nothing about it should be an artefact of how the
bundle got into the image.

**Only the entry document is served here.** Assets stay on the static tier,
where fingerprinted files belong. This serves one HTML document, uncached, and
answers an asset-shaped sub-path with a 404 rather than with HTML a script tag
would try to parse.
"""

import inspect
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from urllib.parse import urlencode

from django.conf import settings
from django.contrib.staticfiles import finders
from django.http import Http404, HttpResponse
from django.urls import get_resolver, path
from django.views import View

from georiva.core.plugins import import_plugin_module

logger = logging.getLogger(__name__)

#: The module a plugin publishes to contribute a page route.
WEB_APP_MODULE = "web_app"

#: The attribute that module holds its :class:`WebApp` in.
WEB_APP_ATTRIBUTE = "app"

#: Where page routes live unless the operator says otherwise.
DEFAULT_PATH_PREFIX = "app/"

#: The Bootstrap Icons glyph an app is drawn with when it names none.
DEFAULT_ICON = "grid-3x3-gap"

#: One segment of a URL, and nothing that could be read as more than one: no
#: slash, no dot, no empty string, nothing to climb with.
_SLUG = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")


@dataclass(frozen=True)
class WebApp:
    """What a plugin declares in its ``web_app`` module.

    ``slug`` is the mount label it would like, which the operator may override.
    ``index`` is the bundle's entry document as a *staticfiles* path — the same
    path ``{% static %}`` would take — because the bundle is collected with
    every other static file and the finders are the only thing that knows where
    it landed. ``name`` is for people, in a log line, an admin listing, and the
    public portal's Apps menu.

    ``icon`` and ``description`` are how the portal presents the app: a
    Bootstrap Icons name (``"cloud-sun"``, without the ``bi-``) and a sentence
    saying what it is for, which may be a lazy translation. Both are optional
    and both are defaults — each organisation's editors may restate them for
    their own site (``home.GeoRivaSettings``).
    """

    slug: str
    index: str
    name: str = ""
    icon: str = ""
    description: str = ""

    #: ``links_for(request, variables) -> {variable_pk: [AppLink]}``: where this
    #: app shows each of ``variables`` to whoever made ``request`` (ADR 0063). A
    #: Variable it does not show is left out. Asked once for a whole page's
    #: Variables, so an app answers in a query, not a query per Variable. An app
    #: that declares none is never offered as a place to view a Variable.
    #:
    #: It may also take ``run`` and ``time`` keywords — the run and the valid
    #: time on screen, aware datetimes or None (#958) — and write them into its
    #: own query. One that does not is asked without them, and opens at its
    #: usual run and step.
    links_for: Callable | None = None


@dataclass(frozen=True)
class AppLink:
    """One place an app opens at a given variable (ADR 0063).

    ``label`` names what the app shows there — the viewer's quantity, say
    "Wind" — for people. ``query`` and ``path`` are the app's own: core joins
    them to the address the operator mounted the app at and never reads them,
    so how an app is deep-linked stays between its two halves.
    """

    label: str
    query: dict = field(default_factory=dict)
    path: str = ""

    def url(self, mount_path):
        """This link under ``mount_path`` — a :class:`WebAppMount`'s ``path``."""
        url = mount_path + self.path.lstrip("/")
        return f"{url}?{urlencode(self.query)}" if self.query else url


@dataclass(frozen=True)
class WebAppMount:
    """One plugin's app, at the address this instance serves it from."""

    plugin: str
    slug: str
    index: str
    name: str
    path: str
    icon: str = DEFAULT_ICON
    description: str = ""
    links_for: Callable | None = field(default=None, compare=False, repr=False)


def first_segments(patterns):
    """The first path segment of each of ``patterns``, which is what a mount at
    the site root would have to stay out of.

    Empty routes are dropped: a pattern mounted at ``""`` claims no segment of
    its own, and treating it as one would reserve everything.
    """
    segments = set()
    for pattern in patterns:
        route = str(pattern.pattern).lstrip("^/")
        head = route.split("/", 1)[0]
        if head:
            segments.add(head)
    return segments


def web_app_mounts(reserved=()):
    """Every discovered plugin's app, in discovery order, at its resolved address.

    ``reserved`` is the set of first path segments core answers on, and a mount
    may not take one. It matters only when the operator has emptied the prefix,
    because the default prefix is a segment of its own — and it matters a great
    deal then: a mount's patterns are appended after core's, but Django keeps
    looking past an ``include`` whose inner patterns did not match, so a plugin
    labelled ``api`` at the root would not take ``/api/stac/`` and *would* answer
    every unmatched path under ``/api/`` with its own HTML. Core's 404s are part
    of core's surface.

    A plugin with no ``web_app`` module contributes nothing and says nothing: it
    is the ordinary case. Anything else that goes wrong costs that one plugin its
    page and is logged, because this runs while Django assembles the URL conf for
    the whole instance — an exception raised here reaches every request, STAC and
    the admin included, not just the plugin that caused it.

    A label can be claimed once. Unlike ``/api/``, where arbitrating a collision
    would have meant writing a package name into every public route (ADR 0028),
    the label is ours to police — and an operator's explicit choice claims before
    any plugin's default, so a rename cannot be refused by a default nobody
    chose. Within each of those two rounds, discovery order wins and the loser is
    told it has no page.
    """
    prefix = _path_prefix()
    reserved = set(reserved)
    chosen_labels = _chosen_labels()
    plugins = list(getattr(settings, "GEORIVA_PLUGIN_NAMES", []) or [])

    # The head of every mount is the prefix's first segment, unless there is no
    # prefix, in which case each label is its own head.
    prefix_head = prefix.split("/", 1)[0] if prefix else None
    if prefix_head is not None and prefix_head in reserved:
        logger.error(
            "GEORIVA_WEB_APP_PATH_PREFIX is %r, which core already answers on; no plugin page is served",
            prefix,
        )
        return []

    unknown = set(chosen_labels) - set(plugins)
    if unknown:
        logger.warning(
            "GEORIVA_WEB_APP_MOUNTS names %s, which are not discovered plugins; "
            "those labels are ignored and the plugins keep their own",
            ", ".join(sorted(unknown)),
        )

    candidates = []

    for plugin in plugins:
        module = import_plugin_module(plugin, WEB_APP_MODULE, logger=logger, contributes="page")
        if module is None:
            continue

        app = getattr(module, WEB_APP_ATTRIBUTE, None)
        if not isinstance(app, WebApp):
            logger.warning(
                "plugin %r has a %s module with no %s of type WebApp; it contributes no page",
                plugin,
                WEB_APP_MODULE,
                WEB_APP_ATTRIBUTE,
            )
            continue

        label = _label_for(plugin, app, chosen_labels)
        if not _SLUG.fullmatch(label or ""):
            logger.error(
                "plugin %r asks to be mounted at %r, which is not one path segment; it contributes no page",
                plugin,
                label,
            )
            continue

        if not _is_static_path(app.index):
            logger.error(
                "plugin %r declares index %r, which is not a path inside the static tree; it contributes no page",
                plugin,
                app.index,
            )
            continue

        if prefix_head is None and label in reserved:
            logger.error(
                "plugin %r asks to be mounted at %r at the site root, which core already answers on; "
                "it contributes no page",
                plugin,
                label,
            )
            continue

        if app.links_for is not None and not callable(app.links_for):
            logger.error(
                "plugin %r declares links_for %r, which is not callable; it is never offered as a place "
                "to view a variable",
                plugin,
                app.links_for,
            )
            app = replace(app, links_for=None)

        candidates.append((plugin, app, label))

    kept = _claim_labels(candidates, chosen_labels)
    mounts = []

    for plugin, app, label in candidates:
        if kept.get(label) != plugin:
            continue
        mount = WebAppMount(
            plugin=plugin,
            slug=label,
            index=app.index,
            name=app.name or plugin,
            path=f"/{prefix}{label}/",
            icon=_icon_name(app.icon),
            description=app.description or "",
            links_for=app.links_for,
        )
        logger.info("plugin %r serves %r at %s", plugin, mount.name, mount.path)
        mounts.append(mount)

    return mounts


def _claim_labels(candidates, chosen_labels):
    """Which plugin holds each label: ``{label: plugin}``.

    Two rounds, so that an operator's rename beats a plugin's default rather than
    being refused by it. The loser of either round is told, at ERROR, because a
    page that is installed and not served is exactly the confusion this
    mechanism exists to remove.
    """
    held = {}

    for operators_choice in (True, False):
        for plugin, _app, label in candidates:
            if (plugin in chosen_labels) is not operators_choice:
                continue
            if label in held:
                logger.error(
                    "plugin %r asks for the mount %r, which plugin %r holds; it contributes no page",
                    plugin,
                    label,
                    held[label],
                )
                continue
            held[label] = plugin

    return held


def web_app_urlpatterns(reserved=()):
    """The page routes discovered plugins contribute.

    Two patterns per mount: the mount itself, named ``web_app_<plugin>`` so a
    plugin can reverse its own address without writing down a label the operator
    chose, and a catch-all beneath it. The catch-all is what makes a shareable
    URL possible — the server knows nothing about the app's own routes, so every
    path under the mount is the same document.

    ``reserved`` is passed through to :func:`web_app_mounts`; the caller holds
    core's patterns, so the caller derives it.
    """
    patterns = []

    for mount in web_app_mounts(reserved):
        route = mount.path.lstrip("/")
        view = WebAppIndexView.as_view(index=mount.index, plugin=mount.plugin, mount=mount)
        patterns.append(path(route, view, name=f"web_app_{mount.plugin}"))
        patterns.append(path(f"{route}<path:subpath>", view))

    return patterns


def served_web_apps(urlconf=None):
    """The apps this instance actually serves, in URL-conf order.

    Read back from the URL conf rather than computed again: what a link should
    point at is what the resolver will answer, and the URL conf has already made
    every decision about that — prefix, renames, refusals. Asking
    :func:`web_app_mounts` again on every page render would also repeat its log
    lines on every page render.
    """
    mounts = []
    for pattern in get_resolver(urlconf).url_patterns:
        callback = getattr(pattern, "callback", None)
        mount = getattr(callback, "view_initkwargs", {}).get("mount")
        if isinstance(mount, WebAppMount) and mount not in mounts:
            mounts.append(mount)
    return mounts


def variable_links(mount, request, variables, run=None, time=None):
    """``{variable_pk: [(AppLink, url)]}``: where ``mount``'s app shows each of ``variables`` to ``request``.

    The app answers, from what it already holds (ADR 0063); core only asks and
    builds the addresses. ``run`` and ``time`` are the run and valid time on
    screen, or None; they are told to an app whose ``links_for`` takes them, and
    never appended to a link by core (#958). A Variable the app does not show is absent. An app
    that raises, or answers with anything but a mapping of the Variables it was
    asked about to lists of :class:`AppLink`, costs itself its links and is
    logged — it is asked while a public page renders, and must not cost the page.
    """
    variables = list(variables)
    if mount.links_for is None or not variables:
        return {}

    try:
        if _takes_time(mount.links_for):
            answer = mount.links_for(request, variables, run=run, time=time)
        else:
            answer = mount.links_for(request, variables)
        answer = {pk: list(links) for pk, links in dict(answer).items()}
    except Exception:
        logger.exception("plugin %r failed to say where it shows a page's variables; it offers no link", mount.plugin)
        return {}

    asked = {variable.pk for variable in variables}
    if not set(answer) <= asked or not all(isinstance(link, AppLink) for links in answer.values() for link in links):
        logger.error(
            "plugin %r answered links_for with something other than AppLinks for the variables it was asked about; "
            "it offers no link",
            mount.plugin,
        )
        return {}

    return {pk: [(link, link.url(mount.path)) for link in links] for pk, links in answer.items() if links}


class WebAppIndexView(View):
    """Serves one bundle's entry document, for the mount and everything under it."""

    http_method_names = ["get", "head", "options"]

    #: The staticfiles path of the document, and the plugin to name in a log line.
    index = None
    plugin = None

    #: The whole :class:`WebAppMount`, kept on the view so that
    #: :func:`served_web_apps` can read the routed apps back out of the URL conf.
    mount = None

    def get(self, request, subpath=""):
        if _asset_shaped(subpath):
            # Assets are the static tier's job. A dotted last segment under the
            # mount is a mistaken asset reference, and answering it with HTML
            # turns a missing file into a parse error somewhere less obvious.
            raise Http404(f"{subpath!r} is not a page of this app")

        document = self._document()
        if document is None:
            logger.error(
                "plugin %r is mounted but %r is not in the static tree; its page is not served",
                self.plugin,
                self.index,
            )
            raise Http404(f"{self.index!r} was not found")

        response = HttpResponse(document, content_type="text/html; charset=utf-8")
        # A document, not a fingerprinted asset. An operator who replaces the
        # bundle must not have to wait out a cache they never chose.
        response["Cache-Control"] = "no-cache"
        return response

    def _document(self):
        """The entry document's bytes, or None if it is not there.

        Resolved per request rather than once at startup: the bundle may be
        replaced under a running instance, and a plugin whose bundle was never
        built should cost its own page rather than the URL conf. The finders are
        asked first, so this works the same in dev and on a server; ``STATIC_ROOT``
        is the fallback for a deployment where the collected tree is all there is.
        """
        found = finders.find(self.index)
        if found is None and settings.STATIC_ROOT:
            collected = Path(settings.STATIC_ROOT) / self.index
            found = str(collected) if collected.is_file() else None
        if found is None:
            return None
        return Path(found).read_bytes()


def _takes_time(links_for):
    """Whether ``links_for`` takes ``run`` and ``time`` keywords, or any keyword at all."""
    try:
        parameters = inspect.signature(links_for).parameters.values()
    except (TypeError, ValueError):
        return False
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters):
        return True
    named = {p.name for p in parameters if p.kind is not inspect.Parameter.POSITIONAL_ONLY}
    return {"run", "time"} <= named


def _path_prefix():
    """The reserved prefix, normalised to ``""`` or ``"something/"``."""
    prefix = getattr(settings, "GEORIVA_WEB_APP_PATH_PREFIX", DEFAULT_PATH_PREFIX)
    prefix = (prefix or "").strip().strip("/")
    return f"{prefix}/" if prefix else ""


def _chosen_labels():
    """The operator's labels, by plugin: ``GEORIVA_WEB_APP_MOUNTS``."""
    return getattr(settings, "GEORIVA_WEB_APP_MOUNTS", None) or {}


def _label_for(plugin, app, chosen_labels):
    """The operator's label for this plugin's app, falling back to the plugin's own."""
    label = chosen_labels[plugin] if plugin in chosen_labels else app.slug
    return str(label or "").strip().strip("/")


def _icon_name(icon):
    """A Bootstrap Icons name, without the ``bi-`` a plugin may have written."""
    icon = str(icon or "").strip()
    if icon.startswith("bi-"):
        icon = icon[3:]
    return icon or DEFAULT_ICON


def _is_static_path(index):
    """Whether ``index`` is a plain relative path the finders could answer for."""
    if not index or index.startswith("/") or "\\" in index:
        return False
    return all(segment not in ("", ".", "..") for segment in index.split("/"))


def _asset_shaped(subpath):
    """Whether a sub-path looks like a file rather than one of the app's routes."""
    last = subpath.rstrip("/").rsplit("/", 1)[-1]
    return "." in last
