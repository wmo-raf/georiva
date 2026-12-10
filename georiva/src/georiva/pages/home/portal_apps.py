"""The apps a portal links to — its navbar's Apps menu and its home page's Apps
section, which are one list.

Two things decide it. The instance decides what exists: every app a plugin
contributes and the URL conf serves (ADR 0039), at the address the operator gave
it. Each site decides what it shows: a ``PortalAppEntry`` row may hide an app,
restate its title, description or icon, or move it up. Everything else is
shown as the plugin describes it — a newly installed app needs nothing from
anybody to be found.

The same list decides where a dataset page offers to view a variable
(:func:`variable_app_links`, ADR 0063): an app a site hides is not offered
there either, and an app a site renames is offered under its new title.
"""

from dataclasses import dataclass

from georiva.core.web_apps import DEFAULT_ICON, served_web_apps, variable_links


@dataclass(frozen=True)
class PortalApp:
    """One link, ready to draw."""

    plugin: str
    title: str
    description: str
    icon: str
    url: str


@dataclass(frozen=True)
class PortalAppLink:
    """One place an app shows a variable, ready to draw."""

    app: PortalApp
    label: str
    url: str

    @property
    def title(self):
        """The app and what it shows there: "Forecast Viewer · Wind"."""
        return f"{self.app.title} · {self.label}" if self.label else self.app.title


def variable_app_links(request, variables, run=None, time=None):
    """``{variable_pk: [PortalAppLink]}``: where the apps this request's site lists show each of ``variables``.

    In the list's order, under the site's titles. Each app answers once for
    all of them (``WebApp.links_for``); a Variable no app shows is absent, and
    an app this site hides offers nothing. ``run`` and ``time`` are the run and
    valid time on screen, told to each app that takes them (#958).
    """
    variables = [variable for variable in variables if variable is not None]
    if not variables:
        return {}

    apps = portal_apps(request)
    if not apps:
        return {}

    mounts = {mount.plugin: mount for mount in served_web_apps()}
    links = {}

    for app in apps:
        mount = mounts.get(app.plugin)
        if mount is None:
            continue
        for pk, answered in variable_links(mount, request, variables, run=run, time=time).items():
            links.setdefault(pk, []).extend(
                PortalAppLink(app=app, label=str(link.label), url=url) for link, url in answered
            )

    return links


def portal_apps(request):
    """The apps this request's site lists, in order.

    Apps that have a row come first, in row order; the rest follow in the order
    the URL conf mounted them. A row naming a plugin that is not served is
    skipped, and so is a second row for the same app.
    """
    from .models import GeoRivaSettings

    mounts = {mount.plugin: mount for mount in served_web_apps()}
    if not mounts:
        return []

    entries = GeoRivaSettings.for_request(request).app_entries.all()

    apps = []
    decided = set()

    for entry in entries:
        if entry.plugin in decided:
            continue
        decided.add(entry.plugin)
        mount = mounts.get(entry.plugin)
        if mount is None or entry.hidden:
            continue
        apps.append(_portal_app(mount, entry))

    for plugin, mount in mounts.items():
        if plugin not in decided:
            apps.append(_portal_app(mount))

    return apps


def _portal_app(mount, entry=None):
    def restated(field):
        value = getattr(entry, field, "") if entry is not None else ""
        return value.strip() if value else ""

    icon = restated("icon").removeprefix("bi-")

    return PortalApp(
        plugin=mount.plugin,
        title=restated("title") or str(mount.name),
        description=restated("description") or str(mount.description or ""),
        icon=icon or mount.icon or DEFAULT_ICON,
        url=mount.path,
    )
