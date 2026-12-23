"""Walking the registered URL tree, for the guard tests that sweep it.

Both fail-closed sweeps — the admin one and the public-API one — generate their
targets from the URLs the project actually registers rather than from a list
somebody maintains. That is the whole point of them: a view added next month is
covered on the day it is registered. This is the one piece they share.
"""

import re

from django.urls import URLPattern, URLResolver
from django.urls.resolvers import RegexPattern


def route_of(pattern):
    """``pattern``'s route as an address to dial, its parameters as ``<…>``.

    A regular expression has to be read into one: dialled as written, its anchors
    match nothing, and a sweep would take the 404 for a refusal. An unnamed number
    is a pk, and a choice between words is its first word.
    """
    route = str(pattern)
    if not isinstance(pattern, RegexPattern):
        return route
    route = re.sub(r"\(\?P<(\w+)>[^()]*\)", r"<\1>", route)
    route = route.replace(r"(\d+)", "<pk>")
    route = re.sub(r"\((\w+)\|[^()]*\)", r"\1", route)
    return route.replace("\\", "").removeprefix("^").removesuffix("$")


def flatten_url_patterns(patterns, prefix=""):
    """Yield ``(pattern, prefix)`` for every leaf URL under ``patterns``."""
    for entry in patterns:
        if isinstance(entry, URLResolver):
            yield from flatten_url_patterns(entry.url_patterns, prefix + route_of(entry.pattern))
        elif isinstance(entry, URLPattern):
            yield entry, prefix


def api_routes(url_patterns, plugin_patterns):
    """Yield ``(route, from_plugin)`` for every leaf under ``api/`` in ``url_patterns``.

    ``from_plugin`` is whether the route is one of ``plugin_patterns`` — what
    ``georiva.core.plugins.api_urlpatterns()`` returns (ADR 0028). The pattern
    object is compared, not its text, so a plugin route repeating a core one
    cannot pass core's off as a plugin's.
    """
    from_plugins = {id(pattern) for pattern, _ in flatten_url_patterns(plugin_patterns)}
    for pattern, prefix in flatten_url_patterns(url_patterns):
        route = prefix + route_of(pattern.pattern)
        if route.startswith("api/"):
            yield route, id(pattern) in from_plugins
