"""Walking the registered URL tree, for the guard tests that sweep it.

Both fail-closed sweeps — the admin one and the public-API one — generate their
targets from the URLs the project actually registers rather than from a list
somebody maintains. That is the whole point of them: a view added next month is
covered on the day it is registered. This is the one piece they share.
"""

from django.urls import URLPattern, URLResolver


def flatten_url_patterns(patterns, prefix=""):
    """Yield ``(pattern, prefix)`` for every leaf URL under ``patterns``."""
    for entry in patterns:
        if isinstance(entry, URLResolver):
            yield from flatten_url_patterns(entry.url_patterns, prefix + str(entry.pattern))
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
        route = prefix + str(pattern.pattern)
        if route.startswith("api/"):
            yield route, id(pattern) in from_plugins
