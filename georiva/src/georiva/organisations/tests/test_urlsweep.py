"""Which ``/api/`` routes are a plugin's, for the public-API sweeps (#870).

The sweeps run against the real URL table, and CI installs no plugins, so this
proves the split on a table built here: a core route and a plugin's, side by side.
"""

from django.http import HttpResponse
from django.test import SimpleTestCase
from django.urls import include, path

from .urlsweep import api_routes


def view(request):
    return HttpResponse()


CORE = [path("stac/", view), path("runs/<slug:collection>/", view)]
PLUGIN = [path("forecast/", view), path("forecast/<slug:model>/", view)]


def table(plugin_patterns):
    """Core's shape: ``api/`` holds core's routes, then the plugins' appended."""
    return [
        path("api/", include(CORE + plugin_patterns)),
        path("admin/", view),
    ]


class ApiRoutesTests(SimpleTestCase):
    def test_each_api_route_says_whether_a_plugin_contributed_it(self):
        plugin_patterns = [path("", include(PLUGIN))]

        self.assertEqual(
            sorted(api_routes(table(plugin_patterns), plugin_patterns)),
            [
                ("api/forecast/", True),
                ("api/forecast/<slug:model>/", True),
                ("api/runs/<slug:collection>/", False),
                ("api/stac/", False),
            ],
        )

    def test_a_plugin_route_repeating_a_core_one_does_not_make_core_s_a_plugin_s(self):
        """Told apart by the pattern, not its text: core's is still core's."""
        plugin_patterns = [path("", include([path("stac/", view)]))]

        self.assertEqual(
            sorted(api_routes(table(plugin_patterns), plugin_patterns)),
            [("api/runs/<slug:collection>/", False), ("api/stac/", False), ("api/stac/", True)],
        )
