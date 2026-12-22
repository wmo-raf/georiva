"""Shared test support for the sources admin pages."""

from html.parser import HTMLParser


def ensure_base_datafeed_viewset():
    """Render data_feed_detail for a plain base DataFeed in tests.

    The detail page resolves edit/delete URLs through the viewset registry,
    which production populates per plugin child model; the base DataFeed used
    in tests needs the same registration.
    """
    from georiva.sources.models import DataFeed
    from georiva.sources.registry import data_feed_viewset_registry

    class _BaseDataFeedViewSet:
        type = "datafeed"
        model = DataFeed

        @staticmethod
        def get_url_name(action):
            # Any admin URL taking a pk works; panel tests only need the
            # page to render, not real edit/delete endpoints.
            return "data_feed_detail"

    if "datafeed" not in data_feed_viewset_registry._viewsets:
        data_feed_viewset_registry.register(_BaseDataFeedViewSet)


class _ControlValues(HTMLParser):
    def __init__(self, name):
        super().__init__()
        self.name = name
        self.values = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag in ("input", "button") and attrs.get("name") == self.name:
            self.values.append(attrs.get("value"))


def control_values(response, name):
    """What each input or button called ``name`` on the page would submit, in page order.

    Ask this, not whether ``value="<pk>"`` is in the page: Wagtail's own markup holds
    ``…-value="100"`` on every admin page, so a row that is given pk 100 is counted twice.
    """
    parser = _ControlValues(name)
    parser.feed(response.content.decode())
    return parser.values
