"""The gateway proxies the address Django judged, or nothing.

Django reads the request line as it was sent; Titiler gets the path as nginx
normalised it. ``deploy/nginx/nginx.conf`` serves a path only when its segments
are the same in both forms.

The stub gate allows everything, so a refusal here is nginx's own. The tile server stubs answer with the
address they were asked for.
"""

import http.client
from urllib.parse import urlsplit

import pytest

from tests.gateway import running_gateway

DJANGO_STUB = """
worker_processes 1;
events { worker_connections 64; }
http { access_log off; server { listen 8000; location / { return 204; } } }
"""


def echoing(name, port):
    return f"""
worker_processes 1;
events {{ worker_connections 64; }}
http {{ access_log off; server {{ listen {port}; location / {{ return 200 "{name} $request_uri"; }} }} }}
"""


TILES = "/titiler/kenya/forecast/rainfall"
STATS = "/martin/boundary_stats"
TRIPLE = "org=kenya&catalog=forecast&collection=rainfall"


@pytest.fixture(scope="module")
def gateway(tmp_path_factory):
    root = tmp_path_factory.mktemp("addresses")
    with running_gateway(root, DJANGO_STUB, echoing("titiler", 8000), echoing("martin", 3000)) as base_url:
        yield base_url


def get(gateway, target):
    """Status and body for ``target`` sent exactly as spelt; httpx would tidy it first."""
    connection = http.client.HTTPConnection(urlsplit(gateway).netloc, timeout=10)
    try:
        connection.request("GET", target)
        response = connection.getresponse()
        return response.status, response.read().decode()
    finally:
        connection.close()


@pytest.mark.parametrize(
    "target",
    [
        f"{TILES}/x/../../other/rain/point/37,0",
        f"{TILES}/x/%2e%2e/%2E%2E/other/rain/point/37,0",
        f"{TILES}/x/.%2e/%2e./other/rain/point/37,0",
        f"{TILES}/x%2F..%2f..%2Fother/rain/point/37,0",
        f"{TILES}/x%5C..%5cother/rain/point/37,0",
        f"{TILES}/x\\..\\other/rain/point/37,0",
        f"{TILES}/./rain/point/37,0",
        f"{TILES}/rain/x/..",
        f"{TILES}/rain/x/..?time=x",
        f"{TILES}/rain/x#/y",
        f"{TILES}/x/../../../../uganda/forecast/other/rain/point/37,0",
        f"{STATS}/../../titiler/kenya/forecast/other/rain/point/37,0?{TRIPLE}",
        f"{STATS}/%2e%2e/catalog?{TRIPLE}",
        f"{STATS}/6/38/x%2F..%2F32?{TRIPLE}",
        f"/titiler/../martin/boundary_stats/6/38/32?{TRIPLE}",
    ],
)
def test_an_address_not_already_normalised_is_refused(gateway, target):
    # Asked after an address that is allowed, so with the gate's answer to that one cached.
    assert get(gateway, f"{TILES}/rain/point/37,0")[0] == 200

    status, body = get(gateway, target)

    assert status == 404
    assert not body.startswith(("titiler", "martin"))


@pytest.mark.parametrize(
    ("target", "upstream"),
    [
        (f"{TILES}/rain/point/37,0?time=2026-03-01T12%3A00%3A00Z", None),
        (f"{TILES}/rain/point/-1.5,.5", None),
        (f"{TILES}/rain/point/37%2C0", "/kenya/forecast/rainfall/rain/point/37,0"),
        (f"{TILES}/rain/x%3Ay/z", "/kenya/forecast/rainfall/rain/x:y/z"),
        (f"{TILES}/rain/tiles/WebMercatorQuad/6/38/32@2x.png?style=a%2Fb&note=/../x", None),
        (f"{TILES}/rain/tiles/WebMercatorQuad/6/38/32/10/20.json", None),
        # Encoded twice, it is a name and not a separator, and arrives as one.
        (f"{TILES}/rain/x%252F..%252Fy", None),
        ("/titiler/kenya/wmts?REQUEST=GetTile&LAYER=forecast%3Arainfall%3Arain&TIME=2026-03-01T12%3A00%3A00Z", None),
        ("/titiler/kenya/wmts?REQUEST=GetTile&LAYER=forecast:rainfall:rain&FORMAT=image%2Fpng", None),
    ],
)
def test_an_ordinary_tile_address_reaches_titiler(gateway, target, upstream):
    expected = upstream or target.removeprefix("/titiler")

    assert get(gateway, target) == (200, f"titiler {expected}")


def test_an_ordinary_statistics_address_reaches_martin(gateway):
    target = f"{STATS}/6/38/32?{TRIPLE}&variable=rain&time=2026-03-01T12%3A00%3A00%2B00%3A00"

    assert get(gateway, target) == (200, f"martin {target}")
