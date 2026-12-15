"""Neither of the proxy's credential-bearing caches serves one caller's answer to another (#1005).

``deploy/nginx/nginx.conf`` caches two things that depend on who is asking: an
``/api/`` response a view marked public, and Django's verdict on a tile. Every
way of presenting a credential has to keep the first out of the cache and tell
the second apart, and a header nginx was never told about does neither.

The stubs make a leak visible. Django echoes the caller it saw in a response
marked cacheable, and lets only one caller through the tile gate.
"""

import httpx
import pytest

from tests.gateway import running_gateway

MEMBER = "grv_member"
OUTSIDER = "grv_outsider"

DJANGO_STUB = f"""
worker_processes 1;
events {{ worker_connections 64; }}
http {{
  access_log off;
  map "$http_authorization$http_x_api_key$cookie_sessionid$arg_api_key" $caller {{
    default   anonymous;
    ~{MEMBER}   member;
    ~{OUTSIDER} outsider;
  }}
  map $caller $verdict {{ default 403; member 204; }}
  server {{
    listen 8000;
    location = /internal/tile-auth/ {{
      if ($verdict = 204) {{ return 204; }}
      return 403;
    }}
    location /api/ {{
      add_header Cache-Control "public, max-age=60";
      return 200 "$caller";
    }}
  }}
}}
"""

TITILER_STUB = """
worker_processes 1;
events { worker_connections 64; }
http { access_log off; server { listen 8000; location / { return 200 "TILE"; } } }
"""


@pytest.fixture(scope="module")
def gateway(tmp_path_factory):
    with running_gateway(tmp_path_factory.mktemp("credentials"), DJANGO_STUB, TITILER_STUB) as base_url:
        yield base_url


def bearer(key):
    return {"headers": {"Authorization": f"Bearer {key}"}}


def x_api_key(key):
    return {"headers": {"X-API-Key": key}}


def session(key):
    return {"headers": {"Cookie": f"sessionid={key}"}}


def query(key):
    return {"params": {"api_key": key}}


every_transport = pytest.mark.parametrize("credential", [bearer, x_api_key, session, query])


def api(gateway, name, **request):
    return httpx.get(f"{gateway}/api/{name}/", timeout=10, **request)


def tile(gateway, collection, **request):
    path = f"/titiler/kenya/forecast/{collection}/rain/tiles/WebMercatorQuad/6/38/32.png"
    return httpx.get(f"{gateway}{path}", timeout=10, **request).status_code


class TestTheApiCache:
    def test_an_anonymous_response_is_cached(self, gateway):
        """Without this the tests below would pass on a cache that stores nothing."""
        api(gateway, "shared")

        assert api(gateway, "shared").headers["x-cache-status"] == "HIT"

    @every_transport
    def test_a_credentialed_response_is_not_served_to_the_next_caller(self, gateway, credential):
        name = f"stored-{credential.__name__}"

        assert api(gateway, name, **credential(MEMBER)).text == "member"
        assert api(gateway, name).text == "anonymous"

    @every_transport
    def test_a_credentialed_caller_is_not_served_the_stored_response(self, gateway, credential):
        name = f"bypassed-{credential.__name__}"

        assert api(gateway, name).text == "anonymous"
        assert api(gateway, name, **credential(MEMBER)).text == "member"
        assert api(gateway, name, **credential(OUTSIDER)).text == "outsider"


class TestTheTilePermissionCache:
    @every_transport
    def test_one_callers_permission_is_not_lent_to_another(self, gateway, credential):
        collection = f"lent-{credential.__name__}"

        assert tile(gateway, collection, **credential(MEMBER)) == 200
        assert tile(gateway, collection, **credential(OUTSIDER)) == 404
        assert tile(gateway, collection) == 404

    @every_transport
    def test_one_callers_refusal_is_not_lent_to_another(self, gateway, credential):
        collection = f"refused-{credential.__name__}"

        assert tile(gateway, collection) == 404
        assert tile(gateway, collection, **credential(OUTSIDER)) == 404
        assert tile(gateway, collection, **credential(MEMBER)) == 200
