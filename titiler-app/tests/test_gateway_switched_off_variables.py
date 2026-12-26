"""One variable's verdict is not lent to another of its collection, and a stored picture is not a way round it (#1080).

A variable can be switched off while its collection is served, so Django's verdict on a tile is per
variable. ``deploy/nginx/nginx.conf`` remembers verdicts, and pictures for far longer: the first must
tell variables apart, and the second must never answer without asking for the first.
"""

import httpx
import pytest

from tests.gateway import running_gateway

#: Refuses any address naming the variable ``off``, and everything to a caller with the key ``revoked``.
DJANGO_STUB = r"""
worker_processes 1;
events { worker_connections 64; }
http {
  access_log off;
  map "$http_x_original_uri|$http_x_api_key" $verdict {
    default 204;
    "~[/=:]off([/&|]|$)" 403;
    ~revoked$ 403;
  }
  server {
    listen 8000;
    location / {
      if ($verdict = 204) { return 204; }
      return 403;
    }
  }
}
"""


def drawing(port):
    """A tile server whose every picture may be stored for a year, and which says which request drew it."""
    return f"""
worker_processes 1;
events {{ worker_connections 64; }}
http {{ access_log off; server {{ listen {port}; location / {{
  add_header Cache-Control "public, max-age=31536000, immutable";
  return 200 "$request_id";
}} }} }}
"""


WIND = "/titiler/kenya/forecast/wind"

#: Every way of naming a variable to the gateway, by the slug.
ADDRESSES = {
    "tile": WIND + "/{0}/tiles/WebMercatorQuad/6/38/32.png?time=x",
    "encoded texture": WIND + "/{0}/encoded-preview.png?time=x&v=1",
    "colorized preview": WIND + "/{0}/preview.webp?time=x&v=1",
    "vector, as u": WIND + "/vector-preview.png?u_variable={0}&v_variable=v10&time=x&v=1",
    "vector, as v": WIND + "/vector-preview.png?u_variable=u10&v_variable={0}&time=x&v=1",
    "vector, with a slash": WIND + "/vector-preview.png/?u_variable={0}&v_variable=v10&time=x&v=1",
    "WMTS": "/titiler/kenya/wmts?REQUEST=GetTile&LAYER=forecast:wind:{0}&TILECOL=1",
    "WMTS, lower case": "/titiler/kenya/wmts?request=GetTile&layer=forecast:wind:{0}&tilecol=1",
    "area statistics": "/martin/boundary_stats/6/38/32?org=kenya&catalog=forecast&collection=wind&variable={0}&time=x",
}
every_address = pytest.mark.parametrize("address", ADDRESSES.values(), ids=ADDRESSES.keys())


@pytest.fixture(scope="module")
def gateway(tmp_path_factory):
    root = tmp_path_factory.mktemp("switched-off")
    with running_gateway(root, DJANGO_STUB, drawing(8000), drawing(3000)) as base_url:
        yield base_url


def ask(gateway, target, **headers):
    return httpx.get(f"{gateway}{target}", headers=headers, timeout=10)


@every_address
def test_a_verdict_on_one_variable_is_not_lent_to_another(gateway, address):
    assert ask(gateway, address.format("shown")).status_code == 200
    assert ask(gateway, address.format("off")).status_code == 404
    assert ask(gateway, address.format("shown")).status_code == 200


@pytest.mark.parametrize("name", ["encoded texture", "colorized preview", "vector, as u", "vector, as v"])
def test_a_stored_picture_is_refused_once_the_gate_refuses_it(gateway, name):
    target = ADDRESSES[name].format("stored")
    ask(gateway, target)
    assert ask(gateway, target).headers["x-cache-status"] == "HIT"

    assert ask(gateway, target, **{"X-API-Key": "revoked"}).status_code == 404
