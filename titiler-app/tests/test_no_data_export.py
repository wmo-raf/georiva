"""No route here hands out the data itself, only pictures of it (#879, ADR 0057 §8).

A Download can be restricted to grantees without hiding the data: the map
stays open to whoever may see the collection. So Titiler must not be a way
round the Download gate — no ``/bbox`` or ``/feature`` cut of the COG, and no
tile or preview in a raw format (GeoTIFF, NumPy, JPEG 2000, ``pngraw``). The
pictures GeoRiva draws with keep working.
"""

import json

import numpy as np
import pytest

from tests.conftest import CATALOG, COLLECTION, ORG, TILE_CONFIG, VARIABLE

TIME = "2026-03-23T12:00:00Z"
ROUTE = f"/{ORG}/{CATALOG}/{COLLECTION}/{VARIABLE}"
TILE = f"{ROUTE}/tiles/WebMercatorQuad/0/0/0"

#: Every raw format the stock factory would otherwise write.
RAW_FORMATS = ["tif", "tiff", "npy", "jp2", "pngraw"]

#: The picture formats a tile or preview may still be drawn in.
PICTURE_FORMATS = ["png", "webp", "jpg", "jpeg"]

SQUARE = {
    "type": "Feature",
    "properties": {},
    "geometry": {
        "type": "Polygon",
        "coordinates": [[[-10, -10], [10, -10], [10, 10], [-10, 10], [-10, -10]]],
    },
}


@pytest.fixture
def seeded(fake_redis, seed_cog):
    fake_redis.store[f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{VARIABLE}"] = json.dumps(TILE_CONFIG)
    seed_cog()


def key(variable):
    return f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{variable}"


class TestPartRoutesAreGone:
    @pytest.mark.parametrize(
        "path",
        ["/bbox/-10,-10,10,10.tif", "/bbox/-10,-10,10,10.png", "/bbox/-10,-10,10,10/64x64.npy"],
    )
    def test_a_bbox_cut_is_not_found(self, client, seeded, path):
        response = client.get(f"{ROUTE}{path}", params={"time": TIME})

        assert response.status_code == 404

    @pytest.mark.parametrize("path", ["/feature", "/feature.tif", "/feature/64x64.npy"])
    def test_a_feature_cut_is_not_found(self, client, seeded, path):
        response = client.post(f"{ROUTE}{path}", params={"time": TIME}, json=SQUARE)

        assert response.status_code == 404


class TestRawFormatsAreRefused:
    @pytest.mark.parametrize("fmt", RAW_FORMATS)
    def test_a_tile_in_a_raw_format(self, client, seeded, fmt):
        response = client.get(f"{TILE}.{fmt}", params={"time": TIME})

        assert response.status_code == 404
        assert "image/" not in response.headers.get("content-type", "")
        assert "application/x-binary" not in response.headers.get("content-type", "")

    @pytest.mark.parametrize("fmt", RAW_FORMATS)
    def test_a_tile_asked_for_a_raw_format_by_query(self, client, seeded, fmt):
        response = client.get(TILE, params={"time": TIME, "format": fmt})

        assert response.status_code == 404

    @pytest.mark.parametrize("fmt", RAW_FORMATS)
    def test_a_preview_in_a_raw_format(self, client, seeded, fmt):
        response = client.get(f"{ROUTE}/preview.{fmt}", params={"time": TIME})

        assert response.status_code == 404

    @pytest.mark.parametrize("fmt", RAW_FORMATS)
    def test_a_sized_preview_in_a_raw_format(self, client, seeded, fmt):
        response = client.get(f"{ROUTE}/preview/64x64.{fmt}", params={"time": TIME})

        assert response.status_code == 404

    @pytest.mark.parametrize("fmt", RAW_FORMATS)
    def test_a_preview_asked_for_a_raw_format_by_query(self, client, seeded, fmt):
        response = client.get(f"{ROUTE}/preview", params={"time": TIME, "format": fmt})

        assert response.status_code == 404


class TestPicturesStillRender:
    @pytest.mark.parametrize("fmt", PICTURE_FORMATS)
    def test_a_tile(self, client, seeded, fmt):
        response = client.get(f"{TILE}.{fmt}", params={"time": TIME})

        assert response.status_code == 200
        assert response.headers["content-type"].startswith("image/")

    def test_a_tile_with_no_format(self, client, seeded):
        response = client.get(TILE, params={"time": TIME})

        assert response.status_code == 200
        assert response.headers["content-type"].startswith("image/")

    @pytest.mark.parametrize("fmt", PICTURE_FORMATS)
    def test_a_preview(self, client, seeded, fmt):
        response = client.get(f"{ROUTE}/preview.{fmt}", params={"time": TIME})

        assert response.status_code == 200
        assert response.headers["content-type"].startswith("image/")

    def test_the_encoded_texture(self, client, seeded):
        response = client.get(f"{ROUTE}/encoded-preview.png", params={"time": TIME})

        assert response.status_code == 200
        assert response.headers["content-type"] == "image/png"

    def test_the_vector_texture(self, client, fake_redis, seed_cog):
        fake_redis.store[key("u10")] = json.dumps(TILE_CONFIG)
        fake_redis.store[key("v10")] = json.dumps(TILE_CONFIG)
        field = np.ones((32, 32), dtype="float32")
        seed_cog(variable="u10", data=field)
        seed_cog(variable="v10", data=field)

        response = client.get(
            f"/{ORG}/{CATALOG}/{COLLECTION}/vector-preview.png",
            params={"u_variable": "u10", "v_variable": "v10", "time": TIME},
        )

        assert response.status_code == 200
        assert response.headers["content-type"] == "image/png"


class TestNumbersStillAnswer:
    """The routes that answer with numbers are not exports of the file: unchanged."""

    def test_info(self, client, seeded):
        assert client.get(f"{ROUTE}/info", params={"time": TIME}).status_code == 200

    def test_statistics(self, client, seeded):
        assert client.get(f"{ROUTE}/statistics", params={"time": TIME}).status_code == 200

    def test_point(self, client, seeded):
        assert client.get(f"{ROUTE}/point/0,0", params={"time": TIME}).status_code == 200
