"""What a place the data does not cover is answered with (#1080).

A map of a regional layer is panned past it all the time. That is no failure:
the tile is an empty picture and the point has no value, on every binding. An
address the tile grid does not have is a mistake, and stays an error.
"""

import json

import numpy as np
import pytest
from rasterio.io import MemoryFile

from tests.conftest import CATALOG, COLLECTION, ORG, TILE_CONFIG, VARIABLE, exception_of, kvp

TIME = "2026-03-23T12:00:00Z"
ROUTE = f"/{ORG}/{CATALOG}/{COLLECTION}/{VARIABLE}"
TILES = f"{ROUTE}/tiles/WebMercatorQuad"

#: Mercator metres: about 27°E to 45°E, 9°S to 9°N.
EAST_AFRICA = (3_000_000.0, -1_000_000.0, 5_000_000.0, 1_000_000.0)

ORIGIN = {"Origin": "https://maps.example"}


@pytest.fixture
def regional(fake_redis, seed_cog):
    fake_redis.store[f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{VARIABLE}"] = json.dumps(
        {**TILE_CONFIG, "unit": "mm"}
    )
    seed_cog(bounds=EAST_AFRICA)


def pixels(response):
    with MemoryFile(response.content) as file, file.open() as picture:
        return picture.read()


def assert_nothing_drawn(response, size=256):
    assert response.status_code == 200, response.text
    drawn = pixels(response)
    assert drawn.shape == (4, size, size)
    assert not drawn[3].any()


class TestATileOutside:
    def test_it_is_an_empty_picture_a_map_on_another_origin_can_read(self, client, regional):
        response = client.get(f"{TILES}/3/0/0.png", params={"time": TIME}, headers=ORIGIN)

        assert_nothing_drawn(response)
        assert response.headers["content-type"] == "image/png"
        assert response.headers["access-control-allow-origin"]

    def test_no_cache_keeps_it(self, client, regional):
        """Corrected data may cover the place."""
        response = client.get(f"{TILES}/3/0/0.png", params={"time": TIME})

        assert response.headers["cache-control"] == "no-cache"

    def test_kvp_answers_the_same_picture(self, client, regional):
        by_rest = client.get(f"{TILES}/3/0/0.png", params={"time": TIME})
        by_kvp = client.get(f"/{ORG}/wmts", params=kvp(TILEMATRIX="3"), headers=ORIGIN)

        assert_nothing_drawn(by_kvp)
        assert by_kvp.content == by_rest.content
        assert by_kvp.headers["content-type"] == "image/png"
        assert by_kvp.headers["cache-control"] == "no-cache"
        assert by_kvp.headers["access-control-allow-origin"]

    def test_it_is_of_the_size_and_format_asked_for(self, client, regional):
        webp = client.get(f"{TILES}/3/0/0.webp", params={"time": TIME, "tilesize": 512})
        unnamed = client.get(f"{TILES}/3/0/0", params={"time": TIME, "buffer": 1})

        assert webp.headers["content-type"] == "image/webp"
        assert_nothing_drawn(webp, size=512)
        assert unnamed.headers["content-type"] == "image/png"
        assert_nothing_drawn(unnamed, size=258)

    def test_a_tile_of_the_data_is_drawn_as_before(self, client, regional):
        response = client.get(f"{TILES}/3/4/3.png", params={"time": TIME})

        assert response.status_code == 200
        assert pixels(response)[3].any()
        assert "cache-control" not in response.headers

    def test_a_tile_on_the_far_side_of_a_satellites_view_is_empty(self, client, fake_redis, seed_cog):
        fake_redis.store[f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{VARIABLE}"] = json.dumps(TILE_CONFIG)
        disc = 5_500_000.0
        seed_cog(
            crs="+proj=geos +h=35785831 +lon_0=0 +sweep=y +ellps=WGS84",
            bounds=(-disc, -disc, disc, disc),
            data=np.full((64, 64), 25, "float32"),
        )

        assert_nothing_drawn(client.get(f"{TILES}/3/7/3.png", params={"time": TIME}))

    def test_what_is_refused_over_the_data_is_refused_outside_it(self, client, regional):
        for query in ({"time": "2020-01-01T00:00:00Z"}, {"time": TIME, "style": "nonesuch"}):
            assert client.get(f"{TILES}/3/0/0.png", params=query).status_code == 404


class TestAnAddressTheGridDoesNotHave:
    @pytest.mark.parametrize("tile", ["3/8/3", "3/4/8", "3/-1/3", "3/4/-1", "25/0/0", "-1/0/0"])
    @pytest.mark.parametrize("bounds", [EAST_AFRICA, None], ids=["regional", "global"])
    def test_it_is_not_found(self, client, regional, seed_cog, tile, bounds):
        seed_cog(bounds=bounds)

        response = client.get(f"{TILES}/{tile}.png", params={"time": TIME}, headers=ORIGIN)

        assert response.status_code == 404
        assert "WebMercatorQuad" in response.json()["detail"]
        assert response.headers["access-control-allow-origin"]

    def test_kvp_says_so_in_an_exception_report(self, client, regional):
        response = client.get(f"/{ORG}/wmts", params=kvp(TILEMATRIX="3", TILECOL="8"))

        assert response.status_code == 400
        assert exception_of(response).get("exceptionCode") == "TileOutOfRange"


class TestAPointOutside:
    def test_it_has_no_value_like_a_point_of_missing_data(self, client, regional, seed_cog):
        outside = client.get(f"{ROUTE}/point/-100,60", params={"time": TIME}, headers=ORIGIN)
        seed_cog(bounds=EAST_AFRICA, data=np.full((64, 64), -9999, "float32"), nodata=-9999)
        missing = client.get(f"{ROUTE}/point/36,0", params={"time": TIME})

        assert outside.status_code == missing.status_code == 200
        assert outside.json() == {**missing.json(), "coordinates": [-100.0, 60.0]}
        assert outside.json()["values"] == [None]
        assert outside.json()["unit"] == "mm"
        assert outside.headers["access-control-allow-origin"]

    def test_identify_agrees(self, client, regional):
        gfi = kvp(REQUEST="GetFeatureInfo", INFOFORMAT="application/json", TILEMATRIX="3", I="0", J="0")

        response = client.get(f"/{ORG}/wmts", params=gfi)

        assert response.status_code == 200
        assert response.json()["value"] is None
