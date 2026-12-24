"""A COG packed as integers with a scale and an offset is read as the values it stands for (#1077).

An Upstream often publishes 2500 with a scale of 0.01 for 25.0. The value reads in
Django apply it, so every route here must too. Each test asks a route for the same field
twice, packed and as plain floats, and expects one answer.
"""

import json

import numpy
import pytest
from rasterio.io import MemoryFile

from tests.conftest import CATALOG, COG_SIZE, COLLECTION, ORG, TILE_CONFIG, kvp

TIME = "2026-03-23T12:00:00Z"
NODATA = -9999
SCALE, OFFSET = 0.01, 5.0

#: As stored: 0…4500 west to east, standing for 5…50, with no data in the northern rows.
STORED = numpy.tile(numpy.linspace(0, 4500, COG_SIZE).astype("int16"), (COG_SIZE, 1))
STORED[:8] = NODATA
REAL = numpy.where(STORED == NODATA, NODATA, STORED * SCALE + OFFSET).astype("float32")

CONFIG = {**TILE_CONFIG, "vmin": 5.0, "vmax": 50.0}
LAYERS = ("packed", "plain")


@pytest.fixture(params=["EPSG:3857", "EPSG:4326"])
def both(request, fake_redis, seed_cog):
    """One field held twice: packed, and as plain floats. In degrees, a tile is reprojected."""
    place = {"crs": request.param}
    if request.param == "EPSG:4326":
        place["bounds"] = (-180.0, -80.0, 180.0, 80.0)
    for layer in LAYERS:
        fake_redis.store[f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{layer}"] = json.dumps(CONFIG)
    seed_cog(variable="packed", data=STORED, dtype="int16", nodata=NODATA, scale=SCALE, offset=OFFSET, **place)
    seed_cog(variable="plain", data=REAL, nodata=NODATA, **place)


def ask(client, layer, path, **query):
    response = client.get(f"/{ORG}/{CATALOG}/{COLLECTION}/{layer}{path}", params={"time": TIME, **query})
    assert response.status_code == 200, response.text
    return response


def pixels(response):
    """The picture's bands, last axis, alpha the last of them."""
    with MemoryFile(response.content) as file, file.open() as png:
        return numpy.moveaxis(png.read(), 0, -1).astype(int)


def assert_same_picture(packed, plain):
    """The same but for rounding: at most one colour code apart, and transparent in the same places."""
    numpy.testing.assert_array_equal(packed[..., -1], plain[..., -1])
    assert 0 < (plain[..., -1] == 0).mean() < 0.5
    drawn = plain[..., -1] > 0
    assert numpy.ptp(plain[drawn][:, 0]) > 200
    assert numpy.abs(packed[drawn] - plain[drawn]).max() <= 1


@pytest.mark.parametrize("path", ["/tiles/WebMercatorQuad/0/0/0.png", "/preview.png", "/encoded-preview.png"])
def test_a_picture_is_drawn_from_the_values(client, both, path):
    packed, plain = (pixels(ask(client, layer, path)) for layer in LAYERS)

    assert_same_picture(packed, plain)


def test_a_vector_texture_is_drawn_from_the_values(client, both):
    def texture(u, v):
        response = client.get(
            f"/{ORG}/{CATALOG}/{COLLECTION}/vector-preview.png",
            params={"u_variable": u, "v_variable": v, "time": TIME},
        )
        assert response.status_code == 200, response.text
        return pixels(response)

    both_components = texture("packed", "plain")

    drawn = both_components[..., -1] > 0
    assert numpy.abs(both_components[drawn][:, 0] - both_components[drawn][:, 1]).max() <= 1


def test_a_point_answers_the_value(client, both):
    packed, plain = (ask(client, layer, "/point/90,0").json()["values"][0] for layer in LAYERS)

    assert 38.0 < plain < 40.0
    assert packed == pytest.approx(plain, abs=1e-4)


def test_a_point_without_data_answers_none(client, both):
    assert ask(client, "packed", "/point/90,79.5").json()["values"] == [None]


def test_get_feature_info_answers_the_value(client, both):
    answers = []
    for layer in LAYERS:
        response = client.get(
            f"/{ORG}/wmts",
            params=kvp(
                REQUEST="GetFeatureInfo",
                LAYER=f"{CATALOG}:{COLLECTION}:{layer}",
                INFOFORMAT="application/json",
                I="192",
                J="128",
            ),
        )
        assert response.status_code == 200, response.text
        answers.append(response.json()["value"])

    assert 38.0 < answers[1] < 40.0
    assert answers[0] == pytest.approx(answers[1], abs=1e-4)


def test_statistics_are_of_the_values(client, both):
    [packed], [plain] = (ask(client, layer, "/statistics").json().values() for layer in LAYERS)

    assert (plain["min"], plain["max"]) == pytest.approx((5.0, 50.0))
    for key in ("min", "max", "mean", "std", "count"):
        assert packed[key] == pytest.approx(plain[key], rel=1e-5), key


def test_statistics_of_a_feature_are_of_the_values(client, both):
    feature = {
        "type": "Feature",
        "properties": {},
        "geometry": {"type": "Polygon", "coordinates": [[[0, 0], [60, 0], [60, 40], [0, 40], [0, 0]]]},
    }
    means = []
    for layer in LAYERS:
        response = client.post(f"/{ORG}/{CATALOG}/{COLLECTION}/{layer}/statistics", params={"time": TIME}, json=feature)
        assert response.status_code == 200, response.text
        [band] = response.json()["properties"]["statistics"].values()
        means.append(band["mean"])

    assert means[0] == pytest.approx(means[1], rel=1e-5)


def test_cells_an_internal_mask_hides_stay_hidden(client, fake_redis, seed_cog):
    fake_redis.store[f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:packed"] = json.dumps(CONFIG)
    stored = numpy.full((COG_SIZE, COG_SIZE), 2500, dtype="int16")
    valid = numpy.ones((COG_SIZE, COG_SIZE), dtype=bool)
    valid[:32] = False
    seed_cog(variable="packed", data=stored, dtype="int16", scale=SCALE, valid=valid)

    assert ask(client, "packed", "/point/90,40").json()["values"] == [None]
    assert ask(client, "packed", "/point/90,-40").json()["values"] == [pytest.approx(25.0)]
