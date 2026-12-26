"""A map cropped to a boundary, and only the map (ADR 0038).

A catalog in ``display`` clip mode stores whole data and sends the tile server an
outline in the tile config. What is pinned here: the tile is transparent outside
it and opaque inside, a click answers what the map shows, a layer without an
outline is untouched, and the outline projected into a tile's CRS lands where
the geometry says rather than where its degrees would.
"""

import json

import numpy as np
from app.boundary import inside_mask
from rasterio.io import MemoryFile

from tests.conftest import CATALOG, COLLECTION, KVP_BASE, ORG, TILE_CONFIG, VARIABLE, overriding

#: Everything west of the prime meridian, as a GeoJSON polygon. The cropped half
#: of a world-sized tile is then the right half, which a test can read off.
WEST_HALF = {
    "type": "Polygon",
    "coordinates": [[[-180, -80], [0, -80], [0, 80], [-180, 80], [-180, -80]]],
}

KEY = f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{VARIABLE}"
GFI = overriding(KVP_BASE, REQUEST="GetFeatureInfo", INFOFORMAT="application/json", I="64", J="128")


def seed(fake_redis, seed_cog, boundary=None):
    config = dict(TILE_CONFIG)
    if boundary is not None:
        config["boundary"] = boundary
    fake_redis.store[KEY] = json.dumps(config)
    return seed_cog()


def alpha_of(png: bytes) -> np.ndarray:
    """The alpha channel: the last band, whether the PNG is RGBA (a tile) or value+alpha (a texture)."""
    with MemoryFile(png) as memfile, memfile.open() as src:
        return src.read(src.count)


def identify(client, i):
    return client.get(f"/{ORG}/wmts", params=overriding(GFI, I=str(i))).json()["value"]


class TestInsideMask:
    def test_a_tile_in_the_outlines_own_crs_splits_where_the_outline_does(self):
        # Eight degrees wide, outline covers the western half.
        mask = inside_mask(
            {"type": "Polygon", "coordinates": [[[0, 0], [4, 0], [4, 8], [0, 8], [0, 0]]]},
            (0, 0, 8, 8),
            "EPSG:4326",
            (8, 8),
        )

        assert mask[:, :3].all()
        assert not mask[:, 5:].any()

    def test_a_hole_and_the_gap_between_two_parts_are_outside(self):
        ring = [[0, 0], [6, 0], [6, 6], [0, 6], [0, 0]]
        hole = [[2, 2], [4, 2], [4, 4], [2, 4], [2, 2]]
        far = [[10, 0], [12, 0], [12, 6], [10, 6], [10, 0]]
        parts = {"type": "MultiPolygon", "coordinates": [[ring, hole], [far]]}

        mask = inside_mask(parts, (0, 0, 12, 12), "EPSG:4326", (24, 24))

        # Half a degree a pixel, rows from the north.
        assert mask[22, 1] and mask[22, 22]
        assert not mask[18, 6]
        assert not mask[18, 16]

    def test_the_outline_is_projected_into_a_mercator_tile(self):
        mask = inside_mask(WEST_HALF, (-20037508.34, -20037508.34, 20037508.34, 20037508.34), "EPSG:3857", (64, 64))

        # The prime meridian is the middle column of a world tile, in either CRS.
        assert mask[32, :30].all()
        assert not mask[32, 34:].any()


class TestTheMapIsCropped:
    def test_the_tile_is_transparent_outside_and_opaque_inside(self, client, fake_redis, seed_cog):
        seed(fake_redis, seed_cog, boundary=WEST_HALF)

        alpha = alpha_of(client.get(f"/{ORG}/wmts", params=KVP_BASE).content)

        assert alpha[128, 64] == 255
        assert alpha[128, 192] == 0

    def test_a_layer_without_an_outline_is_drawn_whole(self, client, fake_redis, seed_cog):
        seed(fake_redis, seed_cog)

        alpha = alpha_of(client.get(f"/{ORG}/wmts", params=KVP_BASE).content)

        assert alpha[128, 64] == 255
        assert alpha[128, 192] == 255


class TestAClickFollowsTheMap:
    def test_a_click_inside_reads_the_value(self, client, fake_redis, seed_cog):
        seed(fake_redis, seed_cog, boundary=WEST_HALF)

        assert identify(client, 64) is not None

    def test_a_click_outside_says_no_data(self, client, fake_redis, seed_cog):
        seed(fake_redis, seed_cog, boundary=WEST_HALF)

        assert identify(client, 192) is None

    def test_without_an_outline_the_same_click_reads_the_value(self, client, fake_redis, seed_cog):
        seed(fake_redis, seed_cog)

        assert identify(client, 192) is not None


#: A country's worth of slanting outline, with a hole, inside tile 4/9/8.
SLANTING = {
    "type": "MultiPolygon",
    "coordinates": [
        [
            [[33.9, -4.7], [41.9, -1.7], [41.0, -0.4], [35.0, -0.9], [33.9, -4.7]],
            [[36.0, -2.8], [38.0, -2.1], [37.0, -1.6], [36.0, -2.8]],
        ],
        [[[25.0, -15.0], [30.0, -12.0], [27.0, -9.0], [25.0, -15.0]]],
    ],
}


class TestAClickOnTheOutline:
    """A pixel the outline only crosses is drawn, so a click on it reads its value (#1080)."""

    ON_THE_TILE = {"TILEMATRIX": "4", "TILEROW": "8", "TILECOL": "9"}

    def test_every_pixel_beside_the_outline_answers_as_it_is_drawn(self, client, fake_redis, seed_cog):
        seed(fake_redis, seed_cog, boundary=SLANTING)
        tile = client.get(f"/{ORG}/wmts", params=overriding(KVP_BASE, **self.ON_THE_TILE))
        drawn = alpha_of(tile.content) > 0
        # Pixels with a neighbour that is not as they are: both sides of the outline.
        edge = np.zeros_like(drawn)
        for axis in (0, 1):
            for step in (1, -1):
                edge |= drawn != np.roll(drawn, step, axis)
        rows, columns = np.nonzero(edge)
        assert len(rows) > 100

        disagreeing = [
            (i, j)
            for j, i in zip(rows.tolist(), columns.tolist(), strict=True)
            if (self.click(client, i, j) is not None) != drawn[j, i]
        ]

        assert disagreeing == []

    def click(self, client, i, j):
        pixel = overriding(GFI, **self.ON_THE_TILE, I=str(i), J=str(j))
        return client.get(f"/{ORG}/wmts", params=pixel).json()["value"]


class TestTheEncodedTextureIsCroppedToo:
    """``encoded-preview.png`` reads the COG without going through the tile algorithm.

    It is what WeatherLayers draws and reads hover values from, so a crop that
    stopped at the tiles would leave the whole extent live on every layer built on it.
    """

    PATH = f"/{ORG}/{CATALOG}/{COLLECTION}/{VARIABLE}/encoded-preview.png"
    QUERY = {"time": "2026-03-23T12:00:00Z"}

    def test_the_texture_is_transparent_outside_and_opaque_inside(self, client, fake_redis, seed_cog):
        seed(fake_redis, seed_cog, boundary=WEST_HALF)

        response = client.get(self.PATH, params=self.QUERY)

        assert response.status_code == 200
        alpha = alpha_of(response.content)
        height, width = alpha.shape
        assert alpha[height // 2, width // 4] == 255
        assert alpha[height // 2, 3 * width // 4] == 0

    def test_without_an_outline_the_whole_extent_is_encoded(self, client, fake_redis, seed_cog):
        seed(fake_redis, seed_cog)

        alpha = alpha_of(client.get(self.PATH, params=self.QUERY).content)

        assert (alpha == 255).all()

    def test_the_values_inside_are_the_cogs_own(self, client, fake_redis, seed_cog):
        """Cropping masks pixels; it does not touch the ones it keeps."""
        seed(fake_redis, seed_cog, boundary=WEST_HALF)
        whole = client.get(self.PATH, params=self.QUERY)
        fake_redis.store[KEY] = json.dumps(TILE_CONFIG)
        uncropped = client.get(self.PATH, params=self.QUERY)

        def red(png):
            with MemoryFile(png) as memfile, memfile.open() as src:
                return src.read(1)

        cropped_red, whole_red = red(whole.content), red(uncropped.content)
        height, width = cropped_red.shape
        # Inside the outline both ways: the west half, clear of the poles it stops short of.
        inside = (slice(height // 4, 3 * height // 4), slice(0, width // 2 - 2))
        assert (cropped_red[inside] == whole_red[inside]).all()
