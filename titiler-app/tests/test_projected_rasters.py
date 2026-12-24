"""A raster in a projected CRS is drawn where it is (#1074).

Every cell of the fixtures holds its own latitude, so a pixel drawn in the
wrong place holds a value of another.
"""

import json

import numpy as np
import pytest
from rasterio.io import MemoryFile
from rasterio.transform import from_bounds
from rasterio.warp import transform, transform_bounds

from tests.conftest import CATALOG, COLLECTION, ORG, TILE_CONFIG, VARIABLE

TIME = "2026-03-23T12:00:00Z"
ROUTE = f"/{ORG}/{CATALOG}/{COLLECTION}/{VARIABLE}"
LO, HI = -40.0, 40.0

# An equal-area grid over Africa, whose rows are not evenly spaced in latitude: 50 km cells.
AFRICA = "EPSG:6933"
AFRICA_BOUNDS = (-2_000_000.0, -4_000_000.0, 5_000_000.0, 4_500_000.0)
# A global grid whose first and last rows are centred on the poles.
GLOBE_BOUNDS = (-180.5, -90.5, 179.5, 90.5)


def latitudes(crs, bounds, width, height):
    grid = from_bounds(*bounds, width, height)
    x, y = np.meshgrid(grid.c + (np.arange(width) + 0.5) * grid.a, grid.f + (np.arange(height) + 0.5) * grid.e)
    if crs == "EPSG:4326":
        return y.astype("float32")
    _, lats = transform(crs, "EPSG:4326", x.ravel(), y.ravel())
    return np.asarray(lats, dtype="float32").reshape(height, width)


@pytest.fixture
def ranged(fake_redis):
    for variable in (VARIABLE, "u10", "v10"):
        fake_redis.store[f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{variable}"] = json.dumps(
            {**TILE_CONFIG, "vmin": LO, "vmax": HI, "palette": None}
        )


def decoded(response, band=0):
    """``(values, alpha)`` of a texture, unscaled as a client does."""
    assert response.status_code == 200, response.text
    with MemoryFile(response.content) as file, file.open() as png:
        pixels = png.read()
    return LO + pixels[band].astype(float) * (HI - LO) / 255, pixels[-1]


def assert_rows_hold_their_latitude(values, alpha, bounds):
    rows = len(values)
    south, north = bounds[1], bounds[3]
    lats = north - (np.arange(rows) + 0.5) * (north - south) / rows
    held = alpha > 0
    assert held.mean() > 0.9
    # Half a cell (0.3° at most here), and the texture's 8 bits.
    assert np.abs(values - lats[:, None])[held].max() < 0.6


class TestAProjectedRastersTexture:
    """It is laid over the extent the Item records, in longitude and latitude."""

    def test_its_rows_are_of_even_latitude(self, client, ranged, seed_cog):
        seed_cog(data=latitudes(AFRICA, AFRICA_BOUNDS, 140, 170), bounds=AFRICA_BOUNDS, crs=AFRICA)

        response = client.get(f"{ROUTE}/encoded-preview.png", params={"time": TIME})

        extent = transform_bounds(AFRICA, "EPSG:4326", *AFRICA_BOUNDS)
        said = [float(edge) for edge in response.headers["X-Image-Bounds"].split(",")]
        np.testing.assert_allclose(said, extent, atol=1e-6)
        assert_rows_hold_their_latitude(*decoded(response), extent)

    def test_a_vector_pairs_too(self, client, ranged, seed_cog):
        for variable in ("u10", "v10"):
            seed_cog(
                variable=variable,
                data=latitudes(AFRICA, AFRICA_BOUNDS, 140, 170),
                bounds=AFRICA_BOUNDS,
                crs=AFRICA,
            )

        response = client.get(
            f"/{ORG}/{CATALOG}/{COLLECTION}/vector-preview.png",
            params={"u_variable": "u10", "v_variable": "v10", "time": TIME},
        )

        assert_rows_hold_their_latitude(*decoded(response), transform_bounds(AFRICA, "EPSG:4326", *AFRICA_BOUNDS))


@pytest.mark.parametrize(
    ("crs", "bounds", "width", "height", "tile"),
    [
        (AFRICA, AFRICA_BOUNDS, 140, 170, (4, 8, 7)),
        # Its edges lie half a cell past the poles and the antimeridian, and it is drawn all the same.
        ("EPSG:4326", GLOBE_BOUNDS, 360, 181, (4, 0, 7)),
        ("EPSG:4326", GLOBE_BOUNDS, 360, 181, (4, 8, 7)),
    ],
)
def test_a_tile_draws_each_place_with_its_own_value(client, fake_redis, seed_cog, crs, bounds, width, height, tile):
    from app.reader import ResilientReader

    path = seed_cog(data=latitudes(crs, bounds, width, height), bounds=bounds, crs=crs)
    z, x, y = tile

    with ResilientReader(path) as src:
        image = src.tile(x, y, z)

    edges = image.bounds
    ys = edges[3] - (np.arange(256) + 0.5) * (edges[3] - edges[1]) / 256
    _, lats = transform("EPSG:3857", "EPSG:4326", [edges[0]] * 256, ys)
    assert not np.ma.getmaskarray(image.array).any()
    assert np.abs(image.array[0].data - np.asarray(lats)[:, None]).max() < 0.52
