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


#: Cairo, far enough from the equator for a projection to matter, and grids of 10 km cells it is on: Africa in Web
#: Mercator, and a UTM one whose edges follow no meridian.
CAIRO = (31.24, 30.04)
AROUND_CAIRO = [
    ("EPSG:3857", (-2_000_000.0, -4_200_000.0, 6_000_000.0, 4_600_000.0)),
    ("EPSG:32636", (-400_000.0, 0.0, 1_400_000.0, 4_500_000.0)),
]
CELL = 10_000


@pytest.mark.parametrize(("crs", "bounds"), AROUND_CAIRO)
@pytest.mark.parametrize("texture", ["encoded", "vector"])
@pytest.mark.parametrize("max_size", [4096, 100])
class TestALandmarkOnAProjectedRaster:
    """A square of 110 km around Cairo holds 30 and everywhere else 0 (#1080)."""

    @pytest.fixture
    def drawn(self, client, ranged, seed_cog, crs, bounds, texture, max_size):
        width, height = (int((bounds[i + 2] - bounds[i]) / CELL) for i in (0, 1))
        (x,), (y,) = transform("EPSG:4326", crs, [CAIRO[0]], [CAIRO[1]])
        column, row = int((x - bounds[0]) / CELL), int((bounds[3] - y) / CELL)
        data = np.zeros((height, width), dtype="float32")
        data[row - 5 : row + 6, column - 5 : column + 6] = 30.0
        for variable in (VARIABLE,) if texture == "encoded" else ("u10", "v10"):
            seed_cog(variable=variable, data=data, bounds=bounds, crs=crs)

        params = {"time": TIME, "max_size": max_size}
        if texture == "encoded":
            response = client.get(f"{ROUTE}/encoded-preview.png", params=params)
        else:
            response = client.get(
                f"/{ORG}/{CATALOG}/{COLLECTION}/vector-preview.png",
                params={**params, "u_variable": "u10", "v_variable": "v10"},
            )
        values, alpha = decoded(response)
        # Where a page lays it: over the extent the catalog records.
        west, south, east, north = transform_bounds(crs, "EPSG:4326", *bounds)
        rows, columns = values.shape
        lons = west + (np.arange(columns) + 0.5) * (east - west) / columns
        lats = north - (np.arange(rows) + 0.5) * (north - south) / rows
        return values, alpha > 0, *np.meshgrid(lons, lats)

    def test_it_is_drawn_at_its_longitude_and_latitude(self, drawn):
        values, _held, lons, lats = drawn

        there = values > 15
        assert there.any()
        pixel = max(lons[0, 1] - lons[0, 0], lats[0, 0] - lats[1, 0])
        # A cell is at most 0.11 degrees, and the square's centre up to half of one from Cairo.
        assert abs(lons[there].mean() - CAIRO[0]) < 0.06 + pixel / 2
        assert abs(lats[there].mean() - CAIRO[1]) < 0.06 + pixel / 2

    def test_no_value_is_blended_with_its_neighbours(self, drawn):
        values, held, _lons, _lats = drawn

        steps = np.unique(values[held])
        assert len(steps) == 2
        np.testing.assert_allclose(steps, [0, 30], atol=0.2)

    def test_only_places_on_the_raster_are_drawn(self, drawn, crs, bounds):
        _values, held, lons, lats = drawn

        x, y = (np.reshape(axis, held.shape) for axis in transform("EPSG:4326", crs, lons.ravel(), lats.ravel()))
        # How far inside the raster's edges, in metres; a pixel the edge runs through is either.
        inside = np.minimum.reduce([x - bounds[0], bounds[2] - x, y - bounds[1], bounds[3] - y])
        pixel = max(CELL, 1.3 * 111_320 * max(lons[0, 1] - lons[0, 0], lats[0, 0] - lats[1, 0]))
        assert held[inside > pixel].all()
        assert not held[inside < -pixel].any()
        if crs == "EPSG:32636":
            assert (inside < -pixel).any()  # the extent holds places the raster does not


def test_a_boundary_crops_a_projected_rasters_texture_in_place(client, fake_redis, seed_cog):
    crs, bounds = AROUND_CAIRO[1]
    seed_cog(data=np.full((450, 180), 30.0, dtype="float32"), bounds=bounds, crs=crs)
    ring = [[30.0, 28.0], [33.0, 28.0], [33.0, 31.0], [30.0, 31.0], [30.0, 28.0]]
    fake_redis.store[f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{VARIABLE}"] = json.dumps(
        {**TILE_CONFIG, "vmin": LO, "vmax": HI, "boundary": {"type": "Polygon", "coordinates": [ring]}}
    )

    _, alpha = decoded(client.get(f"{ROUTE}/encoded-preview.png", params={"time": TIME}))

    west, south, east, north = transform_bounds(crs, "EPSG:4326", *bounds)
    rows, columns = np.nonzero(alpha)
    height, width = alpha.shape
    edges = [
        west + columns.min() * (east - west) / width,
        north - (rows.max() + 1) * (north - south) / height,
        west + (columns.max() + 1) * (east - west) / width,
        north - rows.min() * (north - south) / height,
    ]
    np.testing.assert_allclose(edges, [30.0, 28.0, 33.0, 31.0], atol=0.12)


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


class TestARasterCrossingTheAntimeridian:
    """It is laid over every longitude, and drawn as sharp as its cells all the same (#1080)."""

    #: Fiji and the seas around it in EPSG:3832, whose metres run on past 180: cells of 15 km, 0.13 degrees.
    CRS, BOUNDS, SIZE = "EPSG:3832", (2_000_000.0, -3_000_000.0, 5_000_000.0, 0.0), 200
    SUVA = (178.44, -18.14)
    APIA = (-171.77, -13.83)

    @pytest.fixture
    def data(self):
        """Five cells a side around Suva hold 30, as many around Apia -30, and the rest 0."""
        data = np.zeros((self.SIZE, self.SIZE), dtype="float32")
        grid = from_bounds(*self.BOUNDS, self.SIZE, self.SIZE)
        for place, value in ((self.SUVA, 30.0), (self.APIA, -30.0)):
            (x,), (y,) = transform("EPSG:4326", self.CRS, [place[0]], [place[1]])
            column, row = int((x - grid.c) / grid.a), int((y - grid.f) / grid.e)
            data[row - 2 : row + 3, column - 2 : column + 3] = value
        return data

    @pytest.fixture(params=["encoded", "vector"])
    def ask(self, request, client, ranged, seed_cog, data):
        def asked(**params):
            for variable in (VARIABLE, "u10", "v10"):
                seed_cog(variable=variable, data=data, bounds=self.BOUNDS, crs=self.CRS)
            if request.param == "encoded":
                return client.get(f"{ROUTE}/encoded-preview.png", params={"time": TIME, **params})
            return client.get(
                f"/{ORG}/{CATALOG}/{COLLECTION}/vector-preview.png",
                params={"u_variable": "u10", "v_variable": "v10", "time": TIME, **params},
            )

        return asked

    def test_it_keeps_the_extent_the_catalog_records(self, ask):
        west, south, east, north = map(float, ask().headers["X-Image-Bounds"].split(","))

        assert (west, east) == (-180, 180)
        np.testing.assert_allclose([south, north], [-26.16, 0], atol=0.02)

    def test_a_pixel_is_no_larger_than_a_cell(self, ask):
        response = ask()
        values, _ = decoded(response)
        west, south, east, north = map(float, response.headers["X-Image-Bounds"].split(","))

        assert (east - west) / values.shape[1] <= 0.136
        assert (north - south) / values.shape[0] <= 0.136

    def test_places_on_both_sides_of_it_are_where_they_are(self, ask):
        response = ask()
        values, alpha = decoded(response)
        west, south, east, north = map(float, response.headers["X-Image-Bounds"].split(","))
        height, width = values.shape

        for (lon, lat), there in ((self.SUVA, values > 15), (self.APIA, values < -15)):
            rows, columns = np.nonzero(there & (alpha > 0))
            # Five cells of 15 km.
            assert 0.5 < (columns.max() + 1 - columns.min()) * (east - west) / width < 0.9
            assert abs(west + (columns.mean() + 0.5) * (east - west) / width - lon) < 0.15
            assert abs(north - (rows.mean() + 0.5) * (north - south) / height - lat) < 0.15

    def test_it_is_no_longer_than_asked(self, ask):
        values, _ = decoded(ask(max_size=500))

        assert values.shape[1] == 500

    @pytest.mark.parametrize("texture", ["encoded-preview", "vector-preview"])
    def test_no_request_makes_it_larger_than_the_cap(self, client, ranged, seed_cog, texture):
        """Round the globe there are 8,000 cells of 5 km, and more of any finer raster."""
        for variable in (VARIABLE, "u10", "v10"):
            seed_cog(
                variable=variable,
                data=np.zeros((50, 200), "float32"),
                bounds=(3_000_000.0, -250_000.0, 4_000_000.0, 0.0),
                crs=self.CRS,
            )
        address, params = f"{ROUTE}/encoded-preview.png", {}
        if texture == "vector-preview":
            address = f"/{ORG}/{CATALOG}/{COLLECTION}/vector-preview.png"
            params = {"u_variable": "u10", "v_variable": "v10"}

        drawn = client.get(address, params={"time": TIME, "max_size": 1_000_000, **params})

        assert decoded(drawn)[0].shape[1] == 4096


def test_a_grid_over_the_pole_is_drawn_as_sharp_as_its_cells(client, ranged, seed_cog):
    """Every longitude is on it, and one that crosses 180 is its own."""
    seed_cog(data=np.zeros((200, 200), "float32"), bounds=(-3e6, -3e6, 3e6, 3e6), crs="EPSG:3413")

    values, _ = decoded(client.get(f"{ROUTE}/encoded-preview.png", params={"time": TIME}))

    # Cells of 30 km, 0.27 degrees.
    assert 360 / values.shape[1] <= 0.28


class TestAGridOfDegreesThatAreNotFromGreenwich:
    """Longitudes counted from Paris, in grads: a CRS that calls itself geographic, and a GeoTIFF can declare."""

    CRS, BOUNDS = "EPSG:4811", (-12.0, 20.0, 12.0, 42.0)

    @pytest.fixture
    def texture(self, client, ranged, seed_cog):
        grid = from_bounds(*self.BOUNDS, 240, 220)
        x, y = np.meshgrid(grid.c + (np.arange(240) + 0.5) * grid.a, grid.f + (np.arange(220) + 0.5) * grid.e)
        lons, _ = transform(self.CRS, "EPSG:4326", x.ravel(), y.ravel())
        for variable in (VARIABLE, "u10", "v10"):
            seed_cog(
                variable=variable,
                data=np.asarray(lons, "float32").reshape(220, 240),
                bounds=self.BOUNDS,
                crs=self.CRS,
            )
        return client

    @pytest.mark.parametrize(
        "address",
        [f"{ROUTE}/encoded-preview.png", f"/{ORG}/{CATALOG}/{COLLECTION}/vector-preview.png"],
    )
    def test_its_texture_is_over_true_longitudes(self, texture, address):
        response = texture.get(address, params={"time": TIME, "u_variable": "u10", "v_variable": "v10"})

        values, alpha = decoded(response)
        said = [float(edge) for edge in response.headers["X-Image-Bounds"].split(",")]
        np.testing.assert_allclose(said, transform_bounds(self.CRS, "EPSG:4326", *self.BOUNDS), atol=1e-6)
        lons = said[0] + (np.arange(values.shape[1]) + 0.5) * (said[2] - said[0]) / values.shape[1]
        # A cell of 0.09 degrees, and the texture's 8 bits over 80.
        assert np.abs(values - lons)[alpha > 0].max() < 0.45

    def test_a_point_reads_the_same_place(self, texture):
        response = texture.get(f"{ROUTE}/point/3.05,36.75", params={"time": TIME})

        assert response.json()["values"][0] == pytest.approx(3.05, abs=0.1)


@pytest.mark.parametrize(
    ("crs", "plain"),
    [
        ("EPSG:4326", True),
        ("OGC:CRS84", True),
        ("EPSG:4210", True),  # Arc 1960: another datum, some 300 m off
        ("+proj=longlat +R=6371229 +no_defs", True),  # a weather model's sphere
        ("+proj=longlat +a=6371229 +b=6371229 +towgs84=0,0,0 +no_defs", True),
        ("EPSG:4811", False),  # Voirol 1875 (Paris), in grads
        ("EPSG:4813", False),  # Batavia (Jakarta)
        ("+proj=ob_tran +o_proj=longlat +o_lon_p=0 +o_lat_p=40 +lon_0=20 +to_meter=0.0174532925199433", False),
        ("+proj=ob_tran +o_proj=longlat +o_lon_p=0 +o_lat_p=90 +lon_0=0 +to_meter=0.0174532925199433", True),
        ("EPSG:3857", False),
    ],
)
def test_what_counts_as_longitude_and_latitude(crs, plain):
    """The same list as Django's, in ``geoprocessing/tests/test_placement.py``."""
    from app.longitudes import is_lon_lat
    from rasterio.crs import CRS

    assert is_lon_lat(CRS.from_user_input(crs)) is plain
