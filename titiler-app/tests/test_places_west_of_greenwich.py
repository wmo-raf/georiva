"""A map kept on longitudes 0..360 is drawn and read west of Greenwich as east of it (#1077).

Every cell here holds its own longitude, -180..180, so the value a route answers says which
place it read. Django's value reads answer the same places alike
(``core/tests/test_values_longitudes.py`` asks it the same questions of the same grids).
"""

import json
import os

import icechunk
import numpy
import pytest
import zarr
from rasterio.enums import Resampling
from rasterio.io import MemoryFile

from tests import test_store_tiles
from tests.conftest import ORG, TILE_CONFIG, cog_bytes, kvp
from tests.test_store_tiles import FIELD, LEADS_HOURS, PALETTE, REFTIME, ROUTE, RUNS, publish

producer = test_store_tiles.producer

TIME = "2026-03-23T06:00:00Z"

#: The cell centres of each grid, 10° apart.
GRIDS = {
    "on the degree": numpy.arange(0.0, 360.0, 10.0),
    "repeating its first column": numpy.arange(0.0, 361.0, 10.0),
    "between degrees": numpy.arange(5.0, 360.0, 10.0),
}
LATITUDES = numpy.arange(85.0, -86.0, -10.0)


def signed(longitudes):
    return numpy.where(longitudes >= 180, longitudes - 360, longitudes)


def field(longitudes, dtype="float32"):
    return numpy.tile(signed(longitudes), (len(LATITUDES), 1)).astype(dtype)


def edges(longitudes):
    return (longitudes[0] - 5, -90.0, longitudes[-1] + 5, 90.0)


@pytest.fixture
def rendering(fake_redis):
    fake_redis.store[PALETTE] = json.dumps({**TILE_CONFIG, "vmin": -180.0, "vmax": 180.0})
    return fake_redis


class Held:
    """A field held as each kind of asset this service reads."""

    def __init__(self, tmp_path, producer, seed_cog, store, fake_redis):
        self.tmp_path, self.producer, self.seed_cog, self.object_store = tmp_path, producer, seed_cog, store
        self.fake_redis = fake_redis

    def put(self, kind, longitudes):
        getattr(self, kind)(longitudes)

    def ours(self, longitudes):
        self.seed_cog(time=TIME, reftime=REFTIME, data=field(longitudes), bounds=edges(longitudes), crs="EPSG:4326")

    def remote(self, longitudes):
        path = self.object_store.unique_path()
        self.object_store.write(path, cog_bytes(edges(longitudes), field(longitudes), crs="EPSG:4326"))
        publish(self.fake_redis, {FIELD: self.object_store.url_for(path)})

    def upstream_store(self, longitudes):
        href = self._store(longitudes, {"t": field(longitudes, "f8")})
        publish(self.fake_redis, {FIELD: self._entry(href, array="t")})

    def vector(self, longitudes):
        """A wind of 3 by 4, twice as strong west of Greenwich."""
        west = numpy.where(field(longitudes) < 0, 2.0, 1.0)
        href = self._store(longitudes, {"u": 3 * west, "v": 4 * west})
        publish(
            self.fake_redis, {FIELD: self._entry(href, vector={"u": "u", "v": "v", "transform": "vector_magnitude"})}
        )

    @staticmethod
    def _entry(href, **said):
        return json.dumps({"store": href, "chunk_locations": {}, "allow_http": True, **said})

    def _store(self, longitudes, arrays, *, packed_by=None):
        """`packed_by` is the scale its latitudes and longitudes are packed with, past an offset of 1."""
        _handler, base = self.producer
        folder = os.path.join(self.tmp_path, "global", "v1.icechunk")
        session = icechunk.Repository.create(icechunk.local_filesystem_storage(folder)).writable_session("main")
        root = session.store
        grid = {"latitude": LATITUDES, "longitude": longitudes}
        for name, values in grid.items():
            kept, attributes = {"dtype": "f8"}, {}
            if packed_by:
                values = numpy.round((values - 1) / packed_by)
                kept, attributes = {"dtype": "i4"}, {"scale_factor": packed_by, "add_offset": 1.0, "units": "degrees"}
            held = zarr.create_array(root, name=name, shape=values.shape, dimension_names=[name], **kept)
            held[:] = values
            held.attrs.update(attributes)
        runs = [int(numpy.datetime64(run.rstrip("Z"), "s").astype("int64")) for run in RUNS]
        for name, values, units in (
            ("init_time", runs, "seconds since 1970-01-01"),
            ("lead_time", [hours * 3600 for hours in LEADS_HOURS], "seconds"),
        ):
            times = zarr.create_array(root, name=name, shape=(len(values),), dtype="i8", dimension_names=[name])
            times[:] = values
            times.attrs.update({"units": units})
        shape = (len(LATITUDES), len(longitudes))
        for name, values in arrays.items():
            array = zarr.create_array(
                root,
                name=name,
                shape=(len(RUNS), len(LEADS_HOURS), *shape),
                chunks=(1, 1, *shape),
                dtype="f8",
                dimension_names=["init_time", "lead_time", "latitude", "longitude"],
            )
            array[1, 1] = values
        session.commit("build")
        return f"{base}/global/v1.icechunk"


@pytest.fixture
def held(tmp_path, producer, seed_cog, store, rendering):
    return Held(tmp_path, producer, seed_cog, store, rendering)


def ask(client, path, **query):
    return client.get(f"{ROUTE}{path}", params={"time": TIME, "reftime": REFTIME, **query})


def value(client, lon, lat=5.0):
    response = ask(client, f"/point/{lon},{lat}")
    assert response.status_code == 200, response.text
    return response.json()["values"][0]


def click(client, column):
    """The value a GetFeatureInfo at ``column`` of the world's 256, near the equator, finds."""
    query = kvp(REQUEST="GetFeatureInfo", INFOFORMAT="application/json", I=column, J="124", TIME=TIME, REFTIME=REFTIME)
    response = client.get(f"/{ORG}/wmts", params=query)
    assert response.status_code == 200, response.text
    return response.json()["value"]


def pixels(response):
    assert response.status_code == 200, response.text
    with MemoryFile(response.content) as memory, memory.open() as picture:
        return picture.read().astype(int)


KINDS = ["ours", "remote", "upstream_store"]


@pytest.mark.parametrize("grid", GRIDS)
@pytest.mark.parametrize("kind", KINDS)
class TestAGlobalGridFrom0To360:
    def test_a_point_is_read_either_side_of_greenwich(self, client, held, kind, grid):
        held.put(kind, GRIDS[grid])

        for place in (-177, -93, -17, -3, 3, 38, 134):
            assert abs(value(client, place) - place) <= 5, place

    def test_a_point_just_west_of_the_180_line_is_still_read(self, client, held, kind, grid):
        held.put(kind, GRIDS[grid])

        # Its cell is centred on 180, which is 180 west, or on 175.
        assert value(client, 179) in (-180, 175)

    def test_statistics_of_an_area_across_greenwich_count_both_sides(self, client, held, kind, grid):
        held.put(kind, GRIDS[grid])
        area = {
            "type": "Feature",
            "properties": {},
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[-40, 0], [40, 0], [40, 20], [-40, 20], [-40, 0]]],
            },
        }

        response = client.post(f"{ROUTE}/statistics", params={"time": TIME, "reftime": REFTIME}, json=area)

        assert response.status_code == 200, response.text
        [band] = response.json()["properties"]["statistics"].values()
        assert band["min"] <= -35
        assert band["max"] >= 35
        assert band["mean"] == pytest.approx(0, abs=0.1)

    def test_tiles_west_of_greenwich_are_drawn(self, client, held, kind, grid):
        held.put(kind, GRIDS[grid])

        west = pixels(ask(client, "/tiles/WebMercatorQuad/1/0/0.png"))
        east = pixels(ask(client, "/tiles/WebMercatorQuad/1/1/0.png"))

        assert (west[3] == 255).all()
        # Redder the further east: this palette is (i, 0, 255 - i).
        assert west[0].max() < 128 + 10
        # The last 5° are the western half of the cell centred on 180, laid out at 180 west.
        assert east[0][:, :248].min() > 128 - 10

    def test_the_whole_picture_says_it_lies_from_180_west(self, client, held, kind, grid):
        held.put(kind, GRIDS[grid])

        response = ask(client, "/encoded-preview.png")

        west, _south, east, _north = map(float, response.headers["X-Image-Bounds"].split(","))
        assert (west, east) == ((-180, 180) if grid == "between degrees" else (-185, 175))
        row = pixels(response)[0][9]
        assert len(row) == 36
        assert (numpy.diff(row) > 0).all()


@pytest.mark.parametrize("grid", GRIDS)
def test_a_vector_is_computed_west_of_greenwich(client, held, grid):
    held.vector(GRIDS[grid])

    assert value(client, -17) == pytest.approx(10.0)
    assert value(client, 38) == pytest.approx(5.0)


@pytest.mark.parametrize("kind", KINDS)
def test_a_click_west_of_greenwich_is_answered(client, held, kind):
    held.put(kind, GRIDS["on the degree"])

    query = kvp(REQUEST="GetFeatureInfo", INFOFORMAT="application/json", I="112", J="124")
    response = client.get(f"/{ORG}/wmts", params={**query, "TIME": TIME, "REFTIME": REFTIME})

    assert response.status_code == 200, response.text
    assert response.json()["longitude"] == pytest.approx(-21.8, abs=0.1)
    assert response.json()["value"] == -20


@pytest.mark.parametrize("kind", KINDS)
class TestAGridReadAsItIs:
    def test_one_from_180_west(self, client, held, kind):
        held.put(kind, numpy.arange(-180.0, 180.0, 10.0))

        assert value(client, -17) == -20
        assert value(client, 38) == 40
        assert ask(client, "/encoded-preview.png").headers["X-Image-Bounds"] == "-185.0,-90.0,175.0,90.0"

    def test_a_regional_one_across_the_180_line(self, client, held, kind):
        held.put(kind, numpy.arange(150.0, 211.0, 10.0))

        assert value(client, 167) == 170
        assert ask(client, "/encoded-preview.png").headers["X-Image-Bounds"] == "145.0,-90.0,215.0,90.0"


@pytest.mark.parametrize("scale", [0.5, 0.01])
def test_a_store_whose_latitudes_and_longitudes_are_packed_is_placed_by_their_real_values(client, held, scale):
    longitudes = numpy.arange(5.0, 80.0, 10.0)
    href = held._store(longitudes, {"t": field(longitudes, "f8")}, packed_by=scale)
    publish(held.fake_redis, {FIELD: held._entry(href, array="t")})

    for place in (5, 35, 75):
        assert value(client, place) == place


@pytest.mark.parametrize("kind", KINDS)
def test_a_regional_grid_wholly_west_of_greenwich_is_moved_there_whole(client, held, kind):
    held.put(kind, numpy.arange(330.0, 351.0, 10.0))

    assert value(client, -17) == -20
    assert ask(client, "/encoded-preview.png").headers["X-Image-Bounds"] == "-35.0,-90.0,-5.0,90.0"


@pytest.mark.parametrize("west", [-185.0, -5.0])
def test_a_file_that_says_no_projection_is_taken_to_be_in_degrees(client, rendering, seed_cog, west):
    """As core takes it, on either layout of its longitudes."""
    longitudes = numpy.arange(west + 5, west + 360, 10.0)
    seed_cog(time=TIME, reftime=REFTIME, data=field(longitudes), bounds=edges(longitudes), crs=None)

    assert value(client, -17) == -20
    assert value(client, 38) == 40
    assert ask(client, "/encoded-preview.png").headers["X-Image-Bounds"] == "-185.0,-90.0,175.0,90.0"
    assert ask(client, "/tiles/WebMercatorQuad/1/0/0.png", rescale="-180,180").status_code == 200
    # A click at 178 E: stored from 180 west, its last column ends at 175 and is not joined to its first.
    assert click(client, "254") == (None if west < -5 else -180)


def test_a_file_that_says_no_projection_and_is_not_in_degrees_is_placed_nowhere(client, rendering, seed_cog):
    seed_cog(time=TIME, reftime=REFTIME, data=field(GRIDS["on the degree"]), bounds=(2e5, 0, 9e5, 1e6), crs=None)

    assert click(client, "128") is None


def test_a_packed_file_keeps_its_scale_its_gaps_and_its_mask(client, rendering, seed_cog):
    longitudes = GRIDS["on the degree"]
    stored = (field(longitudes) * 10).astype("int16")
    stored[:, 34] = -9999  # 20 W
    packing = {"dtype": "int16", "scale": 0.1, "nodata": -9999, "crs": "EPSG:4326", "bounds": edges(longitudes)}
    seed_cog(time=TIME, reftime=REFTIME, data=stored, **packing)

    assert value(client, -28) == pytest.approx(-30)
    assert value(client, -17) is None

    shown = numpy.ones(stored.shape, bool)
    shown[:, 33] = False  # 30 W
    seed_cog(time=TIME, reftime=REFTIME, data=stored, valid=shown, **{**packing, "nodata": None})

    assert value(client, -28) is None
    assert value(client, -38) == pytest.approx(-40)


def test_a_map_of_the_world_is_drawn_from_the_file_s_overviews(client, rendering, seed_cog):
    """A large file is not read whole for a small picture of it."""
    import rasterio

    data = numpy.zeros((512, 1024), "float32")
    path = seed_cog(time=TIME, reftime=REFTIME, data=data, bounds=(0, -90, 360, 90), crs="EPSG:4326")
    with rasterio.open(path, "r+") as cog:
        cog.build_overviews([2, 4, 8], Resampling.nearest)
    # Every overview says 180 where the full raster says 0, so the picture shows which was read.
    for level in range(3):
        with rasterio.open(path, "r+", OVERVIEW_LEVEL=level) as overview:
            overview.write(numpy.full((overview.height, overview.width), 180, "float32"), 1)

    drawn = pixels(ask(client, "/tiles/WebMercatorQuad/0/0/0.png"))

    assert (drawn[0][drawn[3] > 0] == 255).all()


def test_a_click_a_projection_does_not_reach_finds_nothing(client, rendering, seed_cog):
    """A geostationary satellite has no coordinates for the far side of the Earth."""
    seed_cog(
        time=TIME,
        reftime=REFTIME,
        data=numpy.full((10, 10), 7.0, "float32"),
        bounds=(-5e6, -5e6, 5e6, 5e6),
        crs="+proj=geos +h=35785831 +lon_0=0 +sweep=y +ellps=WGS84",
    )
    asked = kvp(REQUEST="GetFeatureInfo", INFOFORMAT="application/json", J="124", TIME=TIME, REFTIME=REFTIME)

    there, here = (client.get(f"/{ORG}/wmts", params={**asked, "I": column}) for column in ("20", "128"))

    assert there.status_code == 200, there.text
    assert there.json()["value"] is None
    assert here.json()["value"] == 7.0
