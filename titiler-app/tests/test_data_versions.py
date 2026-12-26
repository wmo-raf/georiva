"""Corrected data shows on the map straight away (#1080, bugs 1 to 3).

A COG is rewritten at the same key when its data is corrected, and GDAL answers
from its memory of the old one. Django publishes the data version of each
timestep in Redis; a worker that sees another version than the one it read last
drops what GDAL remembers first. A picture is ``immutable`` only when its ``v``
names both the render config and the data it was drawn from.

Read over a real in-process object store, because GDAL remembers nothing of a
file on disk.
"""

import json

import numpy as np
import pytest
from app import assets, config, freshness, vsicurl
from app.freshness import CogSource
from app.reader import ResilientReader
from rasterio.errors import RasterioIOError
from rasterio.io import MemoryFile

from tests.conftest import CATALOG, COG_SIZE, COLLECTION, ORG, TILE_CONFIG, cog_bytes

TIME = "2026-03-23T12:00:00Z"
FIELD = "20260323T120000"
IMMUTABLE = "public, max-age=31536000, immutable"
GLOBE = (-180.0, -90.0, 180.0, 90.0)
#: The tokens Django puts beside the range in the payload.
RENDER = {"texture_version": "aaaa1111", "style_version": "bbbb2222"}


@pytest.fixture
def layer(client, fake_redis, store, monkeypatch, request):
    """One variable whose COG is in an object store, as Django and ingestion leave it."""
    monkeypatch.setattr(config, "MINIO_HOST", store.base_url)
    for name, value in assets.gdal_options(store.base_url, "", "", "us-east-1").items():
        monkeypatch.setenv(name, value)

    class Layer:
        # Of its own per test: GDAL's memory is the process's.
        variable = f"v{abs(hash(request.node.nodeid)) % 10**8}"
        root = f"/{ORG}/{CATALOG}/{COLLECTION}"

        def key(self, variable):
            return f"{ORG}/{CATALOG}/{COLLECTION}/{variable}/2026/03/23/{variable}_120000.tif"

        def write(self, value, variable=None, size=COG_SIZE):
            data = np.full((size, size), value, dtype="float32")
            store.write(
                f"{config.MINIO_BUCKET_NAME}/{self.key(variable or self.variable)}",
                cog_bytes(data=data, bounds=GLOBE, crs="EPSG:4326"),
            )

        def publish(self, version, variable=None):
            name = f"georiva:data-versions:{ORG}:{CATALOG}:{COLLECTION}:{variable or self.variable}"
            fake_redis.hashes[name] = {FIELD: version} if version else {}

        def configure(self, variable=None, **changes):
            name = f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{variable or self.variable}"
            fake_redis.store[name] = json.dumps({**TILE_CONFIG, **RENDER, **changes})

        def get(self, leaf, **params):
            response = client.get(f"{self.root}/{self.variable}/{leaf}", params={"time": TIME, **params})
            assert response.status_code == 200, response.text
            return response

        def point(self):
            return self.get("point/10,10").json()["values"][0]

        def code(self, v=None):
            """The one code every pixel of the encoded texture holds, and its Cache-Control."""
            response = self.get("encoded-preview.png", **({"v": v} if v else {}))
            with MemoryFile(response.content) as memfile, memfile.open() as src:
                return int(src.read(1)[0, 0]), response.headers["cache-control"]

    made = Layer()
    made.configure()
    return made


class TestARewrittenCogIsReadAgain:
    @pytest.mark.parametrize("size", [COG_SIZE, 512])
    def test_a_point_and_a_texture_follow_the_new_version(self, layer, size):
        layer.write(10)
        layer.publish("one")
        assert layer.point() == 10

        layer.write(40, size=size)
        layer.publish("two")

        assert layer.point() == 40
        assert layer.code("aaaa1111-two") == (204, IMMUTABLE)

    def test_an_unchanged_cog_is_answered_from_memory(self, layer, store):
        layer.write(10)
        layer.publish("one")
        layer.point()
        asked = len(store.requests)

        layer.point()

        assert len(store.requests) == asked

    def test_a_cog_being_rewritten_is_read_afresh_each_time_and_kept_by_no_cache(self, layer):
        layer.write(10)
        layer.publish("one")
        layer.point()

        layer.publish("rewriting")
        layer.write(40)

        assert layer.point() == 40
        assert layer.code("aaaa1111-one") == (204, "no-store")
        assert layer.code("aaaa1111-rewriting") == (204, "no-store")

    def test_a_cog_redis_says_nothing_of_is_read_afresh_each_time(self, layer):
        layer.write(10)
        assert layer.point() == 10
        layer.write(40)
        assert layer.point() == 40

    def test_a_remote_cog_replaced_at_its_address_is_read_again(self, layer, store, fake_redis):
        path = store.unique_path()
        name = f"georiva:remote-assets:{ORG}:{CATALOG}:{COLLECTION}:{layer.variable}"
        fake_redis.hashes[name] = {FIELD: store.url_for(path), "published": "1"}
        for value, version in ((10, "one"), (40, "two")):
            data = np.full((COG_SIZE, COG_SIZE), value, dtype="float32")
            store.write(path, cog_bytes(data=data, bounds=GLOBE, crs="EPSG:4326"))
            layer.publish(version)
            assert layer.point() == value


class TestAVersionIsSeenOnlyOnceNothingOlderIsBeingRead:
    def test_a_reader_still_open_on_the_old_version_keeps_the_new_one_unsettled(self, store):
        path = store.unique_path()
        store.write(path)
        url = store.url_for(path)
        old, during, after = (CogSource(url, version) for version in ("one", "two", "two"))

        with ResilientReader(old):
            assert old.settled
            with ResilientReader(during):
                assert not during.settled, "the old reader may still put old bytes in GDAL's memory"
        with ResilientReader(after):
            assert after.settled

    def test_a_failed_open_is_no_reader(self, store):
        path = store.unique_path()
        url = store.url_for(path)
        with pytest.raises(RasterioIOError):
            ResilientReader(CogSource(url, "one"))

        store.write(path)
        after = CogSource(url, "two")
        with ResilientReader(after):
            assert after.settled

    def test_memory_that_cannot_be_dropped_settles_nothing(self, store, monkeypatch):
        path = store.unique_path()
        store.write(path)
        monkeypatch.setattr(vsicurl, "_partial_clear_cache", lambda: None)
        source = CogSource(store.url_for(path), "one")

        with ResilientReader(source):
            assert not source.settled


class TestOnlyWhatTheTokenDescribesIsImmutable:
    @pytest.mark.parametrize("leaf, render", [("encoded-preview.png", "aaaa1111"), ("preview.webp", "bbbb2222")])
    def test_a_single_variables_picture(self, layer, leaf, render):
        layer.write(10)
        layer.publish("one")

        def cached(**params):
            return layer.get(leaf, **params).headers["cache-control"]

        assert cached(v=f"{render}-one") == IMMUTABLE
        assert cached(v=f"{render}-zero") == "no-store", "other data"
        assert cached(v="cccc3333-one") == "no-store", "another range"
        assert cached(v=render) == "no-store", "a URL of the previous release"
        assert cached() == "no-store"

    def test_a_texture_asked_for_with_the_range_before_an_edit(self, layer):
        layer.write(10)
        layer.publish("one")
        layer.configure(vmax=100.0, texture_version="dddd4444")

        assert layer.code("aaaa1111-one") == (25, "no-store")
        assert layer.code("dddd4444-one") == (25, IMMUTABLE)

    def test_a_config_the_previous_release_wrote_still_draws(self, layer):
        layer.write(10)
        layer.publish("one")
        layer.configure(texture_version=None)

        assert layer.code("None-one") == (51, "no-store")

    def test_a_vector_texture_names_both_components(self, client, layer):
        u, v = f"{layer.variable}u", f"{layer.variable}v"
        for name, render in ((u, "aaaa1111"), (v, "eeee5555")):
            layer.write(10, variable=name)
            layer.publish("one", variable=name)
            layer.configure(variable=name, texture_version=render)

        def cached(token):
            query = {"u_variable": u, "v_variable": v, "time": TIME, "v": token}
            response = client.get(f"{layer.root}/vector-preview.png", params=query)
            assert response.status_code == 200, response.text
            return response.headers["cache-control"]

        assert cached("aaaa1111-one.eeee5555-one") == IMMUTABLE
        assert cached("eeee5555-one.aaaa1111-one") == "no-store"
        layer.publish("two", variable=v)
        assert cached("aaaa1111-one.eeee5555-one") == "no-store"
        assert cached("aaaa1111-one.eeee5555-two") == IMMUTABLE

    def test_a_failure_is_not_made_cacheable(self, layer, client):
        layer.publish("one")

        for leaf, render in (("encoded-preview.png", "aaaa1111"), ("preview.webp", "bbbb2222")):
            response = client.get(f"{layer.root}/{layer.variable}/{leaf}", params={"time": TIME, "v": f"{render}-one"})

            assert response.status_code == 404
            assert response.headers["cache-control"] == "no-store"

    def test_a_cog_rewritten_while_it_was_drawn(self, layer, monkeypatch):
        """What was read may be part old and part new: no cache keeps it."""
        layer.write(10)
        layer.publish("one")
        preview = ResilientReader.preview

        def overtaken(self, *args, **kwargs):
            image = preview(self, *args, **kwargs)
            layer.publish("rewriting")
            return image

        monkeypatch.setattr(ResilientReader, "preview", overtaken)

        assert layer.code("aaaa1111-one")[1] == "no-store"


def test_what_a_worker_has_seen_is_bounded(monkeypatch):
    monkeypatch.setattr(freshness, "SEEN_AT_MOST", 2)
    for name in "abc":
        with freshness.reading(CogSource(f"/data/{name}.tif", "one")):
            pass
    assert len(freshness._seen) <= 2
