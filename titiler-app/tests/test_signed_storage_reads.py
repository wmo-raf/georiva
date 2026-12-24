"""Our own COGs are read signed, so a Restricted prefix still draws (#889, ADR 0057 §6).

The assets bucket's policy denies anonymous reads under every Restricted
prefix. Tiles, previews, ``/info``, ``/statistics`` and point reads follow
visibility only, so this service must not be anonymous to the bucket: it reads
with the MinIO credentials it already holds, and the Deny (``Principal: *``)
never reaches it. Which collection is Restricted is not known here, and need
not be — every read of our storage is signed alike (ADR 0015).

Like the storage-recovery suite, these read over a real in-process object
store, here one that refuses whatever is not signed.
"""

import json

import numpy as np
import pytest
from app import assets, config, vsicurl
from app.reader import ResilientReader, is_not_found
from rasterio.errors import RasterioIOError
from rasterio.io import MemoryFile

from tests.conftest import (
    CATALOG,
    COG_SIZE,
    COLLECTION,
    ORG,
    SIGNING_ACCESS_KEY,
    TILE_CONFIG,
    VARIABLE,
    cog_bytes,
)

TIME = "2026-03-23T12:00:00Z"
KEY_DIR = f"{ORG}/{CATALOG}/{COLLECTION}/{{variable}}/2026/03/23/{{variable}}_120000.tif"


class TestWhereOurCogsAreRead:
    def test_an_object_store_is_read_through_the_signed_s3_handler(self, monkeypatch):
        monkeypatch.setattr(config, "MINIO_HOST", "http://georiva-minio:9000")

        assert assets.address("kenya/a/b/t/2026/03/23/t_120000.tif") == (
            "/vsis3/georiva-assets/kenya/a/b/t/2026/03/23/t_120000.tif"
        )

    def test_a_directory_is_read_as_files(self, monkeypatch, tmp_path):
        monkeypatch.setattr(config, "MINIO_HOST", str(tmp_path))

        assert assets.address("kenya/t.tif") == f"{tmp_path}/georiva-assets/kenya/t.tif"


class TestHowGdalIsLetIn:
    def test_the_service_credentials_sign_every_read_at_the_internal_endpoint(self):
        options = assets.gdal_options("http://georiva-minio:9000", "user", "secret", "us-east-1")

        assert options == {
            "AWS_S3_ENDPOINT": "georiva-minio:9000",
            "AWS_HTTPS": "NO",
            "AWS_VIRTUAL_HOSTING": "FALSE",
            "AWS_ACCESS_KEY_ID": "user",
            "AWS_SECRET_ACCESS_KEY": "secret",
            "AWS_REGION": "us-east-1",
        }

    def test_the_login_is_the_one_the_app_uses(self):
        """Compose fills in the bundled storage's login for whichever of the pair .env leaves out (#1085)."""
        root = {"MINIO_ROOT_USER": "root", "MINIO_ROOT_PASSWORD": "rootpass"}

        assert config.storage_login({"MINIO_ACCESS_KEY": "theirs", "MINIO_SECRET_KEY": "theirsecret", **root}) == (
            "theirs",
            "theirsecret",
        )
        # A key without a secret of its own: the password goes with its own user.
        assert config.storage_login({"MINIO_ACCESS_KEY": "theirs", "MINIO_SECRET_KEY": "rootpass", **root}) == (
            "root",
            "rootpass",
        )
        assert config.storage_login({"MINIO_ACCESS_KEY": "user", "MINIO_SECRET_KEY": "secret"}) == ("user", "secret")
        assert config.storage_login({}) == ("", "")

    def test_an_https_endpoint_is_spoken_to_over_https(self):
        options = assets.gdal_options("https://minio.example.org", "user", "secret", "us-east-1")

        assert options["AWS_S3_ENDPOINT"] == "minio.example.org"
        assert options["AWS_HTTPS"] == "YES"

    def test_without_credentials_reads_stay_anonymous_rather_than_failing_outright(self):
        """Open collections still draw on a deployment that forgot the keys; only Restricted ones fail."""
        options = assets.gdal_options("http://georiva-minio:9000", "", "", "us-east-1")

        assert options["AWS_NO_SIGN_REQUEST"] == "YES"
        assert "AWS_ACCESS_KEY_ID" not in options

    def test_a_directory_needs_nothing(self, tmp_path):
        assert assets.gdal_options(str(tmp_path), "user", "secret", "us-east-1") == {}

    def test_an_operator_setting_is_never_overridden(self):
        environ = {"AWS_REGION": "af-south-1"}

        assets.sign_reads("http://georiva-minio:9000", "user", "secret", "us-east-1", environ=environ)

        assert environ["AWS_REGION"] == "af-south-1"
        assert environ["AWS_ACCESS_KEY_ID"] == "user"


@pytest.fixture
def restricted_storage(store, monkeypatch):
    """The app reading our storage from an object store that refuses anonymous reads."""
    store.refuse_unsigned()
    monkeypatch.setattr(config, "MINIO_HOST", store.base_url)
    for name, value in assets.gdal_options(store.base_url, SIGNING_ACCESS_KEY, "test-secret", "us-east-1").items():
        monkeypatch.setenv(name, value)

    def write(variable=VARIABLE, data=None):
        # A per-test variable name: GDAL's caches are per process.
        key = KEY_DIR.format(variable=variable)
        store.write(f"{config.MINIO_BUCKET_NAME}/{key}", cog_bytes(data=data))
        return key

    store.seed = write
    return store


def unique_variable(request):
    return f"v{abs(hash(request.node.nodeid)) % 10**8}"


class TestARestrictedPrefixStillDraws:
    def test_anonymous_reads_are_refused_by_this_store(self, restricted_storage, request):
        """The premise, so the tests below cannot pass against a store that lets anyone in."""
        key = restricted_storage.seed(variable=unique_variable(request))

        with pytest.raises(RasterioIOError):
            ResilientReader(restricted_storage.url_for(f"{config.MINIO_BUCKET_NAME}/{key}"))

    @pytest.mark.parametrize(
        "suffix",
        ["tiles/WebMercatorQuad/0/0/0.png", "preview.png", "encoded-preview.png", "info", "statistics", "point/0,0"],
    )
    def test_every_raster_route_reads_it(self, client, fake_redis, restricted_storage, request, suffix):
        variable = unique_variable(request)
        restricted_storage.seed(variable=variable)
        fake_redis.store[f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{variable}"] = json.dumps(TILE_CONFIG)

        response = client.get(f"/{ORG}/{CATALOG}/{COLLECTION}/{variable}/{suffix}", params={"time": TIME})

        assert response.status_code == 200, response.text

    def test_the_vector_preview_reads_both_components(self, client, fake_redis, restricted_storage, request):
        u, v = f"{unique_variable(request)}u", f"{unique_variable(request)}v"
        for name in (u, v):
            restricted_storage.seed(variable=name, data=np.full((COG_SIZE, COG_SIZE), 3.0, dtype="float32"))
            fake_redis.store[f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{name}"] = json.dumps(TILE_CONFIG)

        response = client.get(
            f"/{ORG}/{CATALOG}/{COLLECTION}/vector-preview.png",
            params={"u_variable": u, "v_variable": v, "time": TIME},
        )

        assert response.status_code == 200, response.text
        with MemoryFile(response.content) as memfile, memfile.open() as src:
            assert (src.read(4) == 255).all()

    def test_a_missing_cog_is_still_absent_not_unreadable(self, client, fake_redis, restricted_storage, request):
        variable = unique_variable(request)
        fake_redis.store[f"georiva:palette:{ORG}:{CATALOG}:{COLLECTION}:{variable}"] = json.dumps(TILE_CONFIG)

        response = client.get(
            f"/{ORG}/{CATALOG}/{COLLECTION}/{variable}/tiles/WebMercatorQuad/0/0/0.png", params={"time": TIME}
        )

        assert response.status_code == 404


class TestAbsenceOverS3:
    def test_a_missing_key_is_recognised_as_absent(self):
        """What GDAL's /vsis3/ raises for MinIO's NoSuchKey, as seen against the dev MinIO."""
        assert is_not_found(RasterioIOError("ObjectNotFound: The specified key does not exist."))

    def test_a_refusal_is_not_read_as_absence(self):
        assert not is_not_found(RasterioIOError("AccessDenied: Access Denied."))


class TestForgettingASignedRead:
    def test_a_failed_signed_read_is_forgotten_and_the_cog_drawn_once_it_lands(self, restricted_storage, request):
        variable = unique_variable(request)
        address = assets.address(KEY_DIR.format(variable=variable))

        with pytest.raises(RasterioIOError):
            ResilientReader(address)

        restricted_storage.seed(variable=variable)

        with ResilientReader(address) as src:
            assert src.width == COG_SIZE

    def test_gdal_is_asked_to_forget_a_signed_name(self):
        assert vsicurl.forget("/vsis3/georiva-assets/kenya/a/b/c.tif")
