"""Corrected data is another address, and the tile server is told of it (#1080, bugs 1 to 3).

Titiler's half is in ``titiler-app/tests/test_data_versions.py``.
"""

import json
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import numpy as np
from botocore.exceptions import ClientError
from django.db import transaction
from django.test import TestCase
from django_redis import get_redis_connection

from georiva.core.machine_plane import data_versions, titiler_encoded_preview_url, titiler_vector_preview_url
from georiva.core.machine_plane.palette_cache import build_variable_payload, variable_cache_key, warm_all
from georiva.core.machine_plane.remote_assets import publish_remote_assets
from georiva.core.models import Asset, Item, Variable
from georiva.core.storage import storage
from georiva.core.storage.manager import Bucket
from georiva.ingestion.asset_writer import AssetWriter
from georiva.ingestion.materialization import AssetMaterializer
from georiva.organisations.testing import make_org_tree, make_organisation

KEY = "georiva:data-versions:kenya:forecast:forecast:forecast"
FIELD = "20260301T120000"
UPSTREAM = "https://data.example.org/t.tif"


class DataVersionCase(TestCase):
    def setUp(self):
        self.redis = get_redis_connection("default")
        self.addCleanup(self._clear)
        self._clear()
        with self.captureOnCommitCallbacks(execute=True):
            self.tree = make_org_tree(make_organisation("kenya"), name="Forecast")
            self.variable = self.tree["variable"]
            self.item = self.tree["item"]
            self.asset = self.tree["asset"]
            self.asset.format = Asset.Format.COG
            self.asset.save()

    def _clear(self):
        for prefix in ("data-versions", "palette", "remote-assets"):
            if keys := list(self.redis.scan_iter(match=f"georiva:{prefix}:*")):
                self.redis.delete(*keys)

    def published(self, field=FIELD, key=KEY):
        version = self.redis.hget(key, field)
        return version and version.decode()

    def url(self):
        item = Item.objects.get(pk=self.item.pk)
        return titiler_encoded_preview_url(item, Variable.objects.get(pk=self.variable.pk))

    def token(self, url=None):
        (v,) = parse_qs(urlsplit(url or self.url()).query)["v"]
        return v


class TheAddressNamesTheDataTests(DataVersionCase):
    def test_a_rewritten_asset_has_another_texture_url(self):
        before = self.url()
        self.asset.save()
        self.assertNotEqual(before, self.url())

    def test_either_component_rewritten_gives_another_vector_url(self):
        v = Variable.objects.create(
            collection=self.tree["collection"],
            name="V",
            slug="v10",
            source_unit=self.variable.unit,
            unit=self.variable.unit,
            value_min=-20,
            value_max=5,
        )
        asset = Asset.objects.create(item=self.item, variable=v, href="v.tif", format=Asset.Format.COG)

        def url():
            return titiler_vector_preview_url(Item.objects.get(pk=self.item.pk), self.variable, v)

        seen = {url()}
        for rewritten in (self.asset, asset):
            rewritten.save()
            seen.add(url())
        self.assertEqual(len(seen), 3)

    def test_the_url_names_what_redis_says_of_config_and_data(self):
        """The contract Titiler checks: ``{render token}-{data version}``."""
        with self.captureOnCommitCallbacks(execute=True):
            self.variable.save()
        payload = json.loads(self.redis.get(variable_cache_key(self.variable)))
        self.assertEqual(self.token(), f"{payload['texture_version']}-{self.published()}")
        preview = Item.objects.get(pk=self.item.pk).assets.get().preview_url
        self.assertEqual(self.token(preview), f"{payload['style_version']}-{self.published()}")

    def test_a_range_edit_moves_the_published_token(self):
        before = build_variable_payload(self.variable)
        self.variable.value_max = (self.variable.value_max or 0) + 1
        after = build_variable_payload(self.variable)
        self.assertNotEqual(before["texture_version"], after["texture_version"])

    def test_an_item_with_no_drawable_asset_names_no_data(self):
        Asset.objects.filter(pk=self.asset.pk).update(format=Asset.Format.GEOTIFF)
        self.assertNotIn("-", self.token())

    def test_prefetched_items_cost_no_query_each(self):
        Item.objects.create(collection=self.tree["collection"], time="2026-03-02T00:00Z")
        variable = Variable.objects.select_related("collection__catalog", "unit", "source_unit").get(
            pk=self.variable.pk
        )
        items = list(
            Item.objects.select_related("collection__catalog__organisation").prefetch_related("assets__variable")
        )
        self.assertEqual(len(items), 2)
        with self.assertNumQueries(0):
            for item in items:
                titiler_encoded_preview_url(item, variable)


class TheVersionIsPublishedTests(DataVersionCase):
    def materialize(self, value):
        materializer = AssetMaterializer(AssetWriter(storage.assets))
        return materializer.materialize_variable(
            item=self.item,
            variable=self.variable,
            data=np.full((4, 4), value, dtype="float32"),
            bounds=[30, -5, 34, -1],
            crs="EPSG:4326",
            timestamp=self.item.time,
        )

    def test_a_cog_rewritten_in_place_is_marked_first_and_published_once_committed(self):
        before = self.published()
        during = []
        put = Bucket.put

        def putting(bucket, *args):
            during.append(self.published())
            return put(bucket, *args)

        with self.captureOnCommitCallbacks(execute=True), mock.patch.object(Bucket, "put", putting):
            self.materialize(10)
            uncommitted = self.published()

        self.assertEqual(during, [data_versions.BEING_REWRITTEN])
        self.assertEqual(uncommitted, data_versions.BEING_REWRITTEN)
        self.assertNotIn(self.published(), (before, data_versions.BEING_REWRITTEN))
        self.assertTrue(self.token().endswith(f"-{self.published()}"))

    def refused(self, status=403, retried=0):
        """Storage answering that it does not store what it was sent."""
        answer = {"Error": {"Code": "No"}, "ResponseMetadata": {"HTTPStatusCode": status, "RetryAttempts": retried}}
        return ClientError(answer, "PutObject")

    def fail_to_put(self, error):
        with mock.patch.object(Bucket, "put", side_effect=error), self.assertRaises(type(error)):
            self.materialize(10)

    def test_a_cog_that_could_not_be_made_leaves_the_version_as_it_was(self):
        before = self.published()
        with (
            mock.patch("georiva.ingestion.asset_writer.cog_translate", side_effect=OSError),
            self.assertRaises(OSError),
        ):
            self.materialize(10)
        self.assertEqual(self.published(), before)

    def test_a_cog_storage_refused_leaves_the_version_as_it_was(self):
        before = self.published()
        for status in (403, 507):
            with self.subTest(status=status):
                self.fail_to_put(self.refused(status))
                self.assertEqual(self.published(), before)

    def test_a_first_cog_storage_refused_leaves_no_version(self):
        self.redis.hdel(KEY, FIELD)
        self.fail_to_put(self.refused())
        self.assertIsNone(self.published())

    def test_a_cog_storage_may_have_kept_leaves_the_mark(self):
        for error in (OSError(), self.refused(500), self.refused(403, retried=1)):
            with self.subTest(error=error):
                self.fail_to_put(error)
                self.assertEqual(self.published(), data_versions.BEING_REWRITTEN)
                self.redis.hset(KEY, FIELD, "earlier")

    def test_a_refusal_does_not_settle_the_doubt_an_earlier_write_left(self):
        self.fail_to_put(OSError())
        self.fail_to_put(self.refused())
        self.assertEqual(self.published(), data_versions.BEING_REWRITTEN)

    def test_no_whole_publish_brings_back_the_version_of_bytes_overwritten_by_a_write_never_recorded(self):
        with self.captureOnCommitCallbacks(execute=True):
            try:
                with transaction.atomic():
                    self.materialize(10)
                    raise RuntimeError
            except RuntimeError:
                pass
        warm_all()
        data_versions.publish_data_versions(self.variable)
        self.assertEqual(self.published(), data_versions.BEING_REWRITTEN)

        with self.captureOnCommitCallbacks(execute=True):
            self.materialize(10)
        self.assertTrue(self.token().endswith(f"-{self.published()}"))

    def test_a_whole_publish_keeps_no_mark_of_a_timestep_with_no_asset(self):
        self.redis.hset(KEY, "20260401T000000", data_versions.BEING_REWRITTEN)
        data_versions.publish_data_versions(self.variable)
        self.assertIsNone(self.published("20260401T000000"))

    def test_a_variable_switched_back_on_has_the_version_of_what_was_written_meanwhile(self):
        for active in (False, True):
            self.variable.is_active = active
            with self.captureOnCommitCallbacks(execute=True):
                self.variable.save()
                self.asset.save()
        self.assertTrue(self.token().endswith(f"-{self.published()}"))

    def test_a_rolled_back_rewrite_publishes_nothing(self):
        before = self.published()
        with self.captureOnCommitCallbacks(execute=True):
            try:
                with transaction.atomic():
                    self.asset.save()
                    raise RuntimeError
            except RuntimeError:
                pass
        self.assertEqual(self.published(), before)

    def test_what_the_transaction_changes_after_the_save_is_published_too(self):
        with self.captureOnCommitCallbacks(execute=True):
            self.asset.save()
            Asset.objects.filter(pk=self.asset.pk).update(checksum="f" * 64)
        self.assertTrue(self.token().endswith(f"-{self.published()}"))

    def test_a_remote_and_a_forecast_asset_are_published(self):
        item = Item.objects.create(
            collection=self.tree["collection"], time="2026-03-02T06:00Z", reference_time="2026-03-02T00:00Z"
        )
        with self.captureOnCommitCallbacks(execute=True):
            Asset.objects.create(item=item, variable=self.variable, href=UPSTREAM, format=Asset.Format.COG)
        self.assertIsNotNone(self.published("20260302T060000/20260302T000000"))

    def test_a_deleted_asset_is_withdrawn(self):
        with self.captureOnCommitCallbacks(execute=True):
            self.item.delete()
        self.assertIsNone(self.published())

    def test_warming_publishes_every_timestep_and_drops_what_no_variable_answers_to(self):
        expected = self.published()
        self.redis.delete(KEY)
        self.redis.hset(f"{KEY}-gone", FIELD, "x")
        warm_all()
        self.assertEqual(self.published(), expected)
        self.assertFalse(self.redis.exists(f"{KEY}-gone"))

    def test_a_renamed_variable_takes_its_versions_to_its_new_key(self):
        expected = self.published()
        self.variable.slug = "renamed"
        with self.captureOnCommitCallbacks(execute=True):
            self.variable.save()
        self.assertEqual(self.published(key=KEY.rpartition(":")[0] + ":renamed"), expected)

    def test_a_deleted_variable_leaves_no_versions(self):
        with self.captureOnCommitCallbacks(execute=True):
            self.variable.delete()
        self.assertFalse(self.redis.exists(KEY))

    def test_a_version_published_while_the_rows_are_read_is_not_overwritten(self):
        read = data_versions._versions
        stale = []

        def overtaken(variable):
            fields = read(variable)
            if not stale:
                stale.append(fields)
                self.asset.save()
                data_versions.publish_asset(self.asset.pk)
            return fields

        with mock.patch.object(data_versions, "_versions", overtaken):
            data_versions.publish_data_versions(self.variable)
        self.assertNotEqual(self.published(), stale[0][FIELD])
        self.assertTrue(self.token().endswith(f"-{self.published()}"))

    def test_the_hash_the_previous_release_reads_keeps_its_shape(self):
        publish_remote_assets(self.variable)
        self.assertEqual(self.redis.hgetall(KEY.replace("data-versions", "remote-assets")), {b"published": b"1"})

    def test_redis_that_is_down_fails_no_save(self):
        with (
            mock.patch.object(data_versions, "_redis", side_effect=ConnectionError),
            self.captureOnCommitCallbacks(execute=True),
        ):
            self.materialize(10)
