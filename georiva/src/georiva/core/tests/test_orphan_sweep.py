"""``cleanup_asset_orphans`` deletes files for good, so what it keeps is what matters (ADR 0032 §6, #1079).

A key is deterministic: one that was an orphan when the sweep listed it may be written again, by a re-ingest or a
derivation, before the sweep reaches it. And a derived unit writes its objects inside the transaction that records
them, so an object can be some minutes older than the row that names it.
"""

from datetime import UTC, datetime, timedelta
from io import StringIO
from unittest import mock

from django.core.management import call_command
from django.core.management.base import CommandError
from django.utils import timezone

from georiva.core.models import Asset, Item
from georiva.core.testing import AssetsBucketTestCase
from georiva.organisations.testing import make_org_tree, make_organisation


class HookedOutput(StringIO):
    """The command's output, running ``then`` once a line holding ``text`` is written."""

    def __init__(self, text, then):
        super().__init__()
        self.text, self.then = text, then

    def write(self, line):
        written = super().write(line)
        if self.text in line and self.then:
            then, self.then = self.then, None
            then()
        return written


class OrphanSweepTestCase(AssetsBucketTestCase):
    def setUp(self):
        super().setUp()
        self.tree = make_org_tree(make_organisation("kenya"))
        self.collection = self.tree["collection"]
        self.prefix = f"{self.tree['catalog'].storage_prefix}/{self.collection.slug}"
        self.old = timezone.now() - timedelta(days=30)

    def sweep(self, *args, stdout=None):
        stdout = stdout or StringIO()
        manager = mock.Mock(assets=self.bucket)
        with mock.patch("georiva.core.management.commands.cleanup_asset_orphans.storage", manager):
            call_command("cleanup_asset_orphans", *args, stdout=stdout, stderr=StringIO())
        return stdout.getvalue()

    def sweep_catalog(self, *args, **kwargs):
        return self.sweep("--org", "kenya", "--catalog", self.tree["catalog"].slug, *args, **kwargs)

    def record(self, key):
        """The row of a re-ingest that wrote ``key``."""
        item = Item.objects.create(
            collection=self.collection, time=datetime(2026, 3, 1, tzinfo=UTC), bounds=[0, 0, 1, 1], width=1, height=1
        )
        return Asset.objects.create(item=item, variable=self.tree["variable"], format=Asset.Format.COG, href=key)


class WrittenDuringTheSweepTests(OrphanSweepTestCase):
    def test_a_key_written_again_while_the_sweep_runs_is_kept(self):
        first = self.put(f"{self.prefix}/v/2026/03/01/a.tif", modified=self.old)
        second = self.put(f"{self.prefix}/v/2026/03/01/b.tif", modified=self.old)
        written_again = []

        def reingest_the_other():
            [other] = [key for key in (first, second) if self.exists(key)]
            self.put(other, modified=timezone.now())
            self.record(other)
            written_again.append(other)

        self.sweep_catalog("--apply", stdout=HookedOutput("  deleted ", reingest_the_other))

        [kept] = written_again
        self.assertTrue(self.exists(kept))

    def test_a_key_whose_row_lands_after_the_live_keys_were_read_is_kept(self):
        key = self.put(f"{self.prefix}/v/2026/03/01/a.tif", modified=self.old)
        listdir = self.bucket.storage.listdir

        def row_lands(path):
            if path.endswith("/01") and not Asset.objects.filter(href=key).exists():
                self.record(key)
            return listdir(path)

        with mock.patch.object(self.bucket.storage, "listdir", row_lands):
            self.sweep_catalog("--apply")

        self.assertTrue(self.exists(key))

    def test_an_object_whose_transaction_may_still_be_open_is_kept_and_said(self):
        key = self.put(f"{self.prefix}/v/2026/03/01/a.tif", modified=timezone.now() - timedelta(minutes=40))

        output = self.sweep_catalog("--apply")

        self.assertTrue(self.exists(key))
        self.assertIn("Kept 1 unreferenced object(s) written in the last 24 hours", output)

    def test_without_apply_nothing_is_deleted(self):
        key = self.put(f"{self.prefix}/v/2026/03/01/a.tif", modified=self.old)

        output = self.sweep_catalog()

        self.assertTrue(self.exists(key))
        self.assertIn(f"would delete {key}", output)

    def test_one_object_that_cannot_be_deleted_does_not_strand_the_rest(self):
        bad = self.put(f"{self.prefix}/v/2026/03/01/a.tif", modified=self.old)
        good = self.put(f"{self.prefix}/v/2026/03/01/b.tif", modified=self.old)
        delete = self.bucket.storage.delete

        def refuse_one(path):
            if path == bad:
                raise OSError("storage said no")
            return delete(path)

        with (
            mock.patch.object(self.bucket.storage, "delete", refuse_one),
            self.assertRaisesMessage(CommandError, "1 object(s) could not be checked or deleted"),
        ):
            self.sweep_catalog("--apply")

        self.assertTrue(self.exists(bad))
        self.assertFalse(self.exists(good))


class DeletedCollectionTests(OrphanSweepTestCase):
    """What a collection that is gone left behind, whose folder no row leads to."""

    def setUp(self):
        super().setUp()
        self.gone = f"{self.tree['catalog'].storage_prefix}/gone"
        self.left = self.put(f"{self.gone}/v/2026/03/01/a.tif", modified=self.old)

    def assert_refused(self, prefix, reason):
        with self.assertRaisesMessage(CommandError, reason):
            self.sweep("--prefix", prefix, "--apply")

    def test_all_sweeps_the_folder_of_a_deleted_collection(self):
        output = self.sweep("--all", "--apply")

        self.assertFalse(self.exists(self.left))
        self.assertIn(f"{self.gone}: no collection", output)

    def test_all_sweeps_the_folder_of_a_deleted_catalog(self):
        key = self.put("kenya/gone-catalog/gone/v/2026/03/01/a.geojson", modified=self.old)

        self.sweep("--all", "--apply")

        self.assertFalse(self.exists(key))

    def test_all_finds_them_when_no_collection_is_left(self):
        self.collection.delete()

        self.sweep("--all", "--apply")

        self.assertFalse(self.exists(self.left))

    def test_all_only_lists_them_without_apply(self):
        output = self.sweep("--all")

        self.assertTrue(self.exists(self.left))
        self.assertIn(f"would delete {self.left}", output)

    def test_all_within_one_organisation_leaves_the_others_alone(self):
        make_organisation("uganda")
        other = self.put("uganda/gone/gone/v/2026/03/01/a.tif", modified=self.old)

        self.sweep("--all", "--org", "kenya", "--apply")

        self.assertTrue(self.exists(other))
        self.assertFalse(self.exists(self.left))

    def test_a_catalog_scope_does_not_reach_beyond_its_collections(self):
        self.sweep_catalog("--apply")

        self.assertTrue(self.exists(self.left))

    def test_all_keeps_what_does_not_belong_to_an_organisation_and_names_it(self):
        keys = [
            self.put("_forti/c/c/v/2026/03/01/a.tif", modified=self.old),
            self.put("atlantis/c/c/v/2026/03/01/a.tif", modified=self.old),
            self.put("top.tif", modified=self.old),
        ]

        output = self.sweep("--all", "--apply")

        for key in keys:
            self.assertTrue(self.exists(key), key)
        self.assertIn("atlantis: not an organisation", output)

    def test_only_what_is_laid_out_as_a_collections_assets_is_swept(self):
        keys = [
            self.put(f"{self.gone}/a.tif", modified=self.old),
            self.put(f"{self.gone}/v/a.tif", modified=self.old),
            self.put(f"{self.gone}/v/2026/03/a.tif", modified=self.old),
            self.put(f"{self.gone}/v/tiles/03/01/a.tif", modified=self.old),
            self.put(f"{self.gone}/v/2026/03/01/deeper/a.tif", modified=self.old),
            self.put(f"{self.gone}/v/2026/03/01/a.json", modified=self.old),
            # From before keys were filed under their organisation: catalog/collection/variable/…
            self.put("kenya/c/v/2026/03/01/a.tif", modified=self.old),
        ]

        self.sweep("--all", "--apply")

        for key in keys:
            self.assertTrue(self.exists(key), key)

    def test_an_asset_still_naming_an_object_there_keeps_it(self):
        self.record(self.left)

        self.sweep("--all", "--apply")

        self.assertTrue(self.exists(self.left))

    def test_a_recent_object_of_a_folder_without_a_collection_is_kept(self):
        key = self.put(f"{self.gone}/v/2026/03/01/new.tif", modified=timezone.now() - timedelta(hours=3))

        self.sweep("--all", "--apply")

        self.assertTrue(self.exists(key))

    def test_a_named_prefix_is_swept_and_nothing_beside_it(self):
        beside = self.put(f"{self.gone}-too/v/2026/03/01/a.tif", modified=self.old)

        self.sweep("--prefix", f"{self.gone}/", "--apply")

        self.assertFalse(self.exists(self.left))
        self.assertTrue(self.exists(beside))

    def test_a_named_prefix_is_only_listed_without_apply(self):
        self.assertIn(f"would delete {self.left}", self.sweep("--prefix", self.gone))
        self.assertTrue(self.exists(self.left))

    def test_a_named_prefix_may_be_of_an_organisation_that_is_gone(self):
        key = self.put("atlantis/c/c/v/2026/03/01/a.tif", modified=self.old)

        self.sweep("--prefix", "atlantis/c/c", "--apply")

        self.assertFalse(self.exists(key))

    def test_a_prefix_that_is_not_one_collections_folder_is_refused(self):
        for prefix in (
            "",
            "/",
            "kenya",
            "kenya/",
            "kenya/shared",
            f"{self.gone}/v",
            f"/{self.gone}",
            f"{self.gone}//",
            "kenya//gone",
            "kenya/../gone",
            "kenya/shared/..",
            "kenya/shared/.",
            "kenya/shared/gone\n",
            "kenya/shared/go*",
            "Kenya/shared/gone",
            "_forti/shared/gone",
            "s3://georiva-assets/kenya/shared/gone",
        ):
            with self.subTest(prefix=prefix):
                self.assert_refused(prefix, "one collection's folder")
        self.assertTrue(self.exists(self.left))

    def test_the_prefix_of_a_collection_that_exists_is_refused(self):
        catalog = self.tree["catalog"].slug
        # A folder that differs only in case is the same one on some filesystems.
        for prefix in (self.prefix, f"kenya/{catalog.upper()}/{self.collection.slug.upper()}"):
            with self.subTest(prefix=prefix):
                self.assert_refused(prefix, "still exists")

    def test_a_prefix_live_assets_are_filed_under_is_refused(self):
        self.record(f"{self.gone}/v/2026/03/01/other.tif")

        self.assert_refused(self.gone, "still name files under")
        self.assertTrue(self.exists(self.left))

    def test_a_prefix_is_not_combined_with_another_scope(self):
        for scope in (["--all"], ["--org", "kenya"], ["--catalog", "shared"], ["--collection", "shared"]):
            with self.subTest(scope=scope), self.assertRaisesMessage(CommandError, "--prefix stands alone"):
                self.sweep("--prefix", self.gone, *scope, "--apply")
        self.assertTrue(self.exists(self.left))


class ListingFailsTests(OrphanSweepTestCase):
    """A listing that fails is not an empty folder: the sweep says so, and sweeps what it could list (#1079)."""

    def failing(self, *paths):
        listdir = self.bucket.storage.listdir

        def refuse(path):
            if not paths or path in paths:
                raise OSError("storage is away")
            return listdir(path)

        return mock.patch.object(self.bucket.storage, "listdir", refuse)

    def test_an_outage_is_not_a_bucket_without_orphans(self):
        with self.failing(), self.assertRaisesMessage(CommandError, "the bucket's root"):
            self.sweep("--all", "--apply")

    def test_the_folders_that_could_be_listed_are_swept_and_the_other_is_named(self):
        broken = f"{self.prefix}/v/2026/03/02"
        key = self.put(f"{self.prefix}/v/2026/03/01/a.tif", modified=self.old)
        unseen = self.put(f"{broken}/b.tif", modified=self.old)

        with self.failing(broken), self.assertRaisesMessage(CommandError, broken):
            self.sweep_catalog("--apply")

        self.assertFalse(self.exists(key))
        self.assertTrue(self.exists(unseen))

    def test_an_organisations_folder_that_cannot_be_listed_does_not_strand_the_others(self):
        make_organisation("uganda")
        key = self.put("uganda/gone/gone/v/2026/03/01/a.tif", modified=self.old)
        self.put("kenya/gone/gone/v/2026/03/01/a.tif", modified=self.old)

        with self.failing("kenya"), self.assertRaisesMessage(CommandError, "could not be listed: kenya"):
            self.sweep("--all", "--apply")

        self.assertFalse(self.exists(key))

    def test_an_outage_with_no_collection_left_is_not_told_as_an_empty_scope(self):
        self.collection.delete()

        with self.failing(), self.assertRaisesMessage(CommandError, "the bucket's root"):
            self.sweep("--all", "--apply")

    def test_a_collection_nothing_was_written_for_is_no_failure(self):
        self.assertIn("0 orphan object(s)", self.sweep_catalog("--apply"))

    def test_other_callers_are_told_too(self):
        """An empty answer would be taken for a prefix that holds nothing, and its delete for done (#1081)."""
        broken = f"{self.prefix}/v/2026/03/02"
        self.put(f"{self.prefix}/v/2026/03/01/a.tif", modified=self.old)
        self.put(f"{broken}/b.tif", modified=self.old)

        with self.failing(broken), self.assertRaisesMessage(OSError, "storage is away"):
            self.bucket.list_keys("kenya")

        self.assertEqual(self.bucket.list_keys("nobody-wrote-here"), [])
