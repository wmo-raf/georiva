"""Deleting a Collection deletes its Timeseries store's repository too (ADR 0058).

The record goes with the Collection (or its catalog, or its organisation); the
repository's objects on the zarr bucket follow it once the delete commits, as
an asset's objects follow its row (ADR 0032).
"""

import os
from unittest import mock

from django.test import SimpleTestCase, TestCase

from georiva.analysis.timeseries.tests import at
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import delete_timeseries_store_repository

from .support import FullZarrCollectionMixin, zarr_bucket_away

RUN = at(1, 0)


def files_under(root) -> list[str]:
    return [os.path.join(folder, name) for folder, _, names in os.walk(root) for name in names]


class CollectionDeletedTests(FullZarrCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0})
        self.close_run(RUN)
        self.store = TimeseriesStore.objects.get(collection=self.collection)
        self.assertNotEqual(files_under(self.zarr_root), [])
        self.enterContext(
            mock.patch.object(
                delete_timeseries_store_repository,
                "delay",
                side_effect=lambda *args: delete_timeseries_store_repository.apply(args=args, throw=True),
            )
        )

    def test_deleting_the_collection_deletes_its_store_repository(self):
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.delete()

        self.assertFalse(TimeseriesStore.objects.exists())
        self.assertEqual(files_under(self.zarr_root), [])

    def test_deleting_the_catalog_deletes_its_collections_store_repositories(self):
        with self.captureOnCommitCallbacks(execute=True):
            self.collection.catalog.delete()

        self.assertEqual(files_under(self.zarr_root), [])

    def test_a_repository_a_store_record_names_again_is_kept(self):
        repo_path = self.store.repo_path

        delete_timeseries_store_repository.apply(args=(repo_path,), throw=True)

        self.assertNotEqual(files_under(self.zarr_root), [])

    def test_a_repository_that_cannot_be_listed_is_not_taken_for_deleted(self):
        """The task fails, so its retries run: an empty listing would leave the repository for good (#1081)."""
        repo_path = self.store.repo_path
        with self.captureOnCommitCallbacks(execute=False):
            self.collection.delete()

        with zarr_bucket_away():
            result = delete_timeseries_store_repository.apply(args=(repo_path,), throw=False)

        self.assertTrue(result.failed(), result.state)
        delete_timeseries_store_repository.apply(args=(repo_path,), throw=True)
        self.assertEqual(files_under(self.zarr_root), [])


class DeleteRepositoryQueueTests(SimpleTestCase):
    def test_deleting_a_repository_is_cleanup(self):
        self.assertEqual(delete_timeseries_store_repository.queue, "georiva-default")
