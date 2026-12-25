"""How many bytes a folder of a bucket takes (#1081): asked of the listing, not of each object."""

import shutil
import tempfile

import boto3
from botocore.stub import Stubber
from django.core.files.storage import FileSystemStorage
from django.test import SimpleTestCase

from georiva.core.storage.manager import Bucket, BucketType

from .test_conditional_delete import incoming_over

FOLDER = "kmd/gfs/surface/store"


class FolderSizeTests(SimpleTestCase):
    def test_on_s3_every_page_of_one_listing_is_added_up_and_no_object_is_asked_about(self):
        client = boto3.client("s3", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")
        bucket = incoming_over(self, client, "zarr")
        listing = {"Bucket": "zarr", "Prefix": f"{FOLDER}/"}
        with Stubber(client) as stubber:  # any other request raises
            stubber.add_response(
                "list_objects_v2",
                {
                    "IsTruncated": True,
                    "NextContinuationToken": "more",
                    "Contents": [{"Key": f"{FOLDER}/chunks/a", "Size": 100}, {"Key": f"{FOLDER}/chunks/b", "Size": 20}],
                },
                listing,
            )
            stubber.add_response(
                "list_objects_v2",
                {"IsTruncated": False, "Contents": [{"Key": f"{FOLDER}/repo", "Size": 3}]},
                {**listing, "ContinuationToken": "more"},
            )

            self.assertEqual(bucket.folder_size(FOLDER), 123)
            stubber.assert_no_pending_responses()

    def test_on_a_directory_the_files_under_the_folder_are_added_up(self):
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root)
        bucket = Bucket(BucketType.INCOMING, "incoming")
        bucket._storage = FileSystemStorage(location=root)
        bucket.save(f"{FOLDER}/repo", b"123")
        bucket.save(f"{FOLDER}/chunks/a", b"12345")
        bucket.save(f"{FOLDER}2/repo", b"another store")

        self.assertEqual(bucket.folder_size(FOLDER), 8)
