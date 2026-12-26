"""A product's files are denied in storage before the first of them is written (ADR 0057 §6).

Its output collection is made ``private`` as the product goes live, so the unit
makes sure of the policy itself and does not count on the task that rewrites it.
"""

import json
from unittest import mock

from django.test import override_settings

from georiva.core.models import Item

from .test_products import ProductTestCase

ASSETS = "georiva-assets"


@override_settings(GEORIVA_STORAGE_BACKEND="s3", GEORIVA_BUCKETS={"assets": {"name": ASSETS}})
class OutputDeniedBeforeItIsWrittenTests(ProductTestCase):
    def setUp(self):
        super().setUp()
        #: What storage was asked, in order: ("policy", denied prefixes) and ("file", key).
        self.asked = []
        client = mock.patch("georiva.downloads.bucket_policy.boto3.client")
        self.s3 = client.start().return_value
        self.addCleanup(client.stop)
        self.s3.put_bucket_policy.side_effect = self._put_policy
        write = self.bucket.put

        def put(key, *args, **kwargs):
            self.asked.append(("file", key))
            return write(key, *args, **kwargs)

        writing = mock.patch.object(self.bucket, "put", side_effect=put)
        writing.start()
        self.addCleanup(writing.stop)

    def _put_policy(self, *, Bucket, Policy):
        arn = f"arn:aws:s3:::{ASSETS}/"
        denied = [
            resource.removeprefix(arn).removesuffix("*")
            for statement in json.loads(Policy)["Statement"]
            if statement["Effect"] == "Deny"
            for resource in statement["Resource"]
        ]
        self.asked.append(("policy", denied))

    def test_the_policy_covers_the_output_before_its_first_file(self):
        self.run_product("--publish")

        kinds = [kind for kind, _ in self.asked]
        self.assertEqual(kinds[0], "policy")
        self.assertIn("kenya/models/t2m-mean/", self.asked[0][1])
        self.assertIn("file", kinds)

    def _storage_denies(self, *prefixes):
        """The bucket policy storage holds already, written as MinIO answers it."""
        arn = f"arn:aws:s3:::{ASSETS}/"
        statements = [("Allow", [f"{arn}*"]), ("Deny", [f"{arn}{prefix}*" for prefix in prefixes])]
        policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": effect,
                    "Principal": {"AWS": ["*"]},
                    "Action": ["s3:GetObject"],
                    "Resource": resources,
                }
                for effect, resources in statements
            ],
        }
        self.s3.get_bucket_policy.return_value = {"Policy": json.dumps(policy)}

    def test_output_storage_denies_already_is_written_before_any_policy_could_be_put(self):
        self.s3.put_bucket_policy.side_effect = ConnectionError("storage refuses the policy")
        self._storage_denies("kenya/models/t2m-mean/")

        self.run_product("--publish")

        self.assertIn("file", [kind for kind, _ in self.asked])

    def test_output_storage_does_not_deny_is_not_written_before_a_policy_is_put(self):
        self.s3.put_bucket_policy.side_effect = ConnectionError("storage refuses the policy")
        self._storage_denies("kenya/models/another/")

        with self.assertRaises(ConnectionError):
            self.run_product("--publish")

        self.assertEqual(self.asked, [])

    def test_nothing_is_written_when_what_storage_denies_cannot_be_read(self):
        self.s3.put_bucket_policy.side_effect = ConnectionError("storage is unreachable")
        self.s3.get_bucket_policy.side_effect = ConnectionError("storage is unreachable")

        with self.assertRaises(ConnectionError):
            self.run_product("--publish")

        self.assertEqual(self.asked, [])

    def test_nothing_is_written_while_the_policy_cannot_be_put(self):
        self.s3.put_bucket_policy.side_effect = ConnectionError("storage is unreachable")

        with self.assertRaises(ConnectionError):
            self.run_product("--publish")

        self.assertEqual([kind for kind, _ in self.asked], [])
        self.product.refresh_from_db()
        self.assertFalse(Item.objects.filter(collection=self.product.output_collection).exists())
