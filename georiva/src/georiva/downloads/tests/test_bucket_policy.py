"""The assets bucket's anonymous-read policy denies every restricted prefix (ADR 0057 §6).

Every assertion is what S3 is sent: the policy document put on the assets
bucket, read back as the key prefixes it denies. The S3 client is mocked, in the
style of the ``setup_minio`` tests.
"""

import json
from io import StringIO
from unittest.mock import MagicMock, patch

from django.core.exceptions import ValidationError
from django.core.management import call_command
from django.db import connection
from django.test import TestCase, override_settings
from django.test.utils import CaptureQueriesContext

from georiva.core.models import Catalog, Collection, DownloadAccess, Unit, Variable
from georiva.downloads.bucket_policy import restricted_prefixes
from georiva.organisations.provisioning import provision_organisation

OPEN = DownloadAccess.OPEN
RESTRICTED = DownloadAccess.RESTRICTED
ASSETS = "georiva-assets"
BUCKETS = {"assets": {"name": ASSETS}}


def build_catalog(organisation, slug="forecast", *, access=None):
    return Catalog.objects.create(
        organisation=organisation,
        name=f"{organisation.name} {slug}",
        slug=slug,
        file_format=Catalog.FileFormat.GEOTIFF,
        download_access=access,
    )


def build_collection(catalog, slug, *, access=None):
    return Collection.objects.create(catalog=catalog, name=slug, slug=slug, download_access=access)


def build_variable(collection, slug, *, access=None, **extra):
    unit, _ = Unit.objects.get_or_create(name="Celsius", symbol="C")
    return Variable.objects.create(
        collection=collection, name=slug, slug=slug, source_unit=unit, unit=unit, download_access=access, **extra
    )


@override_settings(GEORIVA_STORAGE_BACKEND="s3", GEORIVA_BUCKETS=BUCKETS)
class BucketPolicyTestCase(TestCase):
    """Kenya and Uganda, each with a catalog of two collections, nothing restricted yet."""

    @classmethod
    def setUpTestData(cls):
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")
        cls.catalog = build_catalog(cls.kenya)
        cls.rain = build_collection(cls.catalog, "rain")
        cls.precip = build_variable(cls.rain, "precip")
        cls.temp = build_collection(cls.catalog, "temp")
        cls.t2m = build_variable(cls.temp, "t2m")
        cls.d2m = build_variable(cls.temp, "d2m")
        cls.uganda_catalog = build_catalog(cls.uganda, access=RESTRICTED)
        cls.uganda_rain = build_collection(cls.uganda_catalog, "rain")

    def setUp(self):
        self.s3 = MagicMock()
        self.s3.get_bucket_versioning.return_value = {"Status": "Enabled"}
        for target in (
            "georiva.core.management.commands.setup_minio.boto3.client",
            "georiva.downloads.bucket_policy.boto3.client",
        ):
            patcher = patch(target, return_value=self.s3)
            patcher.start()
            self.addCleanup(patcher.stop)

    def policies_put(self):
        return [
            json.loads(c.kwargs["Policy"])
            for c in self.s3.put_bucket_policy.call_args_list
            if c.kwargs["Bucket"] == ASSETS
        ]

    @staticmethod
    def denied(policy):
        """The key prefixes ``policy`` denies to anonymous readers."""
        resources = [
            resource
            for statement in policy["Statement"]
            if statement["Effect"] == "Deny"
            for resource in statement["Resource"]
        ]
        arn = f"arn:aws:s3:::{ASSETS}/"
        return {resource.removeprefix(arn).removesuffix("*") for resource in resources}

    @staticmethod
    def allows_anonymous_reads(policy):
        return any(
            s["Effect"] == "Allow" and s["Principal"] == "*" and s["Resource"] == [f"arn:aws:s3:::{ASSETS}/*"]
            for s in policy["Statement"]
        )


class SetupMinioAppliesTheGeneratedPolicyTests(BucketPolicyTestCase):
    def setup_minio(self):
        call_command("setup_minio", stdout=StringIO())
        (policy,) = self.policies_put()
        return policy

    def test_restricted_prefixes_are_denied(self):
        Collection.objects.filter(pk=self.rain.pk).update(download_access=RESTRICTED)

        policy = self.setup_minio()

        self.assertTrue(self.allows_anonymous_reads(policy))
        self.assertEqual(self.denied(policy), {"kenya/forecast/rain/", "uganda/forecast/rain/"})

    def test_nothing_restricted_is_a_plain_anonymous_read(self):
        Catalog.objects.filter(pk=self.uganda_catalog.pk).update(download_access=None)

        policy = self.setup_minio()

        self.assertTrue(self.allows_anonymous_reads(policy))
        self.assertEqual(self.denied(policy), set())


class AChangeOfDownloadAccessRewritesThePolicyTests(BucketPolicyTestCase):
    """Every change commits, then one rewrite task puts the regenerated policy."""

    def change(self, node, access):
        from georiva.downloads.tasks import rewrite_assets_bucket_policy

        node.download_access = access
        with (
            patch.object(rewrite_assets_bucket_policy, "delay", side_effect=rewrite_assets_bucket_policy.apply),
            self.captureOnCommitCallbacks(execute=True),
        ):
            node.save()
        put = self.policies_put()
        return put[-1] if put else None

    def test_restricting_a_collection_denies_its_prefix(self):
        policy = self.change(self.rain, RESTRICTED)

        self.assertTrue(self.allows_anonymous_reads(policy))
        self.assertEqual(self.denied(policy), {"kenya/forecast/rain/", "uganda/forecast/rain/"})

    def test_restricting_a_variable_denies_its_prefix_alone(self):
        policy = self.change(self.t2m, RESTRICTED)

        self.assertEqual(self.denied(policy), {"kenya/forecast/temp/t2m/", "uganda/forecast/rain/"})

    def test_restricting_a_catalog_denies_every_collection_inheriting_from_it(self):
        Collection.objects.filter(pk=self.temp.pk).update(download_access=OPEN)

        policy = self.change(self.catalog, RESTRICTED)

        self.assertEqual(self.denied(policy), {"kenya/forecast/rain/", "uganda/forecast/rain/"})

    def test_an_open_variable_in_a_restricted_collection_stays_under_the_collections_deny(self):
        Variable.objects.filter(pk=self.t2m.pk).update(download_access=OPEN)

        policy = self.change(self.temp, RESTRICTED)

        self.assertEqual(self.denied(policy), {"kenya/forecast/temp/", "uganda/forecast/rain/"})

    def test_a_restricted_variable_in_a_restricted_collection_moves_nothing_so_rewrites_nothing(self):
        Collection.objects.filter(pk=self.temp.pk).update(download_access=RESTRICTED)

        self.change(self.t2m, RESTRICTED)

        self.assertEqual(self.policies_put(), [])

    def test_restricting_a_vectors_part_denies_the_vector_too(self):
        # A wind speed computed from t2m and d2m (as its u and v) hands out what they hold.
        for variable, source in ((self.t2m, "t2m"), (self.d2m, "d2m")):
            variable.sources = [("primary", {"source_name": source})]
            variable.save()
        build_variable(
            self.temp,
            "wind-speed",
            transform_type=Variable.TransformType.VECTOR_MAGNITUDE,
            sources=[("u_component", {"source_name": "t2m"}), ("v_component", {"source_name": "d2m"})],
        )

        policy = self.change(self.t2m, RESTRICTED)

        self.assertEqual(
            self.denied(policy),
            {"kenya/forecast/temp/t2m/", "kenya/forecast/temp/wind-speed/", "uganda/forecast/rain/"},
        )

    def test_a_vector_made_restricted_beside_its_parts_is_denied(self):
        # Measured before it is saved, so before it has a pk.
        build_variable(self.temp, "u", sources=[("primary", {"source_name": "u"})])
        with self.captureOnCommitCallbacks(execute=True):
            build_variable(
                self.temp,
                "speed",
                access=RESTRICTED,
                transform_type=Variable.TransformType.VECTOR_MAGNITUDE,
                sources=[("u_component", {"source_name": "u"}), ("v_component", {"source_name": "v"})],
            )

        self.assertIn("kenya/forecast/temp/speed/", restricted_prefixes())

    def test_more_vectors_take_no_more_queries(self):
        def vector(collection, slug):
            build_variable(
                collection,
                slug,
                transform_type=Variable.TransformType.VECTOR_MAGNITUDE,
                sources=[("u_component", {"source_name": "u"}), ("v_component", {"source_name": "v"})],
            )

        vector(self.temp, "speed")
        with CaptureQueriesContext(connection) as few:
            restricted_prefixes()
        for n in range(4):
            vector(self.temp, f"speed-{n}")
            vector(build_collection(self.catalog, f"wind-{n}"), "speed")

        with CaptureQueriesContext(connection) as many:
            restricted_prefixes()

        self.assertEqual(len(many), len(few))

    def test_reverting_to_open_removes_the_prefix(self):
        self.change(self.rain, RESTRICTED)

        policy = self.change(self.rain, OPEN)

        self.assertEqual(self.denied(policy), {"uganda/forecast/rain/"})

    def test_reverting_to_inherit_removes_the_prefix(self):
        self.change(self.t2m, RESTRICTED)

        policy = self.change(self.t2m, None)

        self.assertEqual(self.denied(policy), {"uganda/forecast/rain/"})

    def test_another_organisations_prefixes_are_unaffected(self):
        policy = self.change(self.catalog, RESTRICTED)
        self.assertIn("uganda/forecast/rain/", self.denied(policy))

        policy = self.change(self.catalog, None)
        self.assertEqual(self.denied(policy), {"uganda/forecast/rain/"})

    def test_a_save_that_changes_no_access_dispatches_nothing(self):
        from georiva.downloads.tasks import rewrite_assets_bucket_policy

        self.rain.name = "Rainfall"
        with (
            patch.object(rewrite_assets_bucket_policy, "delay") as delay,
            self.captureOnCommitCallbacks(execute=True),
        ):
            self.rain.save()

        delay.assert_not_called()

    def test_the_rewrite_runs_on_the_default_queue(self):
        from georiva.downloads.tasks import rewrite_assets_bucket_policy

        self.assertEqual(rewrite_assets_bucket_policy.queue, "georiva-default")


class ACollectionNotPublicIsDeniedTests(BucketPolicyTestCase):
    """A ``private`` or ``internal`` collection's files are no more public than the collection (#1038).

    Visibility is a separate axis from Download access, but a file anyone may read
    from the bucket is public whatever the collection says: so a collection that is
    not ``public`` is denied as a Restricted one is, and its files go through the
    Download gate, which asks visibility first.
    """

    def change_visibility(self, collection, visibility):
        from georiva.downloads.tasks import rewrite_assets_bucket_policy

        collection.visibility = visibility
        with (
            patch.object(rewrite_assets_bucket_policy, "delay", side_effect=rewrite_assets_bucket_policy.apply),
            self.captureOnCommitCallbacks(execute=True),
        ):
            collection.save()
        put = self.policies_put()
        return put[-1] if put else None

    def test_a_private_collection_under_an_open_catalog_is_denied(self):
        Collection.objects.filter(pk=self.rain.pk).update(visibility=Collection.Visibility.PRIVATE)

        call_command("setup_minio", stdout=StringIO())
        (policy,) = self.policies_put()

        self.assertTrue(self.allows_anonymous_reads(policy))
        self.assertEqual(self.denied(policy), {"kenya/forecast/rain/", "uganda/forecast/rain/"})

    def test_making_a_collection_private_denies_its_prefix(self):
        policy = self.change_visibility(self.rain, Collection.Visibility.PRIVATE)

        self.assertEqual(self.denied(policy), {"kenya/forecast/rain/", "uganda/forecast/rain/"})

    def test_an_internal_collection_is_denied_too(self):
        policy = self.change_visibility(self.rain, Collection.Visibility.INTERNAL)

        self.assertEqual(self.denied(policy), {"kenya/forecast/rain/", "uganda/forecast/rain/"})

    def test_making_it_public_again_removes_the_prefix(self):
        self.change_visibility(self.rain, Collection.Visibility.PRIVATE)

        policy = self.change_visibility(self.rain, Collection.Visibility.PUBLIC)

        self.assertEqual(self.denied(policy), {"uganda/forecast/rain/"})

    def test_a_restricted_variable_in_a_private_collection_is_under_the_collections_deny(self):
        Variable.objects.filter(pk=self.t2m.pk).update(download_access=RESTRICTED)

        policy = self.change_visibility(self.temp, Collection.Visibility.PRIVATE)

        self.assertEqual(self.denied(policy), {"kenya/forecast/temp/", "uganda/forecast/rain/"})

    def test_making_a_restricted_collection_private_moves_nothing_so_rewrites_nothing(self):
        self.change_visibility(self.uganda_rain, Collection.Visibility.PRIVATE)

        self.assertEqual(self.policies_put(), [])

    def test_making_a_collection_private_past_the_ceiling_is_refused_on_its_visibility(self):
        from georiva.downloads.bucket_policy import policy_document

        self.rain.visibility = Collection.Visibility.PRIVATE
        with override_settings(GEORIVA_ASSETS_POLICY_MAX_BYTES=len(policy_document(["uganda/forecast/rain/"]))):
            with self.assertRaises(ValidationError) as refused:
                self.rain.full_clean()

        self.assertIn("visibility", refused.exception.error_dict)
        self.assertIn("private", str(refused.exception))


class ADeleteRewritesThePolicyTests(BucketPolicyTestCase):
    """Deleting a denied node takes its prefix out of the policy, once its delete commits.

    Left in, a deleted collection's prefix would keep its place in the policy's
    budget, and deny the files of a ``public`` collection made later under the
    same slug.
    """

    def delete(self, node):
        from georiva.downloads.tasks import rewrite_assets_bucket_policy

        rewrite = rewrite_assets_bucket_policy
        with (
            patch.object(rewrite, "delay", side_effect=rewrite.apply) as delay,
            self.captureOnCommitCallbacks(execute=True),
        ):
            node.delete()
        self.delays = delay.call_count
        put = self.policies_put()
        return put[-1] if put else None

    def test_deleting_a_restricted_collection_removes_its_prefix(self):
        Collection.objects.filter(pk=self.rain.pk).update(download_access=RESTRICTED)

        policy = self.delete(self.rain)

        self.assertEqual(self.denied(policy), {"uganda/forecast/rain/"})

    def test_deleting_a_private_collection_removes_its_prefix(self):
        Collection.objects.filter(pk=self.rain.pk).update(visibility=Collection.Visibility.PRIVATE)

        policy = self.delete(self.rain)

        self.assertEqual(self.denied(policy), {"uganda/forecast/rain/"})

    def test_deleting_a_restricted_variable_removes_its_prefix(self):
        Variable.objects.filter(pk=self.t2m.pk).update(download_access=RESTRICTED)

        policy = self.delete(self.t2m)

        self.assertEqual(self.denied(policy), {"uganda/forecast/rain/"})

    def test_deleting_a_catalog_removes_every_prefix_under_it_in_one_rewrite(self):
        policy = self.delete(self.uganda_catalog)

        self.assertEqual(self.denied(policy), set())
        self.assertEqual(self.delays, 1)

    def test_a_public_collection_made_again_under_a_deleted_ones_slug_is_readable(self):
        Collection.objects.filter(pk=self.rain.pk).update(visibility=Collection.Visibility.PRIVATE)
        self.delete(self.rain)

        Collection.objects.create(catalog=self.catalog, name="rain", slug="rain")
        call_command("setup_minio", stdout=StringIO())

        self.assertNotIn("kenya/forecast/rain/", self.denied(self.policies_put()[-1]))

    def test_a_delete_that_rolls_back_rewrites_nothing(self):
        from django.db import transaction

        from georiva.downloads.tasks import rewrite_assets_bucket_policy

        Collection.objects.filter(pk=self.rain.pk).update(download_access=RESTRICTED)
        with (
            patch.object(rewrite_assets_bucket_policy, "delay") as delay,
            self.captureOnCommitCallbacks(execute=True),
        ):
            try:
                with transaction.atomic():
                    self.rain.delete()
                    raise RuntimeError("rolled back")
            except RuntimeError:
                pass

        delay.assert_not_called()


class APolicyOverTheCeilingIsRefusedTests(AChangeOfDownloadAccessRewritesThePolicyTests):
    """The ceiling here holds what is restricted now (Uganda's one collection) and no more."""

    def setUp(self):
        super().setUp()
        from georiva.downloads.bucket_policy import policy_document

        ceiling = override_settings(GEORIVA_ASSETS_POLICY_MAX_BYTES=len(policy_document(["uganda/forecast/rain/"])))
        ceiling.enable()
        self.addCleanup(ceiling.disable)

    # Inherited tests that grow the policy cannot pass under this ceiling.
    test_restricting_a_collection_denies_its_prefix = None
    test_restricting_a_variable_denies_its_prefix_alone = None
    test_restricting_a_catalog_denies_every_collection_inheriting_from_it = None
    test_an_open_variable_in_a_restricted_collection_stays_under_the_collections_deny = None
    test_reverting_to_open_removes_the_prefix = None
    test_a_vector_made_restricted_beside_its_parts_is_denied = None
    test_restricting_a_vectors_part_denies_the_vector_too = None
    test_reverting_to_inherit_removes_the_prefix = None
    test_another_organisations_prefixes_are_unaffected = None

    def test_a_change_past_the_ceiling_is_refused_and_suggests_collections(self):
        with self.assertRaisesMessage(ValidationError, "Restrict whole collections"):
            self.change(self.t2m, RESTRICTED)

    def test_a_refused_change_leaves_the_setting_unchanged(self):
        with self.assertRaises(ValidationError):
            self.change(self.rain, RESTRICTED)

        self.rain.refresh_from_db()
        self.assertIsNone(self.rain.download_access)

    def test_a_refused_change_leaves_the_policy_unchanged(self):
        with self.assertRaises(ValidationError):
            self.change(self.catalog, RESTRICTED)

        self.assertEqual(self.policies_put(), [])

    def test_a_form_hears_of_it_before_saving(self):
        self.rain.download_access = RESTRICTED

        with self.assertRaises(ValidationError) as refused:
            self.rain.full_clean()

        self.assertIn("download_access", refused.exception.error_dict)

    def test_a_change_that_shrinks_the_policy_still_applies_over_the_ceiling(self):
        from georiva.downloads.bucket_policy import policy_document

        # Room for nothing restricted at all: Uganda's collection is already over it.
        with override_settings(GEORIVA_ASSETS_POLICY_MAX_BYTES=len(policy_document([]))):
            policy = self.change(self.uganda_catalog, None)

        self.assertEqual(self.denied(policy), set())

    def test_the_rewrite_never_applies_part_of_a_policy(self):
        from georiva.downloads.tasks import rewrite_assets_bucket_policy

        # Two changes that raced past the check leave more restricted than fits.
        Collection.objects.filter(pk=self.rain.pk).update(download_access=RESTRICTED)

        rewrite_assets_bucket_policy.apply()

        self.assertEqual(self.policies_put(), [])


class AnInactiveCollectionIsDeniedTests(BucketPolicyTestCase):
    """Withdrawing a collection withdraws its files: inactive, itself or through its catalog, it is served to nobody."""

    def switch(self, node, active):
        from georiva.downloads.tasks import rewrite_assets_bucket_policy

        node.is_active = active
        with (
            patch.object(rewrite_assets_bucket_policy, "delay", side_effect=rewrite_assets_bucket_policy.apply),
            self.captureOnCommitCallbacks(execute=True),
        ):
            node.save()
        put = self.policies_put()
        return self.denied(put[-1]) if put else None

    def test_making_a_collection_inactive_denies_its_prefix(self):
        self.assertEqual(self.switch(self.rain, False), {"kenya/forecast/rain/", "uganda/forecast/rain/"})

    def test_making_it_active_again_removes_the_prefix(self):
        self.switch(self.rain, False)

        self.assertEqual(self.switch(self.rain, True), {"uganda/forecast/rain/"})

    def test_an_inactive_catalog_is_denied_whole_in_one_prefix(self):
        # One, however many collections it holds: the policy has a size limit.
        self.assertEqual(self.switch(self.catalog, False), {"kenya/forecast/", "uganda/forecast/rain/"})

    def test_making_a_catalog_active_again_leaves_denied_what_was(self):
        Collection.objects.filter(pk=self.rain.pk).update(visibility=Collection.Visibility.PRIVATE)
        Variable.objects.filter(pk=self.t2m.pk).update(download_access=RESTRICTED)
        self.switch(self.catalog, False)

        self.assertEqual(
            self.switch(self.catalog, True),
            {"kenya/forecast/rain/", "kenya/forecast/temp/t2m/", "uganda/forecast/rain/"},
        )

    def test_an_inactive_catalog_with_no_collections_takes_no_room(self):
        self.assertIsNone(self.switch(build_catalog(self.kenya, "empty"), False))

    def test_making_a_private_collection_inactive_moves_nothing_so_rewrites_nothing(self):
        Collection.objects.filter(pk=self.rain.pk).update(visibility=Collection.Visibility.PRIVATE)
        self.rain.refresh_from_db()

        self.assertIsNone(self.switch(self.rain, False))

    def test_making_a_collection_inactive_past_the_ceiling_is_refused_on_active(self):
        from georiva.downloads.bucket_policy import policy_document

        self.rain.is_active = False
        with override_settings(GEORIVA_ASSETS_POLICY_MAX_BYTES=len(policy_document(["uganda/forecast/rain/"]))):
            with self.assertRaises(ValidationError) as refused:
                self.rain.full_clean()

        self.assertIn("is_active", refused.exception.error_dict)
        self.assertIn("inactive", str(refused.exception))
