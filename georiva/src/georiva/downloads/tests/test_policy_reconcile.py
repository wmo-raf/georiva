"""A policy that could not be put is put later, and until then GeoRiva says so (ADR 0057 §6)."""

import json
from unittest.mock import patch

from django.test import override_settings
from django.urls import reverse

from georiva.config.celery import app
from georiva.core.models import Catalog, Collection, DownloadAccess
from georiva.events.models import EventIndex

from ..bucket_policy import policy_document
from .test_bucket_policy import ASSETS, BUCKETS, BucketPolicyTestCase
from .test_data_access_page import DataAccessTestCase

RESTRICTED = DownloadAccess.RESTRICTED
REWRITE = "georiva.downloads.tasks.rewrite_assets_bucket_policy"
RECONCILE = "georiva.downloads.tasks.reconcile_assets_bucket_policy"
STORAGE_DOWN = ConnectionError("storage is unreachable")


def run(task_name):
    app.loader.import_default_modules()
    return app.tasks[task_name].apply()


def failures():
    """The failed Domain events recorded, as (organisation slug or None, event type), oldest first."""
    return list(
        EventIndex.objects.filter(outcome_class="failed")
        .order_by("occurred_at")
        .values_list("organisation__slug", "event_type")
    )


class APolicyThatWasLostIsPutAgainTests(BucketPolicyTestCase):
    def test_the_periodic_task_puts_the_policy_generated_from_the_settings_now(self):
        # A change whose own rewrite never ran.
        Collection.objects.filter(pk=self.rain.pk).update(download_access=RESTRICTED)

        run(RECONCILE)

        self.assertEqual(self.denied(self.policies_put()[-1]), {"kenya/forecast/rain/", "uganda/forecast/rain/"})

    def test_it_runs_every_five_minutes_on_the_default_queue(self):
        from django_celery_beat.models import PeriodicTask

        from georiva.downloads.tasks import setup_periodic_tasks

        setup_periodic_tasks(sender=app)

        scheduled = PeriodicTask.objects.get(task=RECONCILE)
        self.assertEqual((scheduled.interval.every, scheduled.interval.period), (5, "minutes"))
        self.assertEqual(app.tasks[RECONCILE].queue, "georiva-default")

    @override_settings(GEORIVA_STORAGE_BACKEND="local")
    def test_it_does_nothing_where_storage_has_no_bucket_policy(self):
        run(RECONCILE)

        self.assertEqual(self.policies_put(), [])


class AFailureToApplyIsRecordedTests(BucketPolicyTestCase):
    """The organisations with a restriction not applied yet hear of it on their Failures page."""

    EVENT = "georivadownloads.assetspolicynotapplied"

    def setUp(self):
        super().setUp()
        self.s3.put_bucket_policy.side_effect = STORAGE_DOWN

    def test_a_rewrite_out_of_retries_is_a_failure_of_each_organisation_with_a_restriction_not_applied(self):
        run(REWRITE)

        self.assertEqual(failures(), [("uganda", self.EVENT)])

    def test_a_policy_too_large_is_one_too(self):
        self.s3.put_bucket_policy.side_effect = None
        with override_settings(GEORIVA_ASSETS_POLICY_MAX_BYTES=10):
            run(REWRITE)

        self.assertEqual(failures(), [("uganda", self.EVENT)])

    def test_the_periodic_task_records_it_once_while_it_lasts(self):
        run(REWRITE)
        run(RECONCILE)
        run(RECONCILE)

        self.assertEqual(len(failures()), 1)

    def test_an_organisation_reached_later_in_the_same_spell_hears_too(self):
        run(RECONCILE)
        Collection.objects.filter(pk=self.rain.pk).update(download_access=RESTRICTED)
        run(RECONCILE)

        self.assertEqual(failures(), [("uganda", self.EVENT), ("kenya", self.EVENT)])

    def test_a_new_spell_is_recorded_again(self):
        run(RECONCILE)
        self.s3.put_bucket_policy.side_effect = None
        run(RECONCILE)
        self.s3.put_bucket_policy.side_effect = STORAGE_DOWN
        Collection.objects.filter(pk=self.uganda_rain.pk).update(slug="rain-2")
        run(RECONCILE)

        self.assertEqual(failures(), [("uganda", self.EVENT)] * 2)

    def test_with_every_restriction_applied_it_is_the_instances_failure(self):
        Catalog.objects.filter(pk=self.uganda_catalog.pk).update(download_access=None)

        run(RECONCILE)

        self.assertEqual(failures(), [(None, self.EVENT)])

    def test_what_storage_denied_before_the_first_put_counts_as_applied(self):
        Collection.objects.filter(pk=self.rain.pk).update(download_access=RESTRICTED)
        self.s3.get_bucket_policy.return_value = {"Policy": policy_document(["kenya/forecast/rain/"], ASSETS)}

        run(REWRITE)

        self.assertEqual(failures(), [("uganda", self.EVENT)])

    def test_once_a_policy_was_put_what_it_denied_is_not_asked_of_storage(self):
        self.s3.put_bucket_policy.side_effect = None
        run(REWRITE)
        self.s3.put_bucket_policy.side_effect = STORAGE_DOWN
        run(RECONCILE)

        self.s3.get_bucket_policy.assert_not_called()

    def test_a_policy_applied_records_nothing(self):
        self.s3.put_bucket_policy.side_effect = None

        run(REWRITE)
        run(RECONCILE)

        self.assertEqual(failures(), [])


@override_settings(GEORIVA_STORAGE_BACKEND="s3", GEORIVA_BUCKETS=BUCKETS)
class ThePageSaysWhatIsNotAppliedTests(DataAccessTestCase):
    """The "licensed" collection is Restricted; whether storage blocks it yet is what the page adds."""

    NOTICE = "Not yet applied in storage"

    def setUp(self):
        super().setUp()
        client = patch("georiva.downloads.bucket_policy.boto3.client")
        self.s3 = client.start().return_value
        self.addCleanup(client.stop)
        self.login(self.admin)

    def page(self):
        return self.client.get(reverse("data_access"))

    def detail(self, collection):
        return self.client.get(reverse("data_access_collection", args=[collection.pk]))

    def test_a_restriction_storage_has_not_been_given_is_named(self):
        response = self.page()

        self.assertContains(response, self.NOTICE)
        self.assertContains(response, "kenya/models/licensed/")

    def storage_answers(self, *statements):
        policy = {"Version": "2012-10-17", "Statement": list(statements)}
        self.s3.get_bucket_policy.return_value = {"Policy": json.dumps(policy)}

    def denial(self, **changes):
        return {
            "Effect": "Deny",
            "Principal": {"AWS": ["*"]},
            "Action": ["s3:GetObject"],
            "Resource": [f"arn:aws:s3:::{ASSETS}/kenya/models/licensed/*"],
            **changes,
        }

    def test_before_the_first_put_what_storage_denies_already_is_not_named(self):
        for denial in (
            self.denial(),
            self.denial(Principal="*", Action="s3:*", Resource=f"arn:aws:s3:::{ASSETS}/kenya/models/licensed/*"),
        ):
            with self.subTest(denial=denial):
                self.storage_answers(denial)

                self.assertNotContains(self.page(), self.NOTICE)
                self.assertNotContains(self.detail(self.licensed), self.NOTICE)

    def test_before_the_first_put_only_a_denial_of_every_anonymous_read_counts(self):
        for changes in (
            {"Effect": "Allow"},
            {"Principal": {"AWS": ["arn:aws:iam::1:user/someone"]}},
            {"Action": ["s3:PutObject"]},
            {"Condition": {"Bool": {"aws:SecureTransport": "false"}}},
            {"Resource": [f"arn:aws:s3:::{ASSETS}/kenya/models/licensed/one.tif"]},
            {"Resource": ["arn:aws:s3:::another-bucket/kenya/models/licensed/*"]},
        ):
            with self.subTest(changes=changes):
                self.storage_answers(self.denial(**changes))

                self.assertContains(self.page(), "kenya/models/licensed/")

    def test_once_applied_the_page_says_nothing_of_it(self):
        run(REWRITE)

        self.assertNotContains(self.page(), self.NOTICE)
        self.assertNotContains(self.detail(self.licensed), self.NOTICE)

    def test_it_is_said_beside_the_node_and_no_other(self):
        self.assertContains(self.detail(self.licensed), self.NOTICE)
        self.assertNotContains(self.detail(self.open_data), self.NOTICE)

    def test_a_reopened_collection_storage_still_blocks_is_named_too(self):
        run(REWRITE)
        Collection.objects.filter(pk=self.licensed.pk).update(download_access=None)

        self.assertContains(self.page(), self.NOTICE)
        self.assertContains(self.detail(self.licensed), self.NOTICE)

    def test_another_organisations_prefixes_are_not_shown(self):
        Collection.objects.filter(pk=self.uganda_collection.pk).update(download_access=RESTRICTED)

        self.assertNotContains(self.page(), "uganda/")

    @override_settings(GEORIVA_STORAGE_BACKEND="local")
    def test_storage_without_a_bucket_policy_has_nothing_to_apply(self):
        self.assertNotContains(self.page(), self.NOTICE)

    def test_a_change_saved_while_the_queue_is_down_is_answered_as_saved(self):
        from georiva.downloads.tasks import rewrite_assets_bucket_policy

        with (
            patch.object(rewrite_assets_bucket_policy, "delay", side_effect=ConnectionError("queue is down")),
            self.captureOnCommitCallbacks(execute=True),
        ):
            response = self.client.post(
                reverse("data_access_set"),
                {"nodes": [f"collection:{self.open_data.pk}"], "setting": "restricted", "confirmed": "1"},
            )

        self.assertEqual(response.status_code, 200)
        self.open_data.refresh_from_db()
        self.assertEqual(self.open_data.download_access, RESTRICTED)
        self.assertContains(self.detail(self.open_data), self.NOTICE)
