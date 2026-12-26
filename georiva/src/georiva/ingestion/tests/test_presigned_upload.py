"""A person's upload sent straight to storage on a presigned URL (ADR 0034)."""

import uuid
from datetime import timedelta
from unittest.mock import MagicMock, PropertyMock, patch

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.utils import timezone

from georiva.core.models import Catalog
from georiva.core.storage import BucketType
from georiva.events.models import SweepIntervened
from georiva.ingestion.abandoned import ABANDONED_REASON, ingest_unreported, reject_abandoned
from georiva.ingestion.consumer import WAITING_WINDOW, _handle_event
from georiva.ingestion.models import (
    Delivery,
    DeliveryRejected,
    FileIngestion,
    FileIngestionFinished,
    FileIngestionJob,
    PushFeed,
    UploadSession,
)
from georiva.ingestion.tests.test_upload_page import _geotiff_setup, _grib_setup
from georiva.ingestion.upload_views import MAX_SINGLE_PUT_BYTES, PRESIGN_TTL
from georiva.organisations.testing import dial_org, make_organisation

User = get_user_model()

PREPARE_URL = "/admin/push-feeds/{}/prepare/"
SIGN_URL = "/admin/push-feeds/{}/sign/"
COMPLETE_URL = "/admin/push-feeds/{}/complete/"

SIGNED_URL = "http://localhost:9000/georiva-incoming/key?X-Amz-Signature=abc"
GRIB_NAME = "GR--20250115T0600--wrf.grib2"
GRIB_KEY = "test-org/models/GR--20250115T0600--wrf.grib2"


def _bucket(is_s3=True, exists=True, size=123):
    bucket = MagicMock()
    bucket.is_s3 = is_s3
    bucket.get_upload_url.return_value = SIGNED_URL
    bucket.exists.return_value = exists
    bucket.size.return_value = size
    bucket.written_at.return_value = None
    return bucket


@patch("georiva.core.storage.StorageManager.incoming", new_callable=PropertyMock)
class PrepareTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("admin_pre", "p@u.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def _prepare(self, config, **extra):
        data = {"filenames": [GRIB_NAME], "sizes": [123_000_000], "times": [""], **extra}
        return self.client.post(PREPARE_URL.format(config.pk), data)

    def test_hands_back_a_delivery_for_each_file_and_signs_nothing_yet(self, mock_incoming):
        """A URL signed now could expire before a slow batch reaches its file (#1075)."""
        mock_incoming.return_value = bucket = _bucket()
        _, _, config, _ = _grib_setup()

        second = "GR--20250115T1200--wrf.grib2"
        response = self._prepare(config, filenames=[GRIB_NAME, second], sizes=[1, 2], times=["", ""])

        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["mode"], "presigned")
        deliveries = [Delivery.objects.get(pk=f["delivery_id"]) for f in data["files"]]
        self.assertEqual([d.file_path for d in deliveries], [GRIB_KEY, f"test-org/models/{second}"])
        bucket.get_upload_url.assert_not_called()

    def test_records_one_waiting_delivery_per_file_in_one_active_session(self, mock_incoming):
        mock_incoming.return_value = _bucket()
        _, _, config, _ = _grib_setup()

        data = self._prepare(config).json()

        session = UploadSession.objects.get(pk=data["upload_session_id"])
        self.assertEqual(session.status, UploadSession.Status.ACTIVE)
        delivery = Delivery.objects.get(pk=data["files"][0]["delivery_id"])
        self.assertEqual(delivery.session, session)
        self.assertEqual(delivery.status, Delivery.Status.RECEIVED)
        self.assertTrue(delivery.awaits_completion)
        self.assertEqual(delivery.sent_by, self.user)
        self.assertEqual(delivery.file_path, GRIB_KEY)

    def test_writes_nothing_to_storage(self, mock_incoming):
        mock_incoming.return_value = bucket = _bucket()
        _, _, config, _ = _grib_setup()

        self._prepare(config)

        bucket.save.assert_not_called()
        self.assertFalse(FileIngestion.objects.exists())
        self.assertFalse(FileIngestionJob.objects.exists())

    def test_a_backend_with_nothing_to_sign_for_says_to_post_the_files(self, mock_incoming):
        mock_incoming.return_value = _bucket(is_s3=False)
        _, _, config, _ = _grib_setup()

        response = self._prepare(config)

        self.assertEqual(response.json(), {"mode": "direct"})
        self.assertFalse(UploadSession.objects.exists())
        self.assertFalse(Delivery.objects.exists())

    def test_a_file_over_the_single_put_limit_is_refused_before_anything_is_recorded(self, mock_incoming):
        mock_incoming.return_value = _bucket()
        _, _, config, _ = _grib_setup()

        response = self._prepare(config, sizes=[MAX_SINGLE_PUT_BYTES + 1])

        self.assertEqual(response.status_code, 400)
        self.assertIn(GRIB_NAME, response.json()["error"])
        self.assertFalse(UploadSession.objects.exists())

    def test_a_forecast_without_a_run_time_is_refused_before_anything_is_recorded(self, mock_incoming):
        mock_incoming.return_value = _bucket()
        _, _, config, _ = _grib_setup()

        response = self._prepare(config, filenames=["wrf.grib2"])

        self.assertEqual(response.status_code, 400)
        self.assertFalse(UploadSession.objects.exists())

    def test_a_geotiff_needs_a_variable_of_this_feed(self, mock_incoming):
        mock_incoming.return_value = _bucket()
        _, _, config, _ = _geotiff_setup()

        response = self.client.post(
            PREPARE_URL.format(config.pk),
            {"filenames": ["20250115.tif"], "sizes": [10], "variable_ids": ["999999"], "times": [""]},
        )

        self.assertEqual(response.status_code, 400)
        self.assertFalse(Delivery.objects.exists())

    def test_sizes_must_match_the_files(self, mock_incoming):
        mock_incoming.return_value = _bucket()
        _, _, config, _ = _grib_setup()

        self.assertEqual(self._prepare(config, sizes=[]).status_code, 400)
        self.assertEqual(self._prepare(config, sizes=["big"]).status_code, 400)
        self.assertFalse(UploadSession.objects.exists())

    def test_get_is_not_allowed(self, mock_incoming):
        _, _, config, _ = _grib_setup()
        self.assertEqual(self.client.get(PREPARE_URL.format(config.pk)).status_code, 405)


@patch("georiva.core.storage.StorageManager.incoming", new_callable=PropertyMock)
class SignTests(TestCase):
    """Each file's URL is signed as its turn comes, so a slow batch cannot outlive it (#1075)."""

    def setUp(self):
        self.user = User.objects.create_superuser("admin_sig", "s@u.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)
        _, _, self.config, _ = _grib_setup()
        self.session = UploadSession.objects.create(push_feed=self.config, user=self.user)
        self.first, self.second, self.third = [self._delivery(name) for name in ("a", "b", "c")]

    def _delivery(self, name):
        return Delivery.receive(
            push_feed=self.config,
            filename=name,
            file_path=f"test-org/models/{name}",
            session=self.session,
            sent_by=self.user,
            awaits_completion=True,
        )

    def _sign(self, delivery):
        return self.client.post(SIGN_URL.format(self.config.pk), {"delivery_id": delivery.pk})

    def test_signs_a_url_good_for_this_files_key_only(self, mock_incoming):
        mock_incoming.return_value = bucket = _bucket()

        response = self._sign(self.second)

        self.assertEqual(response.json(), {"upload_url": SIGNED_URL})
        bucket.get_upload_url.assert_called_once_with("test-org/models/b", PRESIGN_TTL)

    def test_the_files_still_to_be_sent_go_on_being_waited_for(self, mock_incoming):
        """A batch longer than the window would otherwise have its last files rejected before their turn."""
        mock_incoming.return_value = _bucket()
        Delivery.objects.update(received_at=timezone.now() - WAITING_WINDOW + timedelta(minutes=1))

        self._sign(self.second)

        soon = timezone.now() + timedelta(minutes=5)
        self.assertEqual(reject_abandoned(now=soon), 1)
        for delivery, status in ((self.first, "rejected"), (self.second, "received"), (self.third, "received")):
            delivery.refresh_from_db()
            self.assertEqual(delivery.status, status, delivery.original_filename)

    def test_a_delivery_no_longer_waited_for_is_not_signed(self, mock_incoming):
        mock_incoming.return_value = bucket = _bucket()
        self.first.mark_rejected(ABANDONED_REASON)

        response = self._sign(self.first)

        self.assertEqual(response.status_code, 409)
        self.assertEqual(response.json()["error"], ABANDONED_REASON)
        bucket.get_upload_url.assert_not_called()

    def test_someone_elses_delivery_is_not_found(self, mock_incoming):
        self.client.force_login(User.objects.create_superuser("admin_other", "o@u.com", "pw"))

        self.assertEqual(self._sign(self.first).status_code, 404)

    def test_get_is_not_allowed(self, mock_incoming):
        self.assertEqual(self.client.get(SIGN_URL.format(self.config.pk)).status_code, 405)


@patch("georiva.ingestion.tasks.process_incoming_file")
@patch("georiva.core.storage.StorageManager.incoming", new_callable=PropertyMock)
class CompleteTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("admin_cmp", "c@u.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)
        _, _, self.config, _ = _grib_setup()
        self.session = UploadSession.objects.create(push_feed=self.config, user=self.user)
        self.delivery = Delivery.receive(
            push_feed=self.config,
            filename=GRIB_NAME,
            file_path=GRIB_KEY,
            session=self.session,
            sent_by=self.user,
            awaits_completion=True,
        )

    def _complete(self, delivery=None):
        return self.client.post(COMPLETE_URL.format(self.config.pk), {"delivery_id": (delivery or self.delivery).pk})

    def test_starts_ingestion_with_the_job_the_page_follows(self, mock_incoming, mock_task):
        mock_incoming.return_value = _bucket(size=123)

        response = self._complete()

        self.assertEqual(response.status_code, 200)
        job = FileIngestionJob.objects.get(file_path=GRIB_KEY)
        self.assertEqual(response.json(), {"id": self.delivery.pk, "status": "accepted", "job_id": job.pk})
        mock_task.delay.assert_called_once_with(
            file_path=GRIB_KEY,
            origin_bucket=BucketType.INCOMING,
            reference_time="2025-01-15T06:00:00+00:00",
            job_id=job.pk,
        )

    def test_accepts_the_delivery_registers_the_file_and_settles_the_session(self, mock_incoming, mock_task):
        mock_incoming.return_value = _bucket(size=123)

        self._complete()

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.ACCEPTED)
        self.assertEqual(self.delivery.bytes, 123)
        self.assertFalse(self.delivery.awaits_completion)
        self.assertEqual(FileIngestion.objects.get(file_path=GRIB_KEY).status, FileIngestion.Status.PENDING)
        self.session.refresh_from_db()
        self.assertEqual(self.session.status, UploadSession.Status.COMPLETED)

    def test_a_file_that_did_not_arrive_starts_nothing(self, mock_incoming, mock_task):
        mock_incoming.return_value = _bucket(exists=False)

        response = self._complete()

        self.assertEqual(response.status_code, 409)
        self.assertEqual(response.json()["status"], "missing")
        mock_task.delay.assert_not_called()
        self.assertFalse(FileIngestionJob.objects.exists())
        self.delivery.refresh_from_db()
        self.assertTrue(self.delivery.awaits_completion)
        self.assertEqual(self.delivery.status, Delivery.Status.RECEIVED)

    def test_a_rejected_delivery_says_why(self, mock_incoming, mock_task):
        mock_incoming.return_value = _bucket()
        self.delivery.mark_rejected("Could not extract a valid time")

        response = self._complete()

        self.assertEqual(response.status_code, 409)
        self.assertEqual(response.json()["status"], "rejected")
        self.assertIn("valid time", response.json()["error"])
        mock_task.delay.assert_not_called()

    def test_a_file_the_sweep_already_took_is_not_reported_missing(self, mock_incoming, mock_task):
        """The Sweep found and ingested it before this call, which deletes it from ``incoming`` (#1075)."""
        mock_incoming.return_value = _bucket(exists=False)
        self.delivery.accept_unannounced()

        response = self._complete()

        self.assertEqual(response.json(), {"id": self.delivery.pk, "status": "accepted", "job_id": None})
        mock_task.delay.assert_not_called()

    def test_calling_again_returns_the_same_job_and_enqueues_nothing_more(self, mock_incoming, mock_task):
        mock_incoming.return_value = _bucket()
        first = self._complete().json()

        second = self._complete().json()

        self.assertEqual(second["job_id"], first["job_id"])
        mock_task.delay.assert_called_once()
        self.assertEqual(FileIngestionJob.objects.count(), 1)

    def test_a_notification_that_got_there_first_still_leaves_one_enqueue(self, mock_incoming, mock_task):
        mock_incoming.return_value = _bucket()
        # The notification admitted the file and registered it, then waited for this call.
        self.delivery.mark_accepted(file_path=GRIB_KEY, bytes=123)
        FileIngestion.register(bucket=BucketType.INCOMING, file_path=GRIB_KEY)

        response = self._complete()

        self.assertEqual(response.status_code, 200)
        mock_task.delay.assert_called_once()
        self.assertEqual(mock_task.delay.call_args.kwargs["job_id"], response.json()["job_id"])

    def test_a_reupload_of_a_finished_file_is_ingested_again(self, mock_incoming, mock_task):
        mock_incoming.return_value = _bucket()
        log, _ = FileIngestion.register(bucket=BucketType.INCOMING, file_path=GRIB_KEY)
        FileIngestion.objects.filter(pk=log.pk).update(status=FileIngestion.Status.COMPLETED)

        self._complete()

        log.refresh_from_db()
        self.assertEqual(log.status, FileIngestion.Status.PENDING)
        mock_task.delay.assert_called_once()

    def test_completing_the_last_file_settles_a_batch_with_a_rejected_one(self, mock_incoming, mock_task):
        mock_incoming.return_value = _bucket()
        other = Delivery.receive(
            push_feed=self.config, filename="b", file_path="test-org/models/b", session=self.session, sent_by=self.user
        )
        other.mark_rejected("refused")
        self.session.refresh_from_db()
        self.assertEqual(self.session.status, UploadSession.Status.ACTIVE)

        self._complete()

        self.session.refresh_from_db()
        self.assertEqual(self.session.status, UploadSession.Status.COMPLETED)

    def test_someone_elses_delivery_is_not_found(self, mock_incoming, mock_task):
        mock_incoming.return_value = _bucket()
        other = User.objects.create_superuser("admin_other", "o@u.com", "pw")
        self.client.force_login(other)

        self.assertEqual(self._complete().status_code, 404)
        mock_task.delay.assert_not_called()

    def test_a_delivery_of_another_feed_is_not_found(self, mock_incoming, mock_task):
        mock_incoming.return_value = _bucket()
        other_feed = PushFeed.objects.create(
            catalog=Catalog.objects.create(
                organisation=self.config.catalog.organisation, name="Other", slug="other", file_format="grib2"
            ),
            name="Other",
        )

        response = self.client.post(COMPLETE_URL.format(other_feed.pk), {"delivery_id": self.delivery.pk})

        self.assertEqual(response.status_code, 404)

    def test_get_is_not_allowed(self, mock_incoming, mock_task):
        self.assertEqual(self.client.get(COMPLETE_URL.format(self.config.pk)).status_code, 405)


class ConsumerWaitsForCompletionTests(TestCase):
    """The notification admits a presigned upload but leaves starting it to the browser's call."""

    def setUp(self):
        self.user = User.objects.create(username="amina")
        self.org = make_organisation("test-org")
        catalog = Catalog.objects.create(organisation=self.org, name="WRF", slug="wrf", file_format="netcdf")
        self.feed = PushFeed.objects.create(catalog=catalog, name="WRF", valid_time_format="CONTENT")
        self.key = "test-org/wrf/GR--20260101T0000--wrf.nc"
        patcher = patch("georiva.ingestion.quarantine.storage")
        patcher.start()
        self.addCleanup(patcher.stop)

    def _arrive(self):
        ev = {
            "s3": {"bucket": {"name": "georiva-incoming"}, "object": {"key": self.key, "size": 42}},
            "userIdentity": {"principalId": "minioadmin"},
        }
        with (
            patch("georiva.ingestion.consumer._resolve_origin", return_value=BucketType.INCOMING),
            patch("georiva.ingestion.consumer.process_incoming_file") as task,
        ):
            _handle_event(ev)
        return task

    def _receive(self, **extra):
        return Delivery.receive(push_feed=self.feed, filename="wrf.nc", file_path=self.key, sent_by=self.user, **extra)

    def test_admits_and_registers_the_file_but_does_not_enqueue_it(self):
        delivery = self._receive(awaits_completion=True)

        task = self._arrive()

        task.delay.assert_not_called()
        delivery.refresh_from_db()
        self.assertEqual(delivery.status, Delivery.Status.ACCEPTED)
        self.assertEqual(FileIngestion.objects.get(file_path=self.key).status, FileIngestion.Status.PENDING)

    def test_a_posted_upload_is_enqueued_as_before(self):
        self._receive()

        self._arrive().delay.assert_called_once()

    def test_enqueues_once_the_browser_has_completed(self):
        self._receive(awaits_completion=False)

        self._arrive().delay.assert_called_once()

    def test_the_latest_delivery_for_a_key_decides(self):
        self._receive(awaits_completion=False)
        self._receive(awaits_completion=True)

        self._arrive().delay.assert_not_called()

    def test_a_prepared_delivery_still_admits_the_file_up_to_the_window(self):
        delivery = self._receive(awaits_completion=True)
        Delivery.objects.filter(pk=delivery.pk).update(
            received_at=timezone.now() - WAITING_WINDOW + timedelta(minutes=5)
        )

        self._arrive()

        delivery.refresh_from_db()
        self.assertEqual(delivery.status, Delivery.Status.ACCEPTED)


class AbandonedDeliveryTests(TestCase):
    """A prepared delivery no file ever answered is rejected once the consumer would stop waiting."""

    def setUp(self):
        self.user = User.objects.create(username="amina")
        catalog = Catalog.objects.create(
            organisation=make_organisation("test-org"), name="WRF", slug="wrf", file_format="netcdf"
        )
        self.feed = PushFeed.objects.create(catalog=catalog, name="WRF", valid_time_format="CONTENT")
        self.session = UploadSession.objects.create(push_feed=self.feed, user=self.user)
        self.incoming = _bucket(exists=False)
        for target, mock in (
            ("georiva.core.storage.StorageManager.incoming", PropertyMock(return_value=self.incoming)),
            ("georiva.ingestion.tasks.process_incoming_file", MagicMock()),
        ):
            patcher = patch(target, mock)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.task = mock

    def _delivery(self, name, age, **extra):
        delivery = Delivery.receive(
            push_feed=self.feed,
            filename=name,
            file_path=f"test-org/wrf/{name}",
            session=self.session,
            sent_by=self.user,
            awaits_completion=extra.pop("awaits_completion", True),
            **extra,
        )
        Delivery.objects.filter(pk=delivery.pk).update(received_at=timezone.now() - age)
        return delivery

    def test_rejects_a_stale_prepared_delivery_and_records_why(self):
        delivery = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))

        self.assertEqual(reject_abandoned(), 1)

        delivery.refresh_from_db()
        self.assertEqual(delivery.status, Delivery.Status.REJECTED)
        self.assertEqual(delivery.reason, ABANDONED_REASON)
        event = DeliveryRejected.objects.get(delivery=delivery)
        self.assertEqual(event.reason, ABANDONED_REASON)
        self.assertEqual(event.correlation_id, delivery.correlation_id)

    def test_fails_a_session_none_of_whose_files_arrived(self):
        self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))

        reject_abandoned()

        self.session.refresh_from_db()
        self.assertEqual(self.session.status, UploadSession.Status.FAILED)

    def test_completes_a_session_when_the_other_files_were_accepted(self):
        self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        accepted = self._delivery("b.nc", timedelta(minutes=30))
        accepted.mark_accepted(check_session=False)

        reject_abandoned()

        self.session.refresh_from_db()
        self.assertEqual(self.session.status, UploadSession.Status.COMPLETED)

    def test_leaves_a_session_active_while_another_file_may_still_arrive(self):
        self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        waiting = self._delivery("b.nc", timedelta(minutes=30))

        reject_abandoned()

        self.session.refresh_from_db()
        self.assertEqual(self.session.status, UploadSession.Status.ACTIVE)
        waiting.refresh_from_db()
        self.assertEqual(waiting.status, Delivery.Status.RECEIVED)

    def test_leaves_a_delivery_still_within_the_window(self):
        delivery = self._delivery("a.nc", WAITING_WINDOW - timedelta(minutes=5))

        self.assertEqual(reject_abandoned(), 0)

        delivery.refresh_from_db()
        self.assertEqual(delivery.status, Delivery.Status.RECEIVED)

    def test_leaves_a_delivery_that_was_not_a_presigned_upload(self):
        delivery = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1), awaits_completion=False)

        self.assertEqual(reject_abandoned(), 0)

        delivery.refresh_from_db()
        self.assertEqual(delivery.status, Delivery.Status.RECEIVED)

    def test_leaves_a_delivery_whose_file_arrived(self):
        delivery = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        delivery.mark_accepted(check_session=False)

        self.assertEqual(reject_abandoned(), 0)

    def test_running_again_finds_nothing_more(self):
        self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))

        reject_abandoned()

        self.assertEqual(reject_abandoned(), 0)

    def _ingested(self, delivery, *, registered_at):
        log, _ = FileIngestion.register(bucket=BucketType.INCOMING, file_path=delivery.file_path)
        FileIngestion.objects.filter(pk=log.pk).update(
            status=FileIngestion.Status.COMPLETED, created_at=registered_at, completed_at=registered_at
        )

    def test_accepts_a_delivery_whose_file_was_ingested_since(self):
        """Its file arrived with nobody saying so: it is served, so it was not abandoned (#1075)."""
        delivery = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        arrived = timezone.now() - timedelta(hours=5)
        self._ingested(delivery, registered_at=arrived)

        self.assertEqual(reject_abandoned(), 0)

        delivery.refresh_from_db()
        self.assertEqual(delivery.status, Delivery.Status.ACCEPTED)
        # When the file came, not when this ran: a later moment reads as a write never ingested.
        self.assertEqual(delivery.accepted_at, arrived)
        self.assertFalse(delivery.awaits_completion)
        self.assertFalse(DeliveryRejected.objects.exists())
        self.session.refresh_from_db()
        self.assertEqual(self.session.status, UploadSession.Status.COMPLETED)

    def test_accepts_a_retry_whose_file_was_ingested_since(self):
        delivery = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1), awaits_completion=False)
        self._ingested(delivery, registered_at=timezone.now() - timedelta(hours=5))

        reject_abandoned()

        delivery.refresh_from_db()
        self.assertEqual(delivery.status, Delivery.Status.ACCEPTED)

    def _failed_for_good(self, delivery):
        """The key's earlier file, from days ago, failed with its retries used up: the Sweep leaves the key alone."""
        log, _ = FileIngestion.register(bucket=BucketType.INCOMING, file_path=delivery.file_path)
        FileIngestion.objects.filter(pk=log.pk).update(
            status=FileIngestion.Status.FAILED,
            retry_count=FileIngestion.MAX_RETRIES,
            created_at=timezone.now() - timedelta(days=2),
        )
        return log

    def test_a_file_in_storage_that_nothing_has_read_is_accepted_and_ingested(self):
        """Uploaded again after its key had failed for good, and the notification was lost (#1075)."""
        delivery = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        log = self._failed_for_good(delivery)
        self.incoming.written_at.return_value = timezone.now() - timedelta(hours=5)

        self.assertEqual(reject_abandoned(), 0)

        delivery.refresh_from_db()
        self.assertEqual(delivery.status, Delivery.Status.ACCEPTED)
        self.assertFalse(delivery.awaits_completion)
        self.assertFalse(DeliveryRejected.objects.exists())
        log.refresh_from_db()
        self.assertEqual((log.status, log.retry_count), (FileIngestion.Status.PENDING, 0))
        self.task.delay.assert_called_once()
        self.assertEqual(self.task.delay.call_args.kwargs["file_path"], delivery.file_path)
        intervention = SweepIntervened.objects.get()
        self.assertEqual(intervention.correlation_id, delivery.correlation_id)
        self.assertEqual(intervention.organisation_id, self.feed.catalog.organisation_id)

    def test_a_retrys_file_nothing_has_read_is_ingested_and_can_be_retried_again(self):
        delivery = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1), awaits_completion=False)
        self._failed_for_good(delivery)
        self.incoming.written_at.return_value = timezone.now() - timedelta(hours=5)

        reject_abandoned()

        delivery.refresh_from_db()
        self.assertEqual(delivery.status, Delivery.Status.ACCEPTED)
        self.task.delay.assert_called_once()

    def test_an_older_file_under_the_key_is_not_taken_for_the_upload(self):
        """The failed file is still there: a refused or broken file stays in ``incoming``."""
        delivery = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        self._failed_for_good(delivery)
        self.incoming.written_at.return_value = timezone.now() - timedelta(days=2)

        self.assertEqual(reject_abandoned(), 1)

        delivery.refresh_from_db()
        self.assertEqual(delivery.reason, ABANDONED_REASON)
        self.task.delay.assert_not_called()

    def test_a_file_written_in_the_second_the_upload_was_signed_is_its_file(self):
        """Storage tells the time to the whole second, rounded down."""
        delivery = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        signed = (timezone.now() - timedelta(hours=7)).replace(microsecond=700_000)
        Delivery.objects.filter(pk=delivery.pk).update(received_at=signed)
        self.incoming.written_at.return_value = signed.replace(microsecond=0)

        self.assertEqual(reject_abandoned(), 0)

    def test_a_storage_error_rejects_nothing_and_is_asked_again(self):
        first = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=2))
        second = self._delivery("b.nc", WAITING_WINDOW + timedelta(minutes=1))
        self.incoming.written_at.side_effect = lambda key: (_ for _ in ()).throw(ConnectionError("storage is down"))

        self.assertEqual(reject_abandoned(), 0)

        for delivery in (first, second):
            delivery.refresh_from_db()
            self.assertEqual(delivery.status, Delivery.Status.RECEIVED)
        self.assertFalse(DeliveryRejected.objects.exists())

        self.incoming.written_at.side_effect = None
        self.assertEqual(reject_abandoned(), 2)

    def test_a_file_a_later_upload_may_have_brought_waits_for_that_one(self):
        first = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        second = self._delivery("a.nc", timedelta(hours=2))
        self.incoming.written_at.return_value = timezone.now() - timedelta(hours=1)

        self.assertEqual(reject_abandoned(), 0)

        for delivery in (first, second):
            delivery.refresh_from_db()
            self.assertEqual(delivery.status, Delivery.Status.RECEIVED)

    def test_of_two_abandoned_uploads_of_one_key_the_later_one_brought_the_file(self):
        first = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=2))
        second = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        self.incoming.written_at.return_value = timezone.now() - timedelta(hours=5)

        self.assertEqual(reject_abandoned(), 1)

        first.refresh_from_db()
        second.refresh_from_db()
        self.assertEqual((first.status, second.status), (Delivery.Status.REJECTED, Delivery.Status.ACCEPTED))
        self.task.delay.assert_called_once()

    def test_an_ingestion_from_before_the_delivery_is_not_its_file(self):
        delivery = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        self._ingested(delivery, registered_at=timezone.now() - timedelta(days=1))

        self.assertEqual(reject_abandoned(), 1)

        delivery.refresh_from_db()
        self.assertEqual(delivery.reason, ABANDONED_REASON)

    def test_a_file_a_later_delivery_brought_is_not_this_ones(self):
        """The first try never arrived; the person sent the file again and that one did."""
        first = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=2))
        second = self._delivery("a.nc", WAITING_WINDOW + timedelta(minutes=1))
        second.mark_accepted(check_session=False)
        self._ingested(second, registered_at=timezone.now() - timedelta(hours=5))

        self.assertEqual(reject_abandoned(), 1)

        first.refresh_from_db()
        self.assertEqual(first.reason, ABANDONED_REASON)

    def _accepted_unreported(self, name="a.nc", *, accepted=WAITING_WINDOW + timedelta(minutes=1)):
        """The notification accepted the upload; the browser never reported it complete."""
        delivery = self._delivery(name, accepted + timedelta(minutes=5))
        delivery.mark_accepted(at=timezone.now() - accepted)
        self.incoming.written_at.return_value = delivery.accepted_at
        return delivery

    def _ended(self, log, ago):
        """``log``'s last attempt ended ``ago``."""
        FileIngestionFinished.objects.create(
            file_ingestion=log,
            outcome=FileIngestionFinished.Outcome.FAILED,
            bucket=log.bucket,
            file_path=log.file_path,
            occurred_at=timezone.now() - ago,
            correlation_id=uuid.uuid4(),
        )

    def test_an_accepted_upload_nobody_reported_is_ingested_when_its_key_had_failed_for_good(self):
        delivery = self._accepted_unreported()
        log = self._failed_for_good(delivery)
        self._ended(log, timedelta(days=2))

        self.assertEqual(ingest_unreported(), 1)

        self.task.delay.assert_called_once()
        self.assertEqual(self.task.delay.call_args.kwargs["file_path"], delivery.file_path)
        log.refresh_from_db()
        self.assertEqual((log.status, log.retry_count), (FileIngestion.Status.PENDING, 0))
        delivery.refresh_from_db()
        self.assertFalse(delivery.awaits_completion)
        self.assertEqual(Delivery.objects.count(), 1)
        self.assertEqual(ingest_unreported(), 0)

    def test_an_accepted_upload_whose_own_ingestion_failed_is_not_ingested_again(self):
        """The failure is the new file's: it was read, or cancelled, after it was accepted."""
        delivery = self._accepted_unreported()
        self._ended(self._failed_for_good(delivery), timedelta(hours=1))

        self.assertEqual(ingest_unreported(), 0)

        self.task.delay.assert_not_called()
        delivery.refresh_from_db()
        self.assertFalse(delivery.awaits_completion)

    def test_an_accepted_upload_the_browser_may_still_report_is_left(self):
        delivery = self._accepted_unreported(accepted=timedelta(hours=1))
        self._ended(self._failed_for_good(delivery), timedelta(days=2))

        self.assertEqual(ingest_unreported(), 0)

        delivery.refresh_from_db()
        self.assertTrue(delivery.awaits_completion)

    def test_an_accepted_upload_storage_cannot_be_asked_about_is_asked_again(self):
        delivery = self._accepted_unreported()
        self._ended(self._failed_for_good(delivery), timedelta(days=2))
        self.incoming.written_at.side_effect = ConnectionError("storage is down")

        self.assertEqual(ingest_unreported(), 0)

        self.incoming.written_at.side_effect = None
        self.assertEqual(ingest_unreported(), 1)

    def test_an_accepted_upload_waits_for_a_later_one_of_its_key(self):
        delivery = self._accepted_unreported()
        self._ended(self._failed_for_good(delivery), timedelta(days=2))
        self._delivery("a.nc", timedelta(minutes=5))

        self.assertEqual(ingest_unreported(), 0)

        self.task.delay.assert_not_called()
        delivery.refresh_from_db()
        self.assertTrue(delivery.awaits_completion)
