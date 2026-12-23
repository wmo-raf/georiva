"""An operator cancels a file's ingestion from the Ingestion Activity page (#1075)."""

import json
import re
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Permission
from django.contrib.contenttypes.models import ContentType
from django.test import TestCase
from django.urls import reverse
from task_ferry.handler import JobHandler

from georiva.core.models import Catalog, Collection, Item, Unit, Variable
from georiva.core.testing import sign_in_member
from georiva.ingestion.models import FileIngestion, FileIngestionFinished, FileIngestionJob, PushFeed
from georiva.ingestion.result import IngestionResult
from georiva.ingestion.service import IngestionService
from georiva.ingestion.testing import use_own_channel
from georiva.organisations.testing import dial_org, make_organisation

KEY = "test-org/wrf/surface/wrf.nc"
CANCELLED = "Cancelled by operator"
AS_SCRIPT = {"HTTP_X_REQUESTED_WITH": "XMLHttpRequest"}


def make_job(path=KEY):
    return FileIngestionJob.objects.create(
        content_type=ContentType.objects.get_for_model(FileIngestionJob, for_concrete_model=False),
        file_path=path,
        bucket="incoming",
    )


class CancelBase(TestCase):
    def setUp(self):
        use_own_channel(self)
        dial_org(self.client)
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="WRF", slug="wrf", file_format="netcdf"
        )
        self.collection = Collection.objects.create(catalog=self.catalog, name="Surface", slug="surface")
        self.feed = PushFeed.objects.create(catalog=self.catalog, name="WRF", valid_time_format="CONTENT")
        FileIngestion.register(bucket="incoming", file_path=KEY)
        self.job = make_job()
        self.addCleanup(self.job.clear_cache)

    def file(self):
        return FileIngestion.objects.get(file_path=KEY)

    def cancel(self, job=None):
        return self.client.post(reverse("ingestion_job_cancel", args=[(job or self.job).pk]), **AS_SCRIPT)

    def sign_in_with(self, *codenames):
        user = sign_in_member(self.client)
        user.user_permissions.add(
            *Permission.objects.filter(content_type__app_label="georivaingestion", codename__in=codenames)
        )
        return user


class CancelViewTests(CancelBase):
    def test_whoever_may_run_the_feed_cancels_a_job_nobody_started_by_hand(self):
        self.sign_in_with("change_pushfeed")

        response = self.cancel()

        self.assertEqual(response.status_code, 200)
        self.job.refresh_from_db()
        self.assertEqual(self.job.state, "cancelled")

    def test_a_member_who_may_not_run_the_feed_is_refused(self):
        self.sign_in_with()

        self.assertEqual(self.cancel().status_code, 403)
        self.job.refresh_from_db()
        self.assertEqual(self.job.state, "pending")

    def test_another_organisations_job_is_not_found(self):
        make_organisation("uganda")
        self.client.force_login(get_user_model().objects.create_superuser("root", "r@x.com", "pw"))
        other = make_job("uganda/wrf/surface/wrf.nc")

        self.assertEqual(self.cancel(other).status_code, 404)
        other.refresh_from_db()
        self.assertEqual(other.state, "pending")

    def test_a_job_that_has_ended_says_so(self):
        self.sign_in_with("change_pushfeed")
        self.job.mark_finished()

        response = self.cancel()

        self.assertEqual(response.status_code, 409)
        self.assertTrue(response.json()["error"])

    def test_reading_the_address_cancels_nothing(self):
        self.sign_in_with("change_pushfeed")
        response = self.client.get(reverse("ingestion_job_cancel", args=[self.job.pk]))
        self.assertEqual(response.status_code, 405)


class ActivityPageOffersCancelTests(CancelBase):
    def cancellable(self):
        html = self.client.get(reverse("ingestion_activity_feed")).content.decode()
        found = re.search(r'id="iaf-cancellable-catalogs"[^>]*>(.*?)</script>', html, re.S)
        return json.loads(found.group(1))

    def test_it_names_the_catalogs_whose_files_the_person_may_cancel(self):
        self.sign_in_with("change_pushfeed")
        self.assertEqual(self.cancellable(), ["wrf"])

    def test_a_member_who_may_only_look_is_offered_none(self):
        self.sign_in_with()
        self.assertEqual(self.cancellable(), [])


class CancelledJobTests(CancelBase):
    def run_job(self, process_file):
        with (
            patch("georiva.ingestion.service.IngestionService.process_file", side_effect=process_file),
            patch("georiva.ingestion.progress.PublishingProgress"),
        ):
            JobHandler.run(self.job)
        self.job.refresh_from_db()

    def result(self, **fields):
        return IngestionResult(
            origin_file=KEY,
            origin_bucket="incoming",
            catalog_slug="wrf",
            collection_slug="surface",
            timestamp=datetime.now(UTC),
            **fields,
        )

    def assert_cancelled(self):
        log = self.file()
        self.assertEqual((log.status, log.error, log.locked_by), ("failed", CANCELLED, ""))
        self.assertEqual(self.job.state, "cancelled")
        self.assertEqual(FileIngestionFinished.objects.filter(file_ingestion=log).count(), 1)

    def test_a_running_file_is_stopped_and_not_retried_by_the_sweep(self):
        def process_file(*, is_cancelled, **kwargs):
            self.assertFalse(is_cancelled())
            JobHandler.cancel(None, self.job.pk)
            return self.result(success=False, cancelled=is_cancelled())

        self.run_job(process_file)

        self.assert_cancelled()
        self.assertNotIn(self.file(), FileIngestion.get_retryable())

    def test_a_queued_file_never_starts(self):
        JobHandler.cancel(None, self.job.pk)
        self.job.refresh_from_db()

        self.run_job(lambda **kwargs: self.fail("ingested"))

        self.assert_cancelled()
        self.assertFalse(FileIngestion.acquire("incoming", KEY))

    def test_cancelling_a_queued_job_leaves_a_file_another_job_holds(self):
        FileIngestion.acquire("incoming", KEY, "task-ferry-job-other")
        JobHandler.cancel(None, self.job.pk)
        self.job.refresh_from_db()

        self.run_job(lambda **kwargs: self.fail("ingested"))

        self.assertEqual(self.file().status, "processing")

    def test_a_cancel_after_the_last_step_is_too_late(self):
        """The data is written and the source file may be gone: the file completed, whatever was asked."""

        def process_file(**kwargs):
            JobHandler.cancel(None, self.job.pk)
            return self.result(success=True, items_created=["1"])

        self.run_job(process_file)

        self.assertEqual(self.file().status, "completed")
        self.assertEqual(self.job.state, "finished")


class ServiceStopsTests(CancelBase):
    def test_it_stops_between_timesteps_keeping_the_file_and_announcing_what_it_wrote(self):
        times = [datetime(2026, 1, 1, hour, tzinfo=UTC) for hour in (0, 6, 12)]
        unit, _ = Unit.objects.get_or_create(name="Kelvin", defaults={"symbol": "K"})
        Variable.objects.create(
            collection=self.collection,
            name="t",
            slug="t",
            source_unit=unit,
            unit=unit,
            sources=[("primary", {"source_name": "t"})],
        )
        written = []

        def process_timestamp(*, timestamp, **kwargs):
            written.append(timestamp)
            item = Item.objects.create(collection=self.collection, time=timestamp)
            return item, [], {}, []

        plugin = MagicMock(time_from_filename=False)
        plugin.get_timestamps.return_value = times
        service = IngestionService()
        service._source_file_manager = MagicMock()
        with (
            patch("georiva.ingestion.service.format_registry") as registry,
            patch("georiva.ingestion.service.storage"),
            patch("georiva.ingestion.service.IngestionHandler") as handler,
            patch.object(IngestionService, "_has_a_step", return_value=True),
            patch.object(IngestionService, "_announce_published") as announced,
        ):
            registry.get.return_value = plugin
            handler.return_value.process_timestamp.side_effect = process_timestamp
            result = service.process_file(KEY, is_cancelled=lambda: len(written) == 1)

        self.assertTrue(result.cancelled)
        self.assertFalse(result.success)
        self.assertEqual(written, times[:1])
        self.assertEqual(len(announced.call_args.args[1]), 1)
        service._source_file_manager.cleanup.assert_not_called()
