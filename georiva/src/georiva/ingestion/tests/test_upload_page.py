from unittest.mock import MagicMock, PropertyMock, patch

from django.contrib.auth import get_user_model
from django.core.files.uploadedfile import SimpleUploadedFile
from django.test import TestCase, override_settings

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.ingestion.models import (
    Delivery,
    DeliveryReceived,
    FileIngestion,
    FileIngestionJob,
    PushFeed,
    UploadSession,
)
from georiva.organisations.testing import dial_org, make_organisation, org_host

User = get_user_model()

PAGE_URL = "/admin/push-feeds/{}/upload/"
DELIVERIES_URL = "/admin/push-feeds/{}/"
EXTRACT_URL = "/admin/push-feeds/{}/extract-times/"
SUBMIT_URL = "/admin/push-feeds/{}/submit/"

INCOMING_BUCKET_NAME = "georiva-incoming"


def _unit():
    return Unit.objects.get_or_create(name="Kelvin", symbol="K")[0]


def _geotiff_setup():
    """Observation GeoTIFF catalog: dated path, valid time from filename."""
    catalog = Catalog.objects.create(
        organisation=make_organisation(), name="Imagery", slug="imagery", file_format="geotiff"
    )
    collection = Collection.objects.create(catalog=catalog, name="NDVI", slug="ndvi")
    config = PushFeed.objects.create(
        catalog=catalog,
        name="NDVI uploads",
        is_forecast=False,
        valid_time_format="YYYYMMDD",
    )
    variable = Variable.objects.create(
        collection=collection, name="NDVI", slug="band_1", source_unit=_unit(), unit=_unit()
    )
    return catalog, collection, config, variable


def _grib_setup():
    """Forecast GRIB catalog: flat path with GR-- prefix, time from content."""
    catalog = Catalog.objects.create(
        organisation=make_organisation(), name="Models", slug="models", file_format="grib2"
    )
    collection = Collection.objects.create(catalog=catalog, name="Surface", slug="surface")
    config = PushFeed.objects.create(
        catalog=catalog,
        name="Surface uploads",
        is_forecast=True,
        valid_time_format="CONTENT",
    )
    variable = Variable.objects.create(
        collection=collection, name="2m temperature", slug="2t", source_unit=_unit(), unit=_unit()
    )
    return catalog, collection, config, variable


def _mock_incoming_bucket():
    bucket = MagicMock()
    bucket.save.side_effect = lambda path, content: path
    return bucket


class UploadPageRenderTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("admin_up", "u@p.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def test_file_input_accepts_multiple(self):
        _, _, config, _ = _geotiff_setup()
        response = self.client.get(PAGE_URL.format(config.pk))
        self.assertContains(response, "multiple")

    def test_geotiff_page_has_file_queue_container(self):
        _, _, config, _ = _geotiff_setup()
        response = self.client.get(PAGE_URL.format(config.pk))
        self.assertContains(response, 'id="file-queue"')

    def test_page_renders_with_variable_dropdown_and_file_picker(self):
        _, _, config, variable = _geotiff_setup()
        response = self.client.get(PAGE_URL.format(config.pk))
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "NDVI")
        self.assertContains(response, 'type="file"')
        # datetime-local inputs are JS-generated for GeoTIFF rows
        self.assertContains(response, "datetime-local")

    def test_time_label_is_observation_date_for_non_forecast(self):
        _, _, config, _ = _geotiff_setup()
        response = self.client.get(PAGE_URL.format(config.pk))
        # TIME_LABEL is injected as a JS constant and used as placeholder on row time inputs
        self.assertContains(response, "Observation date")

    def test_time_label_is_model_run_time_for_forecast(self):
        _, _, config, _ = _grib_setup()
        response = self.client.get(PAGE_URL.format(config.pk))
        self.assertContains(response, "Model run time")

    def test_only_a_time_that_is_used_is_asked(self):
        """A GRIB says its own valid time: one typed for a feed that is no forecast would go nowhere."""
        _, _, config, _ = _grib_setup()
        self.assertContains(self.client.get(PAGE_URL.format(config.pk)), 'id="shared-time-input"')

        type(config).objects.filter(pk=config.pk).update(is_forecast=False)
        self.assertNotContains(self.client.get(PAGE_URL.format(config.pk)), 'id="shared-time-input"')

    def test_unknown_config_returns_404(self):
        self.assertEqual(self.client.get(PAGE_URL.format(99999)).status_code, 404)

    # ------------------------------------------------------------------
    # Cycle 1: progress log structure
    # ------------------------------------------------------------------

    def test_page_has_progress_log_container(self):
        _, _, config, _ = _geotiff_setup()
        response = self.client.get(PAGE_URL.format(config.pk))
        self.assertContains(response, 'id="progress-log"')

    def test_page_exposes_sse_url_to_js(self):
        _, _, config, _ = _geotiff_setup()
        response = self.client.get(PAGE_URL.format(config.pk))
        self.assertContains(response, "SSE_URL")
        self.assertContains(response, "/admin/api/ingestion/events/")

    def test_page_polls_upload_session_status_url(self):
        _, _, config, _ = _geotiff_setup()
        response = self.client.get(PAGE_URL.format(config.pk))
        self.assertContains(response, "upload-sessions")
        self.assertContains(response, "upload_session_id")
        self.assertNotContains(response, "data_arrival_id")

    def test_the_files_and_their_errors_are_not_hidden_with_the_form(self):
        """What is hidden once a batch is sent must not hold how its files fared (#1075)."""
        _, _, config, _ = _geotiff_setup()
        html = self.client.get(PAGE_URL.format(config.pk)).content.decode()
        setup = html[html.index('<div class="mup-setup">') : html.index('<div id="file-queue">')]
        self.assertEqual(setup.count("<div"), setup.count("</div>"))
        self.assertNotIn("form.style.display", html)

    def test_upload_form_has_id_for_js_targeting(self):
        _, _, config, _ = _geotiff_setup()
        response = self.client.get(PAGE_URL.format(config.pk))
        self.assertContains(response, 'id="upload-form"')


@patch("georiva.core.storage.StorageManager.incoming", new_callable=PropertyMock)
class UploadDestinationTests(TestCase):
    """The page says where the file goes, and refuses a place it can never reach.

    The progress bar reaches 100% whatever answers the PUT, so the only way to learn the
    endpoint was wrong used to be digging through logs.
    """

    def setUp(self):
        self.user = User.objects.create_superuser("admin_dest", "d@p.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)
        _, _, self.config, _ = _geotiff_setup()

    def _page(self, mock_incoming, is_s3=True, **extra):
        mock_incoming.return_value = MagicMock(is_s3=is_s3)
        return self.client.get(PAGE_URL.format(self.config.pk), **extra)

    @override_settings(MINIO_PUBLIC_ENDPOINT="s3.kmsa.example.org", MINIO_PUBLIC_ENDPOINT_USE_SSL=False)
    def test_the_page_names_where_the_files_go(self, mock_incoming):
        response = self._page(mock_incoming)

        self.assertContains(response, 'id="upload-destination"')
        self.assertContains(response, "http://s3.kmsa.example.org")
        self.assertNotContains(response, 'id="upload-endpoint-blocked"')
        self.assertNotContains(response, 'id="upload-endpoint-advisory"')
        self.assertNotContains(response, 'id="submit-btn" class="button bicolor button--icon" disabled')

    def test_the_site_itself_as_the_endpoint_disables_the_upload(self, mock_incoming):
        with override_settings(MINIO_PUBLIC_ENDPOINT=org_host(), MINIO_PUBLIC_ENDPOINT_USE_SSL=False):
            response = self._page(mock_incoming)

        self.assertContains(response, 'id="upload-endpoint-blocked"')
        self.assertContains(response, 'id="submit-btn" class="button bicolor button--icon" disabled')
        self.assertContains(response, "const UPLOAD_BLOCKED = true")
        self.assertNotContains(response, 'id="upload-destination"')

    @override_settings(MINIO_PUBLIC_ENDPOINT="s3.kmsa.example.org", MINIO_PUBLIC_ENDPOINT_USE_SSL=False)
    def test_an_https_page_with_an_http_endpoint_disables_the_upload(self, mock_incoming):
        response = self._page(mock_incoming, secure=True)

        self.assertContains(response, 'id="upload-endpoint-blocked"')
        self.assertContains(response, "MINIO_PUBLIC_ENDPOINT_USE_SSL=true")
        self.assertContains(response, "const UPLOAD_BLOCKED = true")

    @override_settings(MINIO_PUBLIC_ENDPOINT="storage.kmsa.example.org", MINIO_PUBLIC_ENDPOINT_USE_SSL=False)
    def test_a_name_without_s3_warns_and_leaves_the_upload_usable(self, mock_incoming):
        response = self._page(mock_incoming)

        self.assertContains(response, 'id="upload-endpoint-advisory"')
        self.assertContains(response, "const UPLOAD_BLOCKED = false")
        self.assertContains(response, 'id="upload-destination"')

    @override_settings(MINIO_PUBLIC_ENDPOINT="kmsa.example.org", MINIO_PUBLIC_ENDPOINT_USE_SSL=False)
    def test_local_storage_has_no_endpoint_to_describe(self, mock_incoming):
        """Files are posted to the app there, so the setting is not in play."""
        response = self._page(mock_incoming, is_s3=False)

        self.assertNotContains(response, 'id="upload-destination"')
        self.assertNotContains(response, 'id="upload-endpoint-blocked"')
        self.assertNotContains(response, 'id="upload-endpoint-advisory"')
        self.assertContains(response, "const UPLOAD_BLOCKED = false")

    @override_settings(MINIO_PUBLIC_ENDPOINT="s3.kmsa.example.org", MINIO_PUBLIC_ENDPOINT_USE_SSL=False)
    def test_a_failed_upload_names_the_status_and_the_host(self, mock_incoming):
        """The script turns the PUT's outcome into the reason shown on the row."""
        response = self._page(mock_incoming)

        self.assertContains(response, "new URL(url).host")
        self.assertContains(response, "'HTTP ' + xhr.status")
        self.assertContains(response, "batch.failedToSend(files[i].name, reason)")


class ExtractTimesTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("admin_ex", "e@x.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def test_prefill_from_filename_stem(self):
        _, _, config, _ = _geotiff_setup()
        response = self.client.post(EXTRACT_URL.format(config.pk), {"filename": "20250115.tif"})
        data = response.json()
        self.assertEqual(data["prefill"], "2025-01-15T00:00")
        self.assertIsNotNone(data["valid_time"])

    def test_prefill_reference_time_from_gr_prefix_for_forecast(self):
        _, _, config, _ = _grib_setup()
        response = self.client.post(
            EXTRACT_URL.format(config.pk),
            {"filename": "GR--20250115T0600--gfs.grib2"},
        )
        data = response.json()
        self.assertEqual(data["prefill"], "2025-01-15T06:00")

    def test_no_prefill_for_unparseable_filename(self):
        _, _, config, _ = _geotiff_setup()
        response = self.client.post(EXTRACT_URL.format(config.pk), {"filename": "random.tif"})
        self.assertIsNone(response.json()["prefill"])

    def test_get_not_allowed(self):
        _, _, config, _ = _geotiff_setup()
        self.assertEqual(self.client.get(EXTRACT_URL.format(config.pk)).status_code, 405)


@patch("georiva.ingestion.tasks.process_incoming_file")
@patch("georiva.core.storage.StorageManager.incoming", new_callable=PropertyMock)
class UploadSubmitTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("admin_su", "s@u.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def test_geotiff_submit_creates_upload_session_and_delivery(self, mock_incoming, mock_task):
        bucket = _mock_incoming_bucket()
        mock_incoming.return_value = bucket
        catalog, collection, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk],
                "times": [""],
                "files": [SimpleUploadedFile("20250115.tif", b"tiff-bytes")],
            },
        )

        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertIn("upload_session_id", data)
        self.assertIn("files", data)
        self.assertNotIn("data_arrival_id", data)

        session = UploadSession.objects.get(pk=data["upload_session_id"])
        self.assertEqual(session.push_feed, config)
        self.assertEqual(session.status, "completed")

        uf = Delivery.objects.get(pk=data["files"][0]["id"])
        self.assertEqual(uf.status, "accepted")
        self.assertEqual(uf.session, session)
        self.assertEqual(uf.file_path, "test-org/imagery/ndvi/band_1/2025/01/15/20250115.tif")

    def test_submit_no_data_arrival_created(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()

        self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk],
                "times": [""],
                "files": [SimpleUploadedFile("20250115.tif", b"tiff-bytes")],
            },
        )

        self.assertEqual(UploadSession.objects.count(), 1)

    def test_file_ingestion_registered_without_data_arrival(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()

        self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk],
                "times": [""],
                "files": [SimpleUploadedFile("20250115.tif", b"tiff-bytes")],
            },
        )

        fi = FileIngestion.objects.get(file_path="test-org/imagery/ndvi/band_1/2025/01/15/20250115.tif")
        self.assertEqual(fi.bucket, "incoming")

    def test_geotiff_date_from_form_when_filename_unparseable(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk],
                "times": ["2025-03-02T00:00"],
                "files": [SimpleUploadedFile("scene.tif", b"tiff-bytes")],
            },
        )

        self.assertEqual(response.status_code, 200)
        uf = Delivery.objects.get(pk=response.json()["files"][0]["id"])
        self.assertEqual(uf.file_path, "test-org/imagery/ndvi/band_1/2025/03/02/VT--20250302T0000--scene.tif")

    def test_grib_forecast_path_gets_gr_prefix(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _grib_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "times": ["2025-01-15T06:00"],
                "files": [SimpleUploadedFile("gfs.grib2", b"grib-bytes")],
            },
        )

        self.assertEqual(response.status_code, 200)
        uf = Delivery.objects.get(pk=response.json()["files"][0]["id"])
        self.assertEqual(uf.file_path, "test-org/models/GR--20250115T0600--gfs.grib2")

        mock_task.delay.assert_called_once()
        self.assertEqual(mock_task.delay.call_args[1]["reference_time"], "2025-01-15T06:00:00+00:00")

    def test_grib_forecast_gr_prefix_in_filename_wins_over_form(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _grib_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "times": ["2025-06-01T00:00"],
                "files": [SimpleUploadedFile("GR--20250115T0600--gfs.grib2", b"grib-bytes")],
            },
        )

        uf = Delivery.objects.get(pk=response.json()["files"][0]["id"])
        self.assertEqual(uf.file_path, "test-org/models/GR--20250115T0600--gfs.grib2")

    def test_forecast_without_time_returns_400(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _grib_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "times": [""],
                "files": [SimpleUploadedFile("gfs.grib2", b"grib-bytes")],
            },
        )

        self.assertEqual(response.status_code, 400)
        self.assertIn("Model run time", response.json()["error"])
        self.assertEqual(UploadSession.objects.count(), 0)
        mock_task.delay.assert_not_called()

    def test_missing_file_returns_400(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()
        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk],
                "times": ["2025-01-15T00:00"],
            },
        )
        self.assertEqual(response.status_code, 400)

    def test_variable_from_other_feed_rejected(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, _ = _geotiff_setup()
        _, _, _, other_variable = _grib_setup()
        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [other_variable.pk],
                "times": ["2025-01-15T00:00"],
                "files": [SimpleUploadedFile("20250115.tif", b"tiff-bytes")],
            },
        )
        self.assertEqual(response.status_code, 400)

    def test_reupload_resets_spent_file_ingestion(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()

        # A previous run exhausted its retries.
        spent, _ = FileIngestion.register(
            bucket="incoming",
            file_path="test-org/imagery/ndvi/band_1/2025/01/15/20250115.tif",
        )
        FileIngestion.objects.filter(pk=spent.pk).update(
            status=FileIngestion.Status.FAILED,
            retry_count=FileIngestion.MAX_RETRIES,
            error="old failure",
        )

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk],
                "times": [""],
                "files": [SimpleUploadedFile("20250115.tif", b"tiff-bytes")],
            },
        )

        self.assertEqual(response.status_code, 200)
        spent.refresh_from_db()
        self.assertEqual(spent.status, FileIngestion.Status.PENDING)
        self.assertEqual(spent.retry_count, 0)
        self.assertEqual(spent.error, "")
        mock_task.delay.assert_called_once()

    def test_minio_failure_leaves_no_delivery_and_fails_the_session(self, mock_incoming, mock_task):
        bucket = MagicMock()
        bucket.save.side_effect = RuntimeError("minio down")
        mock_incoming.return_value = bucket
        _, _, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk],
                "times": [""],
                "files": [SimpleUploadedFile("20250115.tif", b"tiff-bytes")],
            },
        )

        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertIn("upload_session_id", data)
        self.assertEqual(data["files"][0]["status"], "failed")
        session = UploadSession.objects.get(pk=data["upload_session_id"])
        self.assertEqual(session.status, "failed")
        self.assertFalse(Delivery.objects.exists())
        mock_task.delay.assert_not_called()

    def test_submit_response_includes_job_id_in_files(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk],
                "times": [""],
                "files": [SimpleUploadedFile("20250115.tif", b"tiff-bytes")],
            },
        )

        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertIsNotNone(data["files"][0]["job_id"])

    def test_file_ingestion_job_exists_before_task_is_enqueued(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk],
                "times": [""],
                "files": [SimpleUploadedFile("20250115.tif", b"tiff-bytes")],
            },
        )

        self.assertEqual(response.status_code, 200)
        job_id = response.json()["files"][0]["job_id"]
        self.assertTrue(FileIngestionJob.objects.filter(pk=job_id).exists())


# =============================================================================
# Multi-file batch upload
# =============================================================================


@patch("georiva.ingestion.tasks.process_incoming_file")
@patch("georiva.core.storage.StorageManager.incoming", new_callable=PropertyMock)
class UploadSubmitMultiFileTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("admin_mf", "mf@test.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def test_two_geotiff_files_create_one_session_two_deliveries(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk, variable.pk],
                "times": ["", ""],
                "files": [
                    SimpleUploadedFile("20250115.tif", b"bytes-1"),
                    SimpleUploadedFile("20250116.tif", b"bytes-2"),
                ],
            },
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(UploadSession.objects.count(), 1)
        self.assertEqual(Delivery.objects.count(), 2)
        data = response.json()
        self.assertEqual(len(data["files"]), 2)

    def test_two_files_make_one_session_with_two_accepted_deliveries_each_on_its_own_chain(
        self, mock_incoming, mock_task
    ):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk, variable.pk],
                "times": ["", ""],
                "files": [
                    SimpleUploadedFile("20250115.tif", b"a"),
                    SimpleUploadedFile("20250116.tif", b"b"),
                ],
            },
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(UploadSession.objects.count(), 1)
        deliveries = list(Delivery.objects.all())
        self.assertEqual(len(deliveries), 2)
        self.assertEqual({d.status for d in deliveries}, {"accepted"})
        self.assertEqual({d.sent_by for d in deliveries}, {self.user})
        self.assertEqual(len({d.correlation_id for d in deliveries}), 2)
        for d in deliveries:
            self.assertEqual(DeliveryReceived.objects.get(delivery=d).correlation_id, d.correlation_id)

        page = self.client.get(DELIVERIES_URL.format(config.pk))
        for d in deliveries:
            self.assertContains(page, d.original_filename)
            self.assertContains(page, d.timeline_url())

    def test_session_stays_active_until_the_whole_batch_has_been_stored(self, mock_incoming, mock_task):
        bucket = _mock_incoming_bucket()
        original = bucket.save.side_effect
        seen = []

        def save(path, upload):
            seen.append(UploadSession.objects.get().status)
            return original(path, upload) if callable(original) else path

        bucket.save.side_effect = save
        mock_incoming.return_value = bucket
        _, _, config, variable = _geotiff_setup()

        self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk, variable.pk],
                "times": ["", ""],
                "files": [SimpleUploadedFile("20250115.tif", b"a"), SimpleUploadedFile("20250116.tif", b"b")],
            },
        )

        self.assertEqual(seen, ["active", "active"])
        self.assertEqual(UploadSession.objects.get().status, "completed")

    def test_two_grib_files_create_one_session_two_deliveries(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, _ = _grib_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "times": ["2025-01-15T06:00", "2025-01-16T06:00"],
                "files": [
                    SimpleUploadedFile("GR--20250115T0600--gfs.grib2", b"bytes-1"),
                    SimpleUploadedFile("GR--20250116T0600--gfs.grib2", b"bytes-2"),
                ],
            },
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(UploadSession.objects.count(), 1)
        self.assertEqual(Delivery.objects.count(), 2)

    def test_first_file_minio_failure_does_not_block_second(self, mock_incoming, mock_task):
        bucket = MagicMock()
        call_count = [0]

        def side_effect(path, content):
            call_count[0] += 1
            if call_count[0] == 1:
                raise RuntimeError("minio blip")
            return path

        bucket.save.side_effect = side_effect
        mock_incoming.return_value = bucket
        _, _, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk, variable.pk],
                "times": ["", ""],
                "files": [
                    SimpleUploadedFile("20250115.tif", b"bytes-1"),
                    SimpleUploadedFile("20250116.tif", b"bytes-2"),
                ],
            },
        )

        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["files"][0]["status"], "failed")
        self.assertEqual(data["files"][1]["status"], "accepted")
        self.assertEqual(Delivery.objects.filter(status="accepted").count(), 1)
        self.assertEqual(Delivery.objects.count(), 1)

    def test_session_completes_when_all_files_stored(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk, variable.pk],
                "times": ["", ""],
                "files": [
                    SimpleUploadedFile("20250115.tif", b"bytes-1"),
                    SimpleUploadedFile("20250116.tif", b"bytes-2"),
                ],
            },
        )

        session = UploadSession.objects.get(pk=response.json()["upload_session_id"])
        self.assertEqual(session.status, "completed")

    def test_session_completes_even_when_one_file_fails(self, mock_incoming, mock_task):
        bucket = MagicMock()
        bucket.save.side_effect = [RuntimeError("fail"), "test-org/imagery/ndvi/band_1/2025/01/16/20250116.tif"]
        mock_incoming.return_value = bucket
        _, _, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk, variable.pk],
                "times": ["", ""],
                "files": [
                    SimpleUploadedFile("20250115.tif", b"bytes-1"),
                    SimpleUploadedFile("20250116.tif", b"bytes-2"),
                ],
            },
        )

        session = UploadSession.objects.get(pk=response.json()["upload_session_id"])
        self.assertEqual(session.status, "completed")

    def test_each_stored_file_gets_its_own_ingestion_job(self, mock_incoming, mock_task):
        mock_incoming.return_value = _mock_incoming_bucket()
        _, _, config, variable = _geotiff_setup()

        response = self.client.post(
            SUBMIT_URL.format(config.pk),
            {
                "variable_ids": [variable.pk, variable.pk],
                "times": ["", ""],
                "files": [
                    SimpleUploadedFile("20250115.tif", b"bytes-1"),
                    SimpleUploadedFile("20250116.tif", b"bytes-2"),
                ],
            },
        )

        self.assertEqual(mock_task.delay.call_count, 2)
        data = response.json()
        self.assertIsNotNone(data["files"][0]["job_id"])
        self.assertIsNotNone(data["files"][1]["job_id"])
        self.assertNotEqual(data["files"][0]["job_id"], data["files"][1]["job_id"])


@patch("georiva.ingestion.quarantine.storage")
@patch("georiva.ingestion.consumer.process_incoming_file")
class DirectDropTimeValidationTests(TestCase):
    """A machine delivery with an unextractable required time is quarantined, with its reason."""

    def _event(self, key):
        return {
            "s3": {
                "bucket": {"name": INCOMING_BUCKET_NAME},
                "object": {"key": key},
            },
            "userIdentity": {"principalId": "AKSENDER"},
        }

    def _sender(self, config):
        from georiva.ingestion.models import PushSender

        PushSender.objects.create(push_feed=config, label="sender", access_key="AKSENDER")

    def test_unparseable_geotiff_drop_is_quarantined(self, mock_task, mock_storage):
        from georiva.ingestion.consumer import _handle_event
        from georiva.ingestion.models import Delivery

        self._sender(_geotiff_setup()[2])

        _handle_event(self._event("test-org/imagery/random_name.tif"))

        delivery = Delivery.objects.get(file_path="test-org/imagery/random_name.tif")
        self.assertEqual(delivery.status, Delivery.Status.REJECTED)
        self.assertIn("Could not extract a valid time", delivery.reason)
        self.assertIn("YYYYMMDD", delivery.reason)
        self.assertFalse(FileIngestion.objects.exists())
        mock_storage.move_between.assert_called_once()
        mock_task.delay.assert_not_called()

    def test_parseable_geotiff_drop_is_enqueued(self, mock_task, mock_storage):
        from georiva.ingestion.consumer import _handle_event

        self._sender(_geotiff_setup()[2])

        _handle_event(self._event("test-org/imagery/20250115.tif"))

        fi = FileIngestion.objects.get(file_path="test-org/imagery/20250115.tif")
        self.assertEqual(fi.status, FileIngestion.Status.PENDING)
        mock_task.delay.assert_called_once()

    def test_grib_drop_not_subject_to_filename_check(self, mock_task, mock_storage):
        from georiva.ingestion.consumer import _handle_event

        self._sender(_grib_setup()[2])

        _handle_event(self._event("test-org/models/any_name.grib2"))

        fi = FileIngestion.objects.get(file_path="test-org/models/any_name.grib2")
        self.assertEqual(fi.status, FileIngestion.Status.PENDING)
        mock_task.delay.assert_called_once()

    def test_consumer_applies_time_check_uniformly(self, mock_task, mock_storage):
        """Consumer checks time extractability for all drops — no bypass."""
        from georiva.ingestion.consumer import _handle_event

        self._sender(_geotiff_setup()[2])

        _handle_event(self._event("test-org/imagery/operator_named.tif"))

        mock_storage.move_between.assert_called_once()
        mock_task.delay.assert_not_called()


# =============================================================================
# process_incoming_file task — job_id wiring
# =============================================================================


@patch("task_ferry.handler.JobHandler.run")
class ProcessIncomingFileJobIdTests(TestCase):
    def _make_job(self, file_path="chirps/rainfall/2024/01/15/file.tif", bucket="incoming"):
        from django.contrib.contenttypes.models import ContentType

        ct = ContentType.objects.get_for_model(FileIngestionJob, for_concrete_model=False)
        return FileIngestionJob.objects.create(
            user=None,
            content_type=ct,
            file_path=file_path,
            bucket=bucket,
        )

    def test_task_reuses_existing_job_when_job_id_provided(self, mock_run):
        from georiva.ingestion.tasks import process_incoming_file

        job = self._make_job()

        process_incoming_file.run(
            file_path=job.file_path,
            origin_bucket=job.bucket,
            job_id=job.pk,
        )

        self.assertEqual(FileIngestionJob.objects.count(), 1)
        mock_run.assert_called_once_with(job)

    def test_task_creates_new_job_when_no_job_id(self, mock_run):
        from georiva.ingestion.tasks import process_incoming_file

        process_incoming_file.run(
            file_path="chirps/rainfall/2024/01/15/file.tif",
            origin_bucket="incoming",
        )

        self.assertEqual(FileIngestionJob.objects.count(), 1)


UPLOAD_SESSION_STATUS_URL = "/api/upload-sessions/{}/status/"


class UploadSessionStatusEndpointTests(TestCase):
    """The polling endpoint an upload page watches — scoped like everything else.

    A session belongs to its catalog's organisation, so the answer depends on the
    host asked, and these dial the one that owns the fixtures.
    """

    def setUp(self):
        dial_org(self.client)

    def _make_session(self, status=UploadSession.Status.ACTIVE):
        catalog = Catalog.objects.create(organisation=make_organisation(), name="S", slug="s", file_format="geotiff")
        session = UploadSession.objects.create(
            push_feed=PushFeed.objects.create(catalog=catalog, name="S", valid_time_format="YYYYMMDD")
        )
        if status != UploadSession.Status.ACTIVE:
            from django.utils import timezone

            session.status = status
            session.completed_at = timezone.now()
            session.save()
        return session

    def test_known_session_returns_id_status_and_files(self):
        session = self._make_session()
        uf = Delivery.receive(
            push_feed=session.push_feed, filename="rain.tif", file_path="imagery/rain.tif", session=session
        )
        uf.mark_accepted(file_path="imagery/rain.tif")
        session.refresh_from_db()
        session.status = UploadSession.Status.ACTIVE
        session.save(update_fields=["status"])

        response = self.client.get(UPLOAD_SESSION_STATUS_URL.format(session.pk))

        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["id"], session.pk)
        self.assertEqual(data["status"], UploadSession.Status.ACTIVE)
        self.assertEqual(len(data["files"]), 1)
        self.assertEqual(data["files"][0]["id"], uf.pk)
        self.assertEqual(data["files"][0]["status"], Delivery.Status.ACCEPTED)

    def test_unknown_session_returns_404(self):
        response = self.client.get(UPLOAD_SESSION_STATUS_URL.format(99999))
        self.assertEqual(response.status_code, 404)

    def test_completed_session_status(self):
        session = self._make_session(status=UploadSession.Status.COMPLETED)
        response = self.client.get(UPLOAD_SESSION_STATUS_URL.format(session.pk))
        self.assertEqual(response.json()["status"], UploadSession.Status.COMPLETED)

    def test_failed_session_status(self):
        session = self._make_session(status=UploadSession.Status.FAILED)
        response = self.client.get(UPLOAD_SESSION_STATUS_URL.format(session.pk))
        self.assertEqual(response.json()["status"], UploadSession.Status.FAILED)


class UploadSessionOutcomeTests(TestCase):
    """The poll says how each file ended, so the page misses nothing it was not listening for (#1075)."""

    KEY = "test-org/imagery/a.tif"

    def setUp(self):
        dial_org(self.client)
        self.user = User.objects.create_superuser("admin_out", "o@p.com", "pw")
        self.client.force_login(self.user)
        _, _, feed, _ = _geotiff_setup()
        self.session = UploadSession.objects.create(push_feed=feed, user=self.user)
        self.delivery = Delivery.receive(
            push_feed=feed, filename="a.tif", file_path=self.KEY, session=self.session, sent_by=self.user
        )

    def _file(self):
        return self.client.get(UPLOAD_SESSION_STATUS_URL.format(self.session.pk)).json()["files"][0]

    def _ingestion(self, status, **fields):
        return FileIngestion.objects.create(bucket="incoming", file_path=self.KEY, status=status, **fields)

    def _job(self, state):
        from django.contrib.contenttypes.models import ContentType

        ct = ContentType.objects.get_for_model(FileIngestionJob, for_concrete_model=False)
        return FileIngestionJob.objects.create(content_type=ct, file_path=self.KEY, bucket="incoming", state=state)

    def test_a_file_being_ingested_is_pending(self):
        self.delivery.mark_accepted()
        self._ingestion("processing")
        self._job("started")

        self.assertEqual(self._file()["outcome"], "pending")

    def test_a_file_that_was_ingested_says_so(self):
        self.delivery.mark_accepted()
        self._ingestion("completed")

        self.assertEqual(self._file()["outcome"], "ingested")

    def test_a_file_whose_ingestion_failed_says_why(self):
        self.delivery.mark_accepted()
        self._ingestion("failed", error="band missing")

        file = self._file()

        self.assertEqual((file["outcome"], file["error"]), ("ingestion_failed", "band missing"))

    def test_a_rejected_file_says_why(self):
        self.delivery.mark_rejected("no valid time")

        file = self._file()

        self.assertEqual((file["outcome"], file["error"]), ("rejected", "no valid time"))

    def test_a_file_whose_job_was_cancelled_before_it_started_has_ended(self):
        self.delivery.mark_accepted()
        self._ingestion("pending")
        self._job("cancelled")

        self.assertEqual(self._file()["outcome"], "ingestion_failed")

    def test_a_file_cancelled_while_it_is_being_ingested_has_not_ended_yet(self):
        """It may still complete, when its data was written before the cancel was noticed."""
        self.delivery.mark_accepted()
        self._ingestion("processing")
        self._job("cancelled")

        self.assertEqual(self._file()["outcome"], "pending")

    def test_a_job_that_skipped_a_locked_file_does_not_mean_it_was_ingested(self):
        self.delivery.mark_accepted()
        self._ingestion("processing")
        self._job("finished")

        self.assertEqual(self._file()["outcome"], "pending")

    def test_an_upload_not_yet_completed_is_pending_whatever_its_key_did_before(self):
        self.delivery.awaits_completion = True
        self.delivery.save()
        self.delivery.mark_accepted()
        self._ingestion("completed")

        self.assertEqual(self._file()["outcome"], "pending")

    def test_the_reason_is_for_those_who_may_upload(self):
        self.delivery.mark_accepted()
        self._ingestion("failed", error="/srv/secret: band missing")
        self.client.logout()

        file = self._file()

        self.assertEqual((file["outcome"], file["error"]), ("ingestion_failed", ""))
