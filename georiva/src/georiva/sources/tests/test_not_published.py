"""A file the upstream has not published yet is not a failure (ADR 0070).

A source answers `not_published` for a failed fetch it expected not to find yet:
the row is Not published yet, nothing is failed or retried, and the feed stays
healthy, saying what it waits on.
"""

from datetime import date
from unittest.mock import MagicMock, patch

from django.test import TestCase

from georiva.core.models import Catalog, Collection
from georiva.core.views.feed_history import GREY, _run_mark
from georiva.organisations.testing import make_organisation
from georiva.sources.fetch.base import FailureScope, FetchResult, NotPublished
from georiva.sources.health import Health
from georiva.sources.loader import Loader
from georiva.sources.models import DataFeed, FetchedFile, FetchRun

DUE = date(2026, 12, 25)


def _request(filename):
    req = MagicMock()
    req.filename = filename
    req.reference_time = None
    req.expected_size = None
    return req


def _not_found(req):
    return FetchResult(request=req).fail(f"HTTP 404 (Not Found): https://example.org/{req.filename}", FailureScope.FILE)


def _stored(req):
    return FetchResult(request=req, success=True, status="complete", bytes_transferred=2048)


class NotPublishedTests(TestCase):
    def setUp(self):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Rain", slug="rain", file_format="geotiff"
        )
        self.collection = Collection.objects.create(name="Monthly", slug="monthly", catalog=catalog)
        self.feed = DataFeed.objects.create(name="CHIRPS", catalog=catalog)

    def _run(self, results, *, answer=None, raises=None, answers=None):
        """Run the loader over one request per result; the source answers `answer`
        (or raises `raises`) when asked whether a failed file is not published yet."""
        requests = [r.request for r in results]
        loader = Loader(data_source=MagicMock(), collection=self.collection, data_feed=self.feed)
        source = loader.data_source
        source.name = "chirps"
        source.request_interval = 0
        source.generate_requests_for_collection.return_value = requests
        if raises or answers:
            source.not_published.side_effect = raises or answers
        else:
            source.not_published.return_value = answer
        by_request = {id(r.request): r for r in results}
        with (
            patch.object(loader, "_already_exists", return_value=False),
            patch.object(loader, "_find_existing_catalog_path", return_value=None),
            patch.object(loader, "_fetch_and_store", side_effect=lambda req: by_request[id(req)]),
            patch.object(loader, "_cleanup_temp"),
            patch.object(loader.fetch_strategy, "connect"),
            patch.object(loader.fetch_strategy, "disconnect"),
        ):
            result = loader.run(skip_existing=False)
        self.feed.refresh_from_db()
        return result, FetchRun.objects.get()

    def _health(self):
        return Health.from_rank(DataFeed.objects.with_health().get(pk=self.feed.pk).health_rank)

    def test_a_file_not_published_yet_is_neither_failed_nor_retried(self):
        result, run = self._run([_not_found(_request("chirps-v2.0.2026.11.tif.gz"))], answer=NotPublished(due_by=DUE))

        self.assertEqual(result.status, "empty")
        self.assertEqual((run.status, run.files_failed, run.files_not_published), ("completed", 0, 1))
        self.assertIsNone(run.retry_due_at)
        self.assertFalse(run.parked)
        row = run.fetched_files.get()
        self.assertEqual(row.status, FetchedFile.Status.NOT_PUBLISHED)
        self.assertEqual(row.skip_reason, "not published yet, due by 2026-12-25")

    def test_the_feed_stays_healthy_and_says_what_it_waits_on(self):
        self._run([_not_found(_request("chirps-v2.0.2026.11.tif.gz"))], answer=NotPublished(due_by=DUE))

        self.assertEqual(self._health(), Health.OK)
        self.assertEqual(self.feed.last_run_status, "empty")
        self.assertEqual(self.feed.last_run_message, "1 file not published yet, due by 2026-12-25")

    def test_the_message_counts_the_files_it_waits_on(self):
        self._run(
            [_not_found(_request(f"chirps-v2.0.2026.12.{p}.tif.gz")) for p in (1, 2, 3, 4)],
            answer=NotPublished(due_by=DUE),
        )

        self.assertEqual(self.feed.last_run_message, "4 files not published yet, due by 2026-12-25")

    def test_files_due_on_different_dates_give_the_span(self):
        files = [_not_found(_request("11.tif.gz")), _not_found(_request("12.tif.gz"))]
        self._run(files, answers=[NotPublished(due_by=DUE), NotPublished(due_by=date(2027, 1, 25))])

        self.assertEqual(self.feed.last_run_message, "2 files not published yet, due between 2026-12-25 and 2027-01-25")

    def test_with_no_due_date_the_message_only_counts(self):
        self._run([_not_found(_request("a.tif.gz"))], answer=NotPublished())

        self.assertEqual(self.feed.last_run_message, "1 file not published yet")

    def test_its_mark_is_grey_waiting_on_upstream(self):
        _, run = self._run([_not_found(_request("a.tif.gz"))], answer=NotPublished())

        mark = _run_mark(
            FetchRun.objects.values(
                "pk", "data_feed_id", "status", "started_at", "files_failed", "files_not_published", "files_fetched"
            ).get(pk=run.pk)
        )
        self.assertEqual(mark.colour, GREY)
        self.assertIn("Waiting on upstream", mark.label)

    def test_a_run_that_also_stored_files_is_a_success(self):
        result, run = self._run(
            [_stored(_request("10.tif.gz")), _not_found(_request("11.tif.gz"))], answer=NotPublished(due_by=DUE)
        )

        self.assertEqual(result.status, "success")
        self.assertEqual((run.files_fetched, run.files_failed, run.files_not_published), (1, 0, 1))
        self.assertEqual(self._health(), Health.OK)

    def test_a_failure_the_source_does_not_call_unpublished_stays_a_failure(self):
        result, run = self._run([_not_found(_request("a.tif.gz"))], answer=None)

        self.assertEqual(result.status, "failed")
        self.assertEqual((run.files_failed, run.files_not_published), (1, 0))
        self.assertIsNotNone(run.retry_due_at)
        self.assertEqual(self._health(), Health.RETRYING)

    def test_only_a_failure_about_the_file_can_be_unpublished(self):
        req = _request("a.tif.gz")
        timed_out = FetchResult(request=req).fail("Request timeout", FailureScope.TRANSIENT)

        _, run = self._run([timed_out], answer=NotPublished())

        self.assertEqual((run.files_failed, run.files_not_published), (1, 0))

    def test_a_hook_that_raises_leaves_the_failure_a_failure(self):
        _, run = self._run([_not_found(_request("a.tif.gz"))], raises=RuntimeError("bug in plugin"))

        self.assertEqual((run.files_failed, run.files_not_published), (1, 0))

    def test_a_hook_answering_anything_else_leaves_the_failure_a_failure(self):
        _, run = self._run([_not_found(_request("a.tif.gz"))], answer="not yet")

        self.assertEqual((run.files_failed, run.files_not_published), (1, 0))

    def test_a_source_that_does_not_override_the_hook_fails_as_before(self):
        from georiva.sources.source import BaseDataSource

        self.assertIsNone(BaseDataSource.not_published(MagicMock(), _request("a"), MagicMock()))
