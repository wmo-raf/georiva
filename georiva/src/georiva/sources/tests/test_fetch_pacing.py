"""A source is asked at its own pace, and one that says it is asked too often is
waited on rather than given up on: CHIRPS's server answers a burst with 429s."""

from unittest.mock import MagicMock, patch

from django.test import TestCase, override_settings

from georiva.sources.fetch import FailureScope, FetchResult
from georiva.sources.loader import Loader
from georiva.sources.models import FetchRun

from .test_loader_fetchrun import _make_feed_and_collection, _mock_request, _success_fetch_result


def _rate_limited(req, retry_after=None):
    result = FetchResult(request=req, success=False, status="failed", error="HTTP 429 (Too Many Requests)")
    result.failure_scope = FailureScope.SOURCE
    result.retry_after = retry_after
    result.rate_limited = True
    return result


class PacingTests(TestCase):
    def setUp(self):
        self.feed, self.collection = _make_feed_and_collection()

    def _run(self, names, outcomes, *, interval=0.0):
        """Run over `names`, `_fetch_and_store` answering `outcomes` in turn; the
        waits the loader asked for are returned with the result."""
        waits = []
        loader = Loader(data_source=MagicMock(), collection=self.collection, data_feed=self.feed, sleep=waits.append)
        loader.data_source.name = "test"
        loader.data_source.request_interval = interval
        loader.data_source.generate_requests_for_collection.return_value = [_mock_request(n) for n in names]
        answers = iter(outcomes)
        with (
            patch.object(loader, "_already_exists", return_value=False),
            patch.object(loader, "_find_existing_catalog_path", return_value=None),
            patch.object(loader, "_fetch_and_store", side_effect=lambda req: next(answers)(req)),
            patch.object(loader, "_cleanup_temp"),
            patch.object(loader.fetch_strategy, "connect"),
            patch.object(loader.fetch_strategy, "disconnect"),
        ):
            result = loader.run(skip_existing=False)
        return result, waits

    def test_the_source_interval_is_waited_between_fetches(self):
        result, waits = self._run(["a", "b", "c"], [_success_fetch_result] * 3, interval=1.5)

        self.assertEqual(result.files_fetched, 3)
        self.assertEqual(waits, [1.5, 1.5])

    def test_no_interval_means_no_wait(self):
        _, waits = self._run(["a", "b"], [_success_fetch_result] * 2)

        self.assertEqual(waits, [])

    @override_settings(GEORIVA_FETCH_RATE_LIMIT_WAITS=3, GEORIVA_FETCH_RATE_LIMIT_MAX_WAIT_SECONDS=300)
    def test_a_rate_limited_file_is_waited_on_as_asked_and_fetched_again(self):
        result, waits = self._run(
            ["a", "b"],
            [_success_fetch_result, lambda r: _rate_limited(r, retry_after=30), _success_fetch_result],
        )

        self.assertEqual(waits, [30])
        self.assertEqual(result.files_fetched, 2)
        self.assertEqual(FetchRun.objects.get().status, "completed")

    @override_settings(GEORIVA_FETCH_RATE_LIMIT_DEFAULT_WAIT_SECONDS=60, GEORIVA_FETCH_RATE_LIMIT_MAX_WAIT_SECONDS=300)
    def test_without_retry_after_the_default_wait_is_used_and_a_long_one_is_capped(self):
        _, waits = self._run(
            ["a"],
            [_rate_limited, lambda r: _rate_limited(r, retry_after=3600), _success_fetch_result],
        )

        self.assertEqual(waits, [60, 300])

    @override_settings(GEORIVA_FETCH_RATE_LIMIT_WAITS=2)
    def test_a_source_that_keeps_refusing_stops_the_run(self):
        result, waits = self._run(["a", "b"], [_rate_limited] * 3)

        self.assertEqual(len(waits), 2)
        run = FetchRun.objects.get()
        self.assertEqual(run.status, "failed")
        self.assertIn("source unavailable", run.error_message)
        self.assertEqual(result.files_fetched, 0)
