"""How HTTPFetchStrategy copes with what real servers answer (#1076): a request to
wait, and a body sent compressed. Against a local server, so that what requests and
urllib3 do on their own is part of what is tested."""

import gzip
import shutil
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from django.test import SimpleTestCase

from georiva.sources.fetch import FailureScope, FileRequest, HTTPFetchStrategy

BODY = b"GRIB" + b"0123456789" * 600
GZIPPED = gzip.compress(BODY)


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.requests.append(self.headers)
        status, headers, body = self.server.answer(self)
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class HTTPServerTestCase(SimpleTestCase):
    # On the class, not the test: a failing subtest is pickled to the parent process.
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        cls.server.daemon_threads = True
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.addClassCleanup(cls.server.server_close)
        cls.addClassCleanup(cls.server.shutdown)

    def setUp(self):
        self.server.requests = []
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp)
        self.local_path = Path(tmp) / "file"

    def fetch(self, path="/f.grib", **config):
        with HTTPFetchStrategy({"backoff_factor": 0, "timeout": 5, **config}) as strategy:
            url = f"http://127.0.0.1:{self.server.server_port}{path}"
            return strategy.fetch(FileRequest(identifier="f", filename="f", params={"url": url}), self.local_path)


class ToldToWaitTests(HTTPServerTestCase):
    """How long to wait is the Loader's to decide, within its cap, so the hint comes back unslept."""

    def test_a_retry_after_is_handed_back_at_once_not_slept(self):
        for status, rate_limited in ((429, True), (503, False)):
            with self.subTest(status=status):
                self.server.requests.clear()
                self.server.answer = lambda _, status=status: (status, {"Retry-After": "2"}, b"")

                started = time.monotonic()
                result = self.fetch()

                self.assertLess(time.monotonic() - started, 1.5)
                self.assertEqual(len(self.server.requests), 1)
                self.assertEqual(result.retry_after, 2)
                self.assertEqual(result.rate_limited, rate_limited)
                self.assertEqual(result.failure_scope, FailureScope.SOURCE)

    def test_too_many_requests_without_a_hint_is_left_to_the_loader_too(self):
        self.server.answer = lambda _: (429, {}, b"")

        result = self.fetch()

        self.assertEqual(len(self.server.requests), 1)
        self.assertTrue(result.rate_limited)

    def test_a_server_error_with_no_hint_is_still_asked_again(self):
        for status in (500, 502, 503, 504):
            with self.subTest(status=status):
                self.server.requests.clear()
                self.server.answer = lambda _, status=status: (
                    (status, {}, b"") if len(self.server.requests) < 3 else (200, {}, BODY)
                )

                self.assertTrue(self.fetch().success)


class CompressedBodyTests(HTTPServerTestCase):
    def _gzip_if_asked(self, handler):
        if "gzip" in handler.headers.get("Accept-Encoding", ""):
            return 200, {"Content-Encoding": "gzip"}, GZIPPED
        return 200, {}, BODY

    def test_a_server_that_compresses_when_asked_is_not_asked(self):
        self.server.answer = self._gzip_if_asked

        result = self.fetch()

        self.assertTrue(result.success, result.error)
        self.assertEqual(self.local_path.read_bytes(), BODY)
        self.assertEqual(self.server.requests[0]["Accept-Encoding"], "identity")

    def test_a_source_may_still_ask_for_compression(self):
        self.server.answer = self._gzip_if_asked

        result = self.fetch(headers={"Accept-Encoding": "gzip"})

        self.assertTrue(result.success, result.error)
        self.assertEqual(self.local_path.read_bytes(), BODY)

    def test_a_body_compressed_unasked_is_stored_decoded(self):
        self.server.answer = lambda _: (200, {"Content-Encoding": "gzip"}, GZIPPED)

        result = self.fetch()

        self.assertTrue(result.success, result.error)
        self.assertEqual(self.local_path.read_bytes(), BODY)

    def test_a_gz_file_labelled_as_encoded_is_stored_as_the_gz_it_is(self):
        # Apache's `AddEncoding x-gzip .gz` labels the file itself this way.
        for label in ("gzip", "x-gzip"):
            with self.subTest(label=label):
                self.server.answer = lambda _, label=label: (200, {"Content-Encoding": label}, GZIPPED)

                result = self.fetch("/chirps.tif.gz?v=1")

                self.assertTrue(result.success, result.error)
                self.assertEqual(self.local_path.read_bytes(), GZIPPED)
