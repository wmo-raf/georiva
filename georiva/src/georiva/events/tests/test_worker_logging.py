"""Celery workers' log lines carry the Correlation (ADR 0030, ADR 0055 §8, #841).

Every worker and beat configure logging through ``app.log.setup_logging_subsystem``
as they start. These tests run that same call and log from Celery's own task and
worker loggers, so what they read is what ``just logs processing`` prints.
"""

import io
import json
import logging
import logging.config
import os
from unittest import mock

from celery.utils.log import get_task_logger
from django.conf import settings
from django.test import SimpleTestCase, override_settings

from georiva.config.celery import app
from georiva.events.context import new_context, use_context

CELERY_LOGGERS = ("celery.app.trace", "celery.worker.strategy", "celery.task")


@app.task(name="georiva.events.tests.log_probe")
def log_probe():
    """A task that logs, as a task body does."""
    logging.getLogger("georiva.some.module").info("inside the task")


class WorkerLoggingTests(SimpleTestCase):
    def setUp(self):
        self._mp_env = {k: v for k, v in os.environ.items() if k.startswith("_MP_FORK_")}
        self.addCleanup(self._restore)

    def _restore(self):
        app.log.already_setup = False
        for key in [k for k in os.environ if k.startswith("_MP_FORK_")]:
            del os.environ[key]
        os.environ.update(self._mp_env)
        logging.config.dictConfig(settings.LOGGING)

    def _start_worker_logging(self):
        """Configure logging the way a worker starting with ``-l INFO`` does; return its output."""
        stream = io.StringIO()
        app.log.already_setup = False
        with mock.patch("sys.stderr", stream):
            app.log.setup_logging_subsystem(loglevel="INFO")
        return stream

    def test_celery_task_and_worker_lines_carry_the_correlation(self):
        stream = self._start_worker_logging()
        with use_context(new_context(actor="celery")) as context:
            for name in CELERY_LOGGERS:
                logging.getLogger(name).info("from %s", name)
            get_task_logger("georiva.some.task").info("from a task logger")
        lines = stream.getvalue().splitlines()
        self.assertEqual(len(lines), len(CELERY_LOGGERS) + 1, lines)
        for line in lines:
            with self.subTest(line=line):
                self.assertIn(f"[cid={context.correlation_id}]", line)

    def test_outside_a_context_a_line_carries_a_dash(self):
        stream = self._start_worker_logging()
        logging.getLogger("celery.worker.consumer").info("connected")
        self.assertIn("[cid=-]", stream.getvalue())

    def test_the_worker_log_level_still_applies(self):
        stream = self._start_worker_logging()
        logging.getLogger("celery.app.trace").debug("too quiet")
        self.assertEqual(stream.getvalue(), "")

    def test_json_format_carries_the_correlation_as_a_field(self):
        json_logging = {
            **settings.LOGGING,
            "handlers": {"console": {**settings.LOGGING["handlers"]["console"], "formatter": "json"}},
        }
        with override_settings(LOGGING=json_logging):
            stream = self._start_worker_logging()
            with use_context(new_context(actor="celery")) as context:
                logging.getLogger("celery.app.trace").info("Task succeeded")
        payload = json.loads(stream.getvalue().splitlines()[-1])
        self.assertEqual(payload["correlation_id"], str(context.correlation_id))
        self.assertEqual(payload["logger"], "celery.app.trace")

    def test_a_line_logged_inside_a_task_names_the_task_and_its_id(self):
        """What Celery's own task format said, ``task_name[task_id]``, beside the cid."""
        stream = self._start_worker_logging()
        with use_context(new_context(actor="celery")) as context:
            log_probe.apply(task_id="7f3c-probe")
        line = next(line for line in stream.getvalue().splitlines() if "inside the task" in line)
        self.assertIn(f"[cid={context.correlation_id}]", line)
        self.assertIn("georiva.events.tests.log_probe[7f3c-probe]", line)

    def test_a_line_logged_outside_any_task_names_none(self):
        stream = self._start_worker_logging()
        logging.getLogger("celery.worker.consumer").info("connected")
        self.assertNotIn("[", stream.getvalue().split("[cid=-]", 1)[1])

    def test_json_names_the_task_and_its_id_as_fields(self):
        json_logging = {
            **settings.LOGGING,
            "handlers": {"console": {**settings.LOGGING["handlers"]["console"], "formatter": "json"}},
        }
        with override_settings(LOGGING=json_logging):
            stream = self._start_worker_logging()
            with use_context(new_context(actor="celery")):
                log_probe.apply(task_id="7f3c-probe")
            logging.getLogger("celery.worker.consumer").info("connected")
        payloads = [json.loads(line) for line in stream.getvalue().splitlines()]
        inside = next(payload for payload in payloads if payload["message"] == "inside the task")
        outside = payloads[-1]
        self.assertEqual(inside["task_name"], "georiva.events.tests.log_probe")
        self.assertEqual(inside["task_id"], "7f3c-probe")
        self.assertIsNone(outside["task_name"])
        self.assertIsNone(outside["task_id"])
