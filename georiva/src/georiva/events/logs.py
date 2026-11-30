"""Put the chain's Correlation and Actor on every log line (ADR 0030).

The filter is attached to the *handler*, not to a logger: the processing and
derivation-invocation loggers do not propagate to the root, so a filter on the
root logger would miss exactly the noisiest part of the pipeline.

Plain text stays the default (a ``[cid=…]`` prefix); ``GEORIVA_LOG_FORMAT=json``
selects :class:`JsonFormatter`, which makes the id a queryable field. A line
logged inside a Celery task also names it, ``task_name[task_id]`` as Celery's
own task format did (``task_name`` and ``task_id`` fields in JSON), since a
worker's lines go through this handler rather than Celery's (ADR 0055 §8).
"""

import json
import logging

from celery._state import get_current_task

from .context import current_context

NO_CONTEXT = "-"


class EventContextFilter(logging.Filter):
    def filter(self, record):
        context = current_context()
        record.correlation_id = str(context.correlation_id) if context else NO_CONTEXT
        record.actor = context.actor if context else NO_CONTEXT
        task = get_current_task()
        task_id = getattr(task.request, "id", None) if task is not None else None
        record.task_name = task.name if task_id else None
        record.task_id = task_id
        # The text format's slot: ``name[id] `` inside a task, nothing outside one.
        record.task = f"{task.name}[{task_id}] " if task_id else ""
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record):
        payload = {
            "time": self.formatTime(record),
            "level": record.levelname,
            "logger": record.name,
            "function": record.funcName,
            "line": record.lineno,
            "message": record.getMessage(),
            "correlation_id": getattr(record, "correlation_id", NO_CONTEXT),
            "actor": getattr(record, "actor", NO_CONTEXT),
            "task_name": getattr(record, "task_name", None),
            "task_id": getattr(record, "task_id", None),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)
