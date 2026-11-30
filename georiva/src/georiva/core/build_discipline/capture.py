"""The warnings and errors one build logged, kept for its attempt row (ADR 0055 §5).

A build is scoped by a ``ContextVar``, not by logger name: two builds running at
once — in two threads of one worker, say — log through the same loggers, and
each must keep only its own lines. A new thread starts with an empty context, so
whatever another thread logs never lands here; work a build hands to a thread
is kept only when submitted in the build's context
(``contextvars.copy_context().run``), as Forti's place reads are.

One handler does the keeping, on the root logger and on every ``georiva``
logger that does not propagate to it (``georiva.processing`` and its like log to
their own handler only). It is (re)installed each time a capture starts rather
than once at import, because a Celery worker's logging setup replaces handlers
as it starts. A record from any other logger that does not propagate is not
seen.
"""

import logging
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime

from .models import MAX_TEXT_LENGTH

_current: ContextVar["CapturedLines | None"] = ContextVar("build_captured_lines", default=None)


@dataclass
class CapturedLines:
    """The lines kept so far, and how many arrived past ``limit``."""

    limit: int
    lines: list[dict] = field(default_factory=list)
    dropped: int = 0

    def keep(self, record: logging.LogRecord) -> None:
        if len(self.lines) >= self.limit:
            self.dropped += 1
            return
        self.lines.append(
            {
                "at": datetime.fromtimestamp(record.created, UTC).isoformat(),
                "level": record.levelname,
                "logger": record.name,
                "message": record.getMessage()[:MAX_TEXT_LENGTH],
            }
        )


class _CaptureHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        captured = _current.get()
        if captured is not None:
            captured.keep(record)


_handler = _CaptureHandler(level=logging.WARNING)


@contextmanager
def capture_lines(limit: int):
    """Keep WARNING and above logged in this context until the block ends."""
    for logger in _loggers_to_watch():
        if _handler not in logger.handlers:
            logger.addHandler(_handler)
    captured = CapturedLines(limit=limit)
    token = _current.set(captured)
    try:
        yield captured
    finally:
        _current.reset(token)


def _loggers_to_watch() -> list[logging.Logger]:
    """The root, and every ``georiva`` logger whose records never reach it."""
    isolated = [
        logger
        for name, logger in list(logging.root.manager.loggerDict.items())
        if isinstance(logger, logging.Logger) and name.split(".")[0].startswith("georiva") and not logger.propagate
    ]
    return [logging.getLogger(), *isolated]
