"""The warnings and errors one build logged, kept for its attempt row (ADR 0055 §5).

A build is scoped by a ``ContextVar``, not by logger name: two builds running at
once — in two threads of one worker, say — log through the same loggers, and
each must keep only its own lines. A new thread starts with an empty context, so
whatever another thread logs never lands here.

One handler on the root logger does the keeping. It is (re)installed each time a
capture starts rather than once at import, because a Celery worker replaces the
root logger's handlers when it starts up. Records from a logger that does not
propagate to the root are not seen.
"""

import logging
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime

#: Longer messages are cut: a line is a pointer to what happened, and the row
#: is read on a page.
MAX_MESSAGE_LENGTH = 2000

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
                "message": record.getMessage()[:MAX_MESSAGE_LENGTH],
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
    root = logging.getLogger()
    if _handler not in root.handlers:
        root.addHandler(_handler)
    captured = CapturedLines(limit=limit)
    token = _current.set(captured)
    try:
        yield captured
    finally:
        _current.reset(token)
