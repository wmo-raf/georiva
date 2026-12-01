"""
Where a file states its model run time (its reference time).

A push feed names one ``ReferenceTimeSource``. Written as text on the feed:

    auto                   the format plugin looks where its format usually says it
    attribute:<name>       a global attribute holding an ISO 8601 (or WRF) date
    variable:<name>        a variable or coordinate holding the run time
    filename:<pattern>     the file name, read with a pattern such as ``*_YYYYMMDDTHHZ.nc``

A filename pattern matches the whole name (without any ``GR--`` prefix). ``*``
stands for any characters, ``YYYY`` ``MM`` ``DD`` ``HH`` for year, month, day and
hour, and ``mm`` for minutes; every other character is itself. ``YYYY``, ``MM``,
``DD`` and ``HH`` are required, each once.

Pure: no Django, no storage. Format plugins read ``attribute`` and ``variable``
hints; ``filename`` is resolved without opening the file.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

import numpy as np
import pandas as pd


class SourceKind(StrEnum):
    """Where a file states its run time."""

    AUTO = "auto"  # wherever the format usually says it
    ATTRIBUTE = "attribute"  # a global attribute
    VARIABLE = "variable"  # a variable or coordinate
    FILENAME = "filename"  # the file's name, read with a pattern


# Longest first, so ``YYYY`` is never read as two ``YY``.
_TOKENS = {
    "YYYY": ("year", r"\d{4}"),
    "MM": ("month", r"\d{2}"),
    "DD": ("day", r"\d{2}"),
    "HH": ("hour", r"\d{2}"),
    "mm": ("minute", r"\d{2}"),
}
_REQUIRED_TOKENS = ("YYYY", "MM", "DD", "HH")

# WRF's own date stamp, as in SIMULATION_START_DATE.
_WRF_FORMAT = "%Y-%m-%d_%H:%M:%S"


class AmbiguousReferenceTime(ValueError):
    """A file states more than one distinct run time."""


@dataclass(frozen=True)
class ReferenceTimeSource:
    kind: SourceKind
    name: str = ""  # the attribute, the variable, or the filename pattern

    @classmethod
    def parse(cls, text: str) -> ReferenceTimeSource:
        """Read a feed's setting. Raises ``ValueError`` with an operator's message."""
        text = (text or "").strip()
        if not text or text == SourceKind.AUTO:
            return cls(SourceKind.AUTO)
        kind, sep, name = text.partition(":")
        kind, name = kind.strip(), name.strip()
        if not sep or kind not in SourceKind or kind == SourceKind.AUTO:
            raise ValueError(
                f"“{text}” is not a run time source. Use auto, attribute:<name>, variable:<name> or filename:<pattern>."
            )
        if not name:
            raise ValueError(f"“{kind}:” needs a name after the colon.")
        source = cls(SourceKind(kind), name)
        if source.kind == SourceKind.FILENAME:
            source._filename_regex()  # raises on a bad pattern
        return source

    def __str__(self) -> str:
        return str(self.kind) if self.is_auto else f"{self.kind}:{self.name}"

    @property
    def is_auto(self) -> bool:
        return self.kind == SourceKind.AUTO

    # ------------------------------------------------------------------
    # filename:<pattern>
    # ------------------------------------------------------------------

    def _filename_regex(self) -> re.Pattern:
        pattern, parts, seen, i = self.name, [], [], 0
        while i < len(pattern):
            if pattern[i] == "*":
                parts.append(".*")
                i += 1
                continue
            token = next((t for t in _TOKENS if pattern.startswith(t, i)), None)
            if token is None:
                parts.append(re.escape(pattern[i]))
                i += 1
                continue
            if token in seen:
                raise ValueError(f"The pattern “{pattern}” has {token} twice.")
            seen.append(token)
            group, digits = _TOKENS[token]
            parts.append(f"(?P<{group}>{digits})")
            i += len(token)
        missing = [t for t in _REQUIRED_TOKENS if t not in seen]
        if missing:
            raise ValueError(f"The pattern “{pattern}” needs {', '.join(missing)} to say the run time.")
        return re.compile("".join(parts))

    def match_filename(self, filename: str) -> datetime | None:
        """The run time ``filename`` states under this pattern, or None when it does not match."""
        match = self._filename_regex().fullmatch(filename)
        if match is None:
            return None
        fields = {k: int(v) for k, v in match.groupdict().items()}
        try:
            return datetime(
                fields["year"], fields["month"], fields["day"], fields["hour"], fields.get("minute", 0), tzinfo=UTC
            )
        except ValueError:
            return None


# ----------------------------------------------------------------------
# Helpers for format plugins
# ----------------------------------------------------------------------


def parse_stamp(text) -> datetime | None:
    """An ISO 8601 or WRF date stamp as a UTC datetime; a naive one is read as UTC."""
    if not isinstance(text, str) or not text.strip():
        return None
    text = text.strip()
    try:
        parsed = datetime.strptime(text, _WRF_FORMAT)
    except ValueError:
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def one_run_time(arrays: Iterable, where: str) -> datetime | None:
    """The single distinct run time among ``arrays``: datetime64 arrays, or arrays of datetimes.

    None when there is none; ``AmbiguousReferenceTime`` when there is more than one.
    Numbers are not times: a variable xarray could not decode says nothing.
    """
    found = set()
    for values in arrays:
        array = np.atleast_1d(values).ravel()
        if array.dtype.kind == "M":
            stamps = pd.to_datetime(array)
        elif array.dtype.kind == "O":
            stamps = [pd.Timestamp(v) for v in array if isinstance(v, datetime)]
        else:
            continue
        for stamp in stamps:
            if pd.isna(stamp):
                continue
            stamp = stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")
            found.add(stamp.to_pydatetime())
    if not found:
        return None
    if len(found) > 1:
        first, last = min(found), max(found)
        raise AmbiguousReferenceTime(
            f"{where} holds {len(found)} different run times ({first:%Y-%m-%d %H:%M} to {last:%Y-%m-%d %H:%M}); "
            f"one file must belong to one model run."
        )
    return found.pop()
