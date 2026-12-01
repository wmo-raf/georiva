"""
The model run time of a file sent to a forecast push feed (ADR 0056).

In order, the first that says one wins:

1. the ``GR--YYYYMMDDTHHMM--`` prefix on the file's name (read from the path,
   before this module is asked);
2. the feed's ``reference_time_source``, when it names one;
3. the format plugin's own checks, when the feed's source is ``auto``.

A source the feed names is never followed by ``auto``: the feed said where the
run time is, and a guess elsewhere could read the wrong one. A forecast file that
states no run time is refused, naming everything that was tried.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from georiva.core.storage.filename import parse_filename
from georiva.formats.reference_time import AmbiguousReferenceTime, ReferenceTimeSource, SourceKind


class ReferenceTimeRefused(Exception):
    """A forecast file whose run time could not be found, or was not one time."""


def resolve_reference_time(*, filename: str, local_path: Path, plugin, source: str) -> datetime:
    """The run time of a forecast file that has no ``GR--`` prefix.

    ``filename`` is the key (or its basename); ``local_path`` the downloaded file;
    ``source`` the feed's ``reference_time_source`` as stored. Raises
    ``ReferenceTimeRefused`` with an operator's message.
    """
    name = parse_filename(Path(filename).name)["original_name"]
    try:
        source = ReferenceTimeSource.parse(source)
    except ValueError as e:
        # Stored past the feed's own check, by an update or an import.
        raise ReferenceTimeRefused(f"Refused '{name}': the feed's run time setting cannot be read. {e}") from e

    if source.kind == SourceKind.FILENAME:
        found = source.match_filename(name)
        if found is not None:
            return found
        looked = f"its name, against the feed's pattern “{source.name}”"
    else:
        try:
            found = plugin.get_reference_time(local_path, None if source.is_auto else source)
        except AmbiguousReferenceTime as e:
            raise ReferenceTimeRefused(f"Refused '{name}': {e}") from e
        if found is not None:
            return found
        if source.is_auto:
            looked = plugin.reference_time_auto_checks or (
                f"nothing else: a {plugin.display_name} file states no run time of its own"
            )
        elif source.kind not in plugin.reference_time_hints:
            looked = f"the {source.kind} “{source.name}” the feed names, which a {plugin.display_name} file has none of"
        else:
            looked = f"the {source.kind} “{source.name}” the feed names"

    raise ReferenceTimeRefused(
        f"No model run time found for '{name}', which this forecast feed needs. "
        f"Looked for a GR--YYYYMMDDTHHMM-- prefix on its name, then {looked}. "
        f"Set where this feed's files state their run time, or send the file with a GR-- prefix, "
        f"then retry it."
    )
