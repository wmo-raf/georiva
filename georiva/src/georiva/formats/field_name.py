"""One field of a file, named where its variable's name alone would mean several (#1074).

A file may hold ``t`` at thirty pressure levels, or ``tp`` twice at one time: since the run
started and since its last reset. Such a field is named with what tells it apart, in brackets::

    t (isobaricInhPa=850)        one level: a vertical dimension and a value along it
    tp (run_start)               accumulated since the run started
    tp (interval)                accumulated since the latest start there is
    prate (avg)                  of the kinds of field a name has at one time, GRIB's stepType

A format's ``list_variables`` gives these names only where they are needed, and its other
methods take them. A Variable's source keeps the level apart, in its ``vertical_dimension`` and
``vertical_value`` (``split_level``, ``with_level``), and the rest in its ``source_name``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace

_NAMED = re.compile(r"^(?P<base>.+?) \((?P<said>[^()]+)\)$")
_LEVEL = re.compile(r"^(?P<dimension>[A-Za-z_]\w*)=(?P<value>-?\d+(\.\d+)?)$")
_WORD = re.compile(r"^[A-Za-z_]\w*$")


@dataclass(frozen=True)
class FieldName:
    base: str
    #: The vertical dimension and the value along it.
    level: tuple[str, float] | None = None
    #: What else tells it apart: a window, a kind of field.
    words: tuple[str, ...] = ()

    @classmethod
    def parse(cls, text: str) -> FieldName:
        """``text`` taken apart; a name of any other form is a variable's, whole."""
        found = _NAMED.match(text)
        if not found:
            return cls(text)
        level, words = None, []
        for part in found["said"].split(", "):
            if (named := _LEVEL.match(part)) and level is None:
                level = (named["dimension"], float(named["value"]))
            elif _WORD.match(part):
                words.append(part)
            else:
                return cls(text)
        return cls(found["base"], level, tuple(words))

    def __str__(self) -> str:
        said = [f"{self.level[0]}={level_text(self.level[1])}"] if self.level else []
        said += self.words
        return f"{self.base} ({', '.join(said)})" if said else self.base


def level_text(value: float) -> str:
    """A level as people write it: ``850``, ``0.995``."""
    value = float(value)
    return str(int(value)) if value.is_integer() else repr(value)


def split_level(name: str) -> tuple[str, str, float | None]:
    """``name`` as a Variable's source keeps it: its name without the level, the level's
    dimension and its value ("" and None where it names no level)."""
    parsed = FieldName.parse(name)
    if parsed.level is None:
        return name, "", None
    return str(replace(parsed, level=None)), *parsed.level


def with_level(name: str, dimension: str, value: float | None) -> str:
    """The name ``split_level`` was given."""
    if not dimension or value is None:
        return name
    return str(replace(FieldName.parse(name), level=(dimension, float(value))))
