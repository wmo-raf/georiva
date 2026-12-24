"""How the settings read ``.env`` (#1085).

Compose passes a key that ``.env`` leaves out as an empty string, so blank means the
default. A value that cannot be read means the default too, with a line in the log:
settings are read before anything else works, so an exception here is a server that
does not start, over a typing mistake.
"""

import re
import sys
import zoneinfo
from urllib.parse import urlsplit

import environ
from django.conf.global_settings import LANGUAGES


def warn(message):
    # Logging is configured from the settings, so not yet.
    print(f"settings: {message}", file=sys.stderr)


class Env(environ.Env):
    def get_value(self, var, cast=None, default=environ.Env.NOTSET, parse_default=False):
        if self.ENVIRON.get(var) == "":
            if default is self.NOTSET and var not in self.scheme:
                raise environ.ImproperlyConfigured(f"Set the {var} environment variable")
            return self.scheme[var][1] if default is self.NOTSET else default
        try:
            return super().get_value(var, cast=cast, default=default, parse_default=parse_default)
        except ValueError:
            if default is self.NOTSET:
                raise
            warn(f"{var} is {self.ENVIRON[var]!r}, which cannot be read; using {default!r}")
            return default

    def verbatim(self, var, default=""):
        """The value as written. The other readers take a leading ``$`` as another variable's name."""
        return self.ENVIRON.get(var) or default

    def time_zone(self, var, default):
        name = self.verbatim(var, default).strip()
        try:
            zoneinfo.ZoneInfo(name)
        except (zoneinfo.ZoneInfoNotFoundError, ValueError, OSError):
            warn(f"{var} is {name!r}, which is not a time zone such as 'Africa/Nairobi'; using {default!r}")
            return default
        return name

    def language(self, var, default):
        """A language Django has, from its code or a locale's name (``fr_FR.UTF-8``)."""
        written = self.verbatim(var, default).strip()
        code = written.split(".")[0].replace("_", "-").lower()
        for candidate in (code, code.split("-")[0]):
            if candidate == default or candidate in dict(LANGUAGES):
                return candidate
        warn(f"{var} is {written!r}, which is not a language code such as 'fr'; using {default!r}")
        return default

    def addresses(self, var):
        """Every email address in the value, whatever is written around them."""
        return re.findall(r"[^\s,;:<>\"'()\[\]]+@[^\s,;:<>\"'()\[\]]+", self.verbatim(var))

    def origins(self, var):
        """The origins in a comma-separated value. django-cors-headers' check stops the app over any other."""
        kept = []
        for written in filter(None, (part.strip() for part in self.verbatim(var).split(","))):
            parts = urlsplit(written)
            if parts.scheme and parts.netloc and not (parts.path.strip("/") or parts.query or parts.fragment):
                kept.append(f"{parts.scheme}://{parts.netloc}")
            else:
                warn(f"{var} has {written!r}, which is not an origin such as 'https://example.org'; left out")
        return kept
