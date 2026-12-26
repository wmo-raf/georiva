"""What an operator's ``.env`` does to the production settings (#1085).

Compose passes a key that ``.env`` leaves out, or leaves blank, as an empty string, so
every setting here is asked for blank as well as set. Settings are read once, at import:
each case is a process of its own.
"""

import json
import os
import subprocess
import sys

from django.test import SimpleTestCase

_PRINT = """
import json, sys
from django.conf import settings
print(json.dumps({name: getattr(settings, name) for name in sys.argv[1:]}, default=str))
"""

#: What compose always sets. Everything else is the test's.
_REQUIRED = {
    "DJANGO_SETTINGS_MODULE": "georiva.config.settings.production",
    "SECRET_KEY": "secret",
    "DATABASE_URL": "timescalegis://u:p@db:5432/georiva",
}


def run_python(code, *args, **environ):
    kept = {name: os.environ[name] for name in ("PATH", "PYTHONPATH", "HOME", "VIRTUAL_ENV") if name in os.environ}
    return subprocess.run(
        [sys.executable, "-c", code, *args],
        env={**kept, **_REQUIRED, **environ},
        capture_output=True,
        text=True,
        timeout=120,
    )


class SettingsFromEnvTests(SimpleTestCase):
    maxDiff = None

    def settings(self, *names, **environ):
        """The settings ``names`` in a process started with ``environ``."""
        done = run_python(_PRINT, *names, **environ)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.said = done.stderr
        return json.loads(done.stdout.splitlines()[-1])

    def setting(self, name, **environ):
        return self.settings(name, **environ)[name]


class SiteBasicsTests(SettingsFromEnvTests):
    def test_the_operator_names_the_site(self):
        self.assertEqual(self.setting("WAGTAIL_SITE_NAME", WAGTAIL_SITE_NAME="KMD Data"), "KMD Data")

    locale = ("GEORIVA_ADMIN_TIME_ZONE", "GEORIVA_ADMIN_LANGUAGE")

    def test_data_stays_in_utc_whatever_the_admin_shows(self):
        """Django reads a time without a zone in TIME_ZONE, and ours are UTC."""
        self.assertEqual(self.setting("TIME_ZONE", TIME_ZONE="Africa/Nairobi"), "UTC")

    def test_the_operator_sets_the_time_zone_and_language(self):
        self.assertEqual(
            self.settings(*self.locale, TIME_ZONE="Africa/Nairobi", LANGUAGE_CODE="fr"),
            {"GEORIVA_ADMIN_TIME_ZONE": "Africa/Nairobi", "GEORIVA_ADMIN_LANGUAGE": "fr"},
        )

    def test_blank_is_the_default(self):
        self.assertEqual(
            self.settings("WAGTAIL_SITE_NAME", *self.locale, WAGTAIL_SITE_NAME="", TIME_ZONE="", LANGUAGE_CODE=""),
            {"WAGTAIL_SITE_NAME": "GeoRiva", "GEORIVA_ADMIN_TIME_ZONE": "UTC", "GEORIVA_ADMIN_LANGUAGE": "en"},
        )

    def test_a_value_that_means_nothing_does_not_stop_the_app(self):
        """v0.6.0 ignored both, so a server may carry one nobody noticed was wrong."""
        self.assertEqual(
            self.settings(*self.locale, TIME_ZONE="Nairobi", LANGUAGE_CODE="English"),
            {"GEORIVA_ADMIN_TIME_ZONE": "UTC", "GEORIVA_ADMIN_LANGUAGE": "en"},
        )
        self.assertIn("TIME_ZONE is 'Nairobi'", self.said)
        self.assertIn("LANGUAGE_CODE is 'English'", self.said)

    def test_a_language_written_as_a_locale_is_that_language(self):
        self.assertEqual(self.setting("GEORIVA_ADMIN_LANGUAGE", LANGUAGE_CODE="fr_FR.UTF-8"), "fr")
        self.assertEqual(self.setting("GEORIVA_ADMIN_LANGUAGE", LANGUAGE_CODE="pt-BR"), "pt-br")

    def test_a_language_the_admin_does_not_have_is_the_default_and_said(self):
        """Django has Swahili, Wagtail's admin does not."""
        self.assertEqual(self.setting("GEORIVA_ADMIN_LANGUAGE", LANGUAGE_CODE="sw"), "en")
        self.assertIn("LANGUAGE_CODE is 'sw'", self.said)


class BaseUrlTests(SettingsFromEnvTests):
    def test_it_is_the_base_domain_as_users_reach_it(self):
        for port, expected in {
            "": "http://georiva.example.org",
            "80": "http://georiva.example.org",
            "443": "https://georiva.example.org",
            "8080": "http://georiva.example.org:8080",
        }.items():
            with self.subTest(port=port):
                url = self.setting(
                    "WAGTAILADMIN_BASE_URL",
                    GEORIVA_BASE_DOMAIN="georiva.example.org",
                    GEORIVA_SITE_PORT=port,
                    WAGTAILADMIN_BASE_URL="",
                )
                self.assertEqual(url, expected)

    def test_the_operator_may_set_another(self):
        self.assertEqual(
            self.setting("WAGTAILADMIN_BASE_URL", WAGTAILADMIN_BASE_URL="https://cms.example.org/"),
            "https://cms.example.org",
        )


class BaseDomainTests(SettingsFromEnvTests):
    def test_it_is_a_hostname_as_browsers_send_it(self):
        self.assertEqual(
            self.settings("GEORIVA_BASE_DOMAIN", "SESSION_COOKIE_DOMAIN", GEORIVA_BASE_DOMAIN="KMD.Example.org."),
            {"GEORIVA_BASE_DOMAIN": "kmd.example.org", "SESSION_COOKIE_DOMAIN": ".kmd.example.org"},
        )


class EmailTests(SettingsFromEnvTests):
    server = ("EMAIL_HOST", "EMAIL_PORT", "EMAIL_USE_TLS", "EMAIL_USE_SSL", "EMAIL_HOST_USER", "EMAIL_HOST_PASSWORD")
    blank = dict.fromkeys(
        ("EMAIL_HOST", "EMAIL_PORT", "EMAIL_USE_TLS", "EMAIL_HOST_USER", "EMAIL_HOST_PASSWORD", "DEFAULT_FROM_EMAIL"),
        "",
    )

    def connection(self, **environ):
        read = self.settings(*self.server, **{**self.blank, **environ})
        return read["EMAIL_HOST"], read["EMAIL_PORT"], read["EMAIL_USE_TLS"], read["EMAIL_USE_SSL"]

    def test_blank_is_djangos_default(self):
        self.assertEqual(self.connection(), ("localhost", 25, False, False))

    def test_the_port_and_encryption(self):
        host = "smtp.example.org"
        for environ, expected in (
            ({}, (587, True, False)),
            ({"EMAIL_PORT": "587"}, (587, True, False)),
            ({"EMAIL_PORT": "465"}, (465, False, True)),
            ({"EMAIL_PORT": "465", "EMAIL_USE_TLS": "True"}, (465, False, True)),
            ({"EMAIL_PORT": "25"}, (25, False, False)),
            ({"EMAIL_PORT": "25", "EMAIL_USE_TLS": "True"}, (25, True, False)),
            ({"EMAIL_USE_TLS": "False"}, (25, False, False)),
            ({"EMAIL_PORT": "587", "EMAIL_USE_TLS": "False"}, (587, False, False)),
        ):
            with self.subTest(**environ):
                self.assertEqual(self.connection(EMAIL_HOST=host, **environ), (host, *expected))

    def test_a_password_is_taken_as_it_is_written(self):
        password = "$ecret,pass word"
        self.assertEqual(self.setting("EMAIL_HOST_PASSWORD", EMAIL_HOST_PASSWORD=password), password)

    def test_mail_is_from_an_address_a_relay_accepts(self):
        names = ("DEFAULT_FROM_EMAIL", "SERVER_EMAIL")
        for environ, expected in (
            ({}, "noreply@georiva.example.org"),
            ({"EMAIL_HOST_USER": "apikey"}, "noreply@georiva.example.org"),
            ({"EMAIL_HOST_USER": "data@kmd.example.org"}, "data@kmd.example.org"),
            ({"EMAIL_HOST_USER": "a@b.org", "DEFAULT_FROM_EMAIL": "KMD <d@kmd.org>"}, "KMD <d@kmd.org>"),
        ):
            with self.subTest(**environ):
                read = self.settings(*names, **{**self.blank, "GEORIVA_BASE_DOMAIN": "georiva.example.org", **environ})
                self.assertEqual(read, dict.fromkeys(names, expected))

    def test_admins_are_the_addresses_however_they_are_written(self):
        lists = ("a@x.org,b@y.org", "a@x.org b@y.org", "Ann <a@x.org>, Bob <b@y.org>", "Ann:a@x.org;Bob:b@y.org")
        for written in lists:
            with self.subTest(written):
                self.assertEqual(self.setting("ADMINS", DJANGO_ADMINS=written), ["a@x.org", "b@y.org"])
        self.assertEqual(self.setting("ADMINS", DJANGO_ADMINS=""), [])
        self.assertEqual(self.setting("ADMINS", DJANGO_ADMINS="Ann"), [])


class StorageCredentialsTests(SettingsFromEnvTests):
    root = {"MINIO_ROOT_USER": "root", "MINIO_ROOT_PASSWORD": "rootpass"}

    def pair(self, access_key, secret_key):
        read = self.settings(
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            AWS_ACCESS_KEY_ID=access_key,
            AWS_SECRET_ACCESS_KEY=secret_key,
            **self.root,
        )
        return read["AWS_ACCESS_KEY_ID"], read["AWS_SECRET_ACCESS_KEY"]

    def test_another_services_pair_is_used(self):
        self.assertEqual(self.pair("theirs", "$theirsecret"), ("theirs", "$theirsecret"))

    def test_a_key_without_a_secret_of_its_own_is_left_aside(self):
        """v0.6.0 ignored AWS_ACCESS_KEY_ID, so such a server works. Compose fills in the
        bundled storage's password for the missing secret, and that is only its user's."""
        self.assertEqual(self.pair("theirs", "rootpass"), ("root", "rootpass"))
        self.assertIn("AWS_ACCESS_KEY_ID", self.said)


class OtherSettingsTests(SettingsFromEnvTests):
    def test_blank_numbers_and_switches_are_their_defaults(self):
        expected = {
            "GEORIVA_FETCH_RUN_DEAD_AFTER_SECONDS": 300,
            "GEORIVA_FETCH_RUN_HEARTBEAT_SECONDS": 60,
            "GEORIVA_FETCH_RATE_LIMIT_WAITS": 3,
            "GEORIVA_FETCH_RATE_LIMIT_DEFAULT_WAIT_SECONDS": 60,
            "GEORIVA_FETCH_RATE_LIMIT_MAX_WAIT_SECONDS": 300,
            "GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS": 200,
            "GEORIVA_TIMESERIES_STORE_PERIOD_GRACE_HOURS": 48,
            "GEORIVA_TIMESERIES_STORE_SNAPSHOT_RETENTION_DAYS": 7,
            "GEORIVA_SITE_PORT": 80,
            "AWS_QUERYSTRING_AUTH": True,
            "GEORIVA_WEB_APP_MOUNTS": {},
            "CORS_ALLOWED_ORIGINS": [],
        }
        self.assertEqual(self.settings(*expected, **dict.fromkeys(expected, "")), expected)

    def test_a_value_that_cannot_be_read_is_the_default(self):
        read = self.settings(
            "GEORIVA_FETCH_RATE_LIMIT_WAITS",
            "GEORIVA_WEB_APP_MOUNTS",
            GEORIVA_FETCH_RATE_LIMIT_WAITS="three",
            GEORIVA_WEB_APP_MOUNTS="viewer",
        )
        self.assertEqual(read, {"GEORIVA_FETCH_RATE_LIMIT_WAITS": 3, "GEORIVA_WEB_APP_MOUNTS": {}})
        self.assertIn("GEORIVA_FETCH_RATE_LIMIT_WAITS", self.said)

    def test_an_emptied_web_app_prefix_is_the_site_root(self):
        self.assertEqual(self.setting("GEORIVA_WEB_APP_PATH_PREFIX", GEORIVA_WEB_APP_PATH_PREFIX=""), "")
        self.assertEqual(self.setting("GEORIVA_WEB_APP_PATH_PREFIX"), "app/")

    def test_origins_the_cors_check_would_refuse_are_left_out(self):
        """The check stops the app from starting."""
        origins = self.setting("CORS_ALLOWED_ORIGINS", CORS_ALLOWED_ORIGINS="https://a.org/, b.org,*,http://c.org:81")
        self.assertEqual(origins, ["https://a.org", "http://c.org:81"])
        self.assertIn("'b.org'", self.said)


class DatabaseLoginTests(SettingsFromEnvTests):
    """Compose writes the login into DATABASE_URL as it is. deploy.sh refuses what these say cannot work."""

    def login(self, user, password):
        read = self.setting("DATABASES", DATABASE_URL=f"timescalegis://{user}:{password}@db:5432/georiva")["default"]
        return read["USER"], read["PASSWORD"], read["HOST"]

    def test_the_passwords_deploy_accepts_reach_the_database_as_written(self):
        for password in ("a@b", "a:b", "a%b", "a b", "a$b&c;d=e!f~g", "a\\b'c", "é+*(){}<>|^`,"):
            with self.subTest(password):
                self.assertEqual(self.login("geo", password), ("geo", password, "db"))

    def test_the_ones_it_refuses_do_not(self):
        for password in ("a/b", "a?b", "a#b", "a[b", "a]b", "a%2fb"):
            with self.subTest(password):
                try:
                    read = self.login("geo", password)
                except AssertionError:
                    continue  # the settings do not load at all
                self.assertNotEqual(read, ("geo", password, "db"))
