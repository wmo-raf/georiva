"""What GeoRivaTestRunner sets up for the whole suite."""

from unittest import mock

from django.contrib.auth.hashers import get_hasher
from django.test import SimpleTestCase

from georiva.config import test_runner


class TestRunnerEnvironmentTests(SimpleTestCase):
    def test_passwords_are_hashed_with_a_fast_hasher(self):
        # PBKDF2 costs ~0.4s a hash; most admin tests hash twice (create_user, login).
        self.assertEqual(get_hasher().algorithm, "md5")


class TestOnlyTablesWithoutCoreSuitesTests(SimpleTestCase):
    """A plugin runs its suite in the published image, which has no core ``tests`` folders."""

    def test_a_present_suite_is_found_and_an_absent_one_is_not(self):
        self.assertTrue(test_runner._suite_present("georiva.sources.tests"))
        self.assertFalse(test_runner._suite_present("georiva.sources.no_such_tests"))

    def test_no_table_is_built_when_core_suites_are_absent(self):
        runner = test_runner.GeoRivaTestRunner()
        with (
            mock.patch.object(test_runner, "_suite_present", return_value=False),
            mock.patch.object(test_runner, "connection") as connection,
            mock.patch("georiva.events.tests.plugin_event.create_table") as create_event_table,
        ):
            runner._create_stub_feed_table()
            runner._create_plugin_event_table()
        connection.schema_editor.assert_not_called()
        connection.introspection.table_names.assert_not_called()
        create_event_table.assert_not_called()
