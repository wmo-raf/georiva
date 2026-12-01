"""
A file states its model run time, and a push feed says where (ADR 0056).
"""

import tempfile
from datetime import UTC, datetime
from pathlib import Path

from django.test import SimpleTestCase

from georiva.formats.geotiff import GeoTIFFFormatPlugin
from georiva.formats.grib import GRIBFormatPlugin
from georiva.formats.netcdf import NetCDFFormatPlugin
from georiva.formats.reference_time import AmbiguousReferenceTime, ReferenceTimeSource
from georiva.formats.testing import RUN, grib_of_runs, wrf_like


class ReferenceTimeSourceTests(SimpleTestCase):
    def test_auto_is_the_default(self):
        for text in ("", "auto", "  auto "):
            self.assertTrue(ReferenceTimeSource.parse(text).is_auto)

    def test_each_kind_names_its_place(self):
        self.assertEqual(ReferenceTimeSource.parse("attribute:init"), ReferenceTimeSource("attribute", "init"))
        self.assertEqual(ReferenceTimeSource.parse("variable: run "), ReferenceTimeSource("variable", "run"))
        self.assertEqual(str(ReferenceTimeSource.parse("filename:*_YYYYMMDDTHHZ.nc")), "filename:*_YYYYMMDDTHHZ.nc")

    def test_an_unknown_kind_or_a_missing_name_is_refused(self):
        for text in ("global:init", "attribute:", "variable", "YYYYMMDD"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                ReferenceTimeSource.parse(text)

    def test_a_pattern_must_say_the_hour(self):
        with self.assertRaisesRegex(ValueError, "HH"):
            ReferenceTimeSource.parse("filename:*_YYYYMMDD.nc")

    def test_a_pattern_may_not_say_a_part_twice(self):
        with self.assertRaisesRegex(ValueError, "twice"):
            ReferenceTimeSource.parse("filename:YYYYMMDDHH_YYYY")


class FilenamePatternTests(SimpleTestCase):
    def match(self, pattern, name):
        return ReferenceTimeSource.parse(f"filename:{pattern}").match_filename(name)

    def test_a_wildcard_and_literals(self):
        self.assertEqual(self.match("*_YYYYMMDDTHHZ.nc", "wrf_daily_20261104T06Z.nc"), RUN)

    def test_minutes(self):
        self.assertEqual(
            self.match("run-YYYY-MM-DD-HHmm.*", "run-2026-11-04-0630.grib2"),
            datetime(2026, 11, 4, 6, 30, tzinfo=UTC),
        )

    def test_the_whole_name_must_match(self):
        self.assertIsNone(self.match("*_YYYYMMDDTHHZ.nc", "wrf_daily_20261104T06Z.nc.bak"))

    def test_an_impossible_date_is_no_match(self):
        self.assertIsNone(self.match("*_YYYYMMDDTHHZ.nc", "wrf_20261340T06Z.nc"))


class TempFolderBase(SimpleTestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.folder = Path(self._tmp.name)


class ANetcdfStatesItsRunTests(TempFolderBase):
    plugin = NetCDFFormatPlugin()

    def file(self, **kwargs) -> Path:
        return wrf_like(self.folder / "wrf_daily.nc", **kwargs)

    def test_a_variable_by_its_standard_name(self):
        self.assertEqual(self.plugin.get_reference_time(self.file()), RUN)

    def test_a_variable_by_its_name(self):
        self.assertEqual(self.plugin.get_reference_time(self.file(standard_name=False)), RUN)

    def test_the_global_attribute(self):
        path = self.file(variable=None, attributes={"forecast_reference_time": "2026-11-04T06:00:00Z"})

        self.assertEqual(self.plugin.get_reference_time(path), RUN)

    def test_wrf_attributes(self):
        for name in ("SIMULATION_START_DATE", "START_DATE"):
            with self.subTest(name=name):
                path = self.file(variable=None, attributes={name: "2026-11-04_06:00:00"})
                self.assertEqual(self.plugin.get_reference_time(path), RUN)

    def test_the_variable_comes_before_the_attribute(self):
        path = self.file(attributes={"forecast_reference_time": "2026-11-03T18:00:00Z"})

        self.assertEqual(self.plugin.get_reference_time(path), RUN)

    def test_time_units_are_not_a_run(self):
        path = self.file(variable=None, time_units="hours since 2026-11-04 06:00:00")

        self.assertIsNone(self.plugin.get_reference_time(path))

    def test_two_run_times_are_refused(self):
        path = self.file(variable=[RUN, datetime(2026, 11, 4, 18, tzinfo=UTC)])

        with self.assertRaisesRegex(AmbiguousReferenceTime, "2 different run times"):
            self.plugin.get_reference_time(path)

    def test_a_named_attribute_is_read_and_nothing_else(self):
        path = self.file(attributes={"init": "2026-11-03T18:00:00"})

        self.assertEqual(
            self.plugin.get_reference_time(path, ReferenceTimeSource.parse("attribute:init")),
            datetime(2026, 11, 3, 18, tzinfo=UTC),
        )
        self.assertIsNone(self.plugin.get_reference_time(path, ReferenceTimeSource.parse("attribute:absent")))

    def test_a_named_variable_is_read_and_nothing_else(self):
        init = datetime(2026, 11, 3, 18, tzinfo=UTC)
        path = self.file(other_times={"init_time": init})

        self.assertEqual(self.plugin.get_reference_time(path, ReferenceTimeSource.parse("variable:init_time")), init)
        self.assertIsNone(self.plugin.get_reference_time(path, ReferenceTimeSource.parse("variable:absent")))

    def test_a_variable_of_numbers_is_not_a_time(self):
        path = self.file()

        self.assertIsNone(self.plugin.get_reference_time(path, ReferenceTimeSource.parse("variable:lat")))


class AGribStatesItsRunTests(TempFolderBase):
    plugin = GRIBFormatPlugin()

    def grib(self, *runs: datetime) -> Path:
        self.addCleanup(self.plugin.clear_cache)
        return grib_of_runs(self.folder / "field.grib2", *runs)

    def test_the_messages_run_time(self):
        self.assertEqual(self.plugin.get_reference_time(self.grib(RUN)), RUN)

    def test_messages_of_two_runs_are_refused(self):
        path = self.grib(RUN, datetime(2026, 11, 4, 18, tzinfo=UTC))

        with self.assertRaises(AmbiguousReferenceTime):
            self.plugin.get_reference_time(path)

    def test_an_attribute_it_cannot_have_is_never_read_as_auto(self):
        path = self.grib(RUN)

        self.assertIsNone(self.plugin.get_reference_time(path, ReferenceTimeSource.parse("attribute:init")))


class AGeotiffStatesNoRunTests(SimpleTestCase):
    def test_nothing(self):
        self.assertIsNone(GeoTIFFFormatPlugin().get_reference_time("/does/not/matter.tif"))
        self.assertIsNone(
            GeoTIFFFormatPlugin().get_reference_time("/does/not/matter.tif", ReferenceTimeSource.parse("variable:t"))
        )
