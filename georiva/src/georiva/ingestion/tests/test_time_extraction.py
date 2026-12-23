from datetime import UTC, datetime

from django.test import SimpleTestCase

from georiva.ingestion.time_extraction import extract_times


class GRPrefixExtractionTests(SimpleTestCase):
    def test_gr_prefix_yields_reference_time(self):
        result = extract_times("GR--20250115T0600--20250115.grib2", "YYYYMMDD")
        self.assertEqual(result["reference_time"], datetime(2025, 1, 15, 6, 0, tzinfo=UTC))

    def test_no_gr_prefix_yields_no_reference_time(self):
        result = extract_times("20250115.grib2", "YYYYMMDD")
        self.assertNotIn("reference_time", result)

    def test_gr_prefix_and_valid_time_both_extracted(self):
        result = extract_times("GR--20250115T0600--20250116.grib2", "YYYYMMDD")
        self.assertEqual(result["reference_time"], datetime(2025, 1, 15, 6, 0, tzinfo=UTC))
        self.assertEqual(result["valid_time"], datetime(2025, 1, 16, 0, 0, tzinfo=UTC))


class ValidTimeStemParsingTests(SimpleTestCase):
    def test_YYYYMMDD(self):
        result = extract_times("20250115.grib2", "YYYYMMDD")
        self.assertEqual(result["valid_time"], datetime(2025, 1, 15, tzinfo=UTC))

    def test_DDMMYYYY(self):
        result = extract_times("15012025.grib2", "DDMMYYYY")
        self.assertEqual(result["valid_time"], datetime(2025, 1, 15, tzinfo=UTC))

    def test_YYYYMMDDHH(self):
        result = extract_times("2025011506.grib2", "YYYYMMDDHH")
        self.assertEqual(result["valid_time"], datetime(2025, 1, 15, 6, tzinfo=UTC))

    def test_YYYYMMDDHHMM(self):
        result = extract_times("202501150630.grib2", "YYYYMMDDHHMM")
        self.assertEqual(result["valid_time"], datetime(2025, 1, 15, 6, 30, tzinfo=UTC))

    def test_DDMMYY(self):
        result = extract_times("150125.grib2", "DDMMYY")
        self.assertEqual(result["valid_time"], datetime(2025, 1, 15, tzinfo=UTC))

    def test_YYMMDD(self):
        result = extract_times("250115.grib2", "YYMMDD")
        self.assertEqual(result["valid_time"], datetime(2025, 1, 15, tzinfo=UTC))

    def test_path_with_directories_uses_filename_stem(self):
        result = extract_times("catalog/collection/20250115.grib2", "YYYYMMDD")
        self.assertEqual(result["valid_time"], datetime(2025, 1, 15, tzinfo=UTC))


class OnlyTheFormatExactlyTests(SimpleTestCase):
    """A name that is not the format is not read as if it were (#1074, bug 5)."""

    def test_a_name_of_another_length_gives_no_time(self):
        for stem, fmt in (
            ("2025122512", "YYYYMMDDHHMM"),
            ("20251225", "YYYYMMDDHH"),
            ("2025121", "YYYYMMDD"),
            ("2025011506", "YYYYMMDD"),
            ("20250115", "DDMMYY"),
        ):
            with self.subTest(stem=stem, fmt=fmt):
                self.assertEqual(extract_times(f"{stem}.tif", fmt), {})

    def test_a_blank_is_not_a_digit(self):
        self.assertEqual(extract_times("202501 5.tif", "YYYYMMDD"), {})


class TypedValidTimeTests(SimpleTestCase):
    """The VT-- prefix the Upload page adds states the valid time, whatever the feed's format."""

    def test_it_is_the_valid_time(self):
        for fmt in ("YYYYMMDD", "CONTENT"):
            result = extract_times("VT--20250302T0630--scene.tif", fmt)
            self.assertEqual(result, {"valid_time": datetime(2025, 3, 2, 6, 30, tzinfo=UTC)})

    def test_it_follows_the_run_time(self):
        result = extract_times("GR--20250302T0000--VT--20250302T0630--scene.tif", "YYYYMMDD")
        self.assertEqual(result["reference_time"], datetime(2025, 3, 2, tzinfo=UTC))
        self.assertEqual(result["valid_time"], datetime(2025, 3, 2, 6, 30, tzinfo=UTC))

    def test_one_that_is_no_time_states_nothing(self):
        self.assertEqual(extract_times("VT--20251399T0000--scene.tif", "YYYYMMDD"), {})


class EmptyResultTests(SimpleTestCase):
    def test_unrecognisable_stem_returns_empty_dict(self):
        result = extract_times("chirps-v2.0.grib2", "YYYYMMDD")
        self.assertEqual(result, {})

    def test_unknown_format_choice_returns_empty_dict(self):
        result = extract_times("20250115.grib2", "UNKNOWN")
        self.assertEqual(result, {})

    def test_no_exception_on_garbage_filename(self):
        result = extract_times("not-a-date-at-all.tif", "YYYYMMDD")
        self.assertIsInstance(result, dict)
