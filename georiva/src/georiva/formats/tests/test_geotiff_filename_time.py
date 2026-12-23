"""The valid time the GeoTIFF plugin reads from a name when no push feed says how (#1074, bug 1)."""

from datetime import datetime

from django.test import SimpleTestCase

from georiva.formats.geotiff import GeoTIFFFormatPlugin


class GeoTIFFFilenameTimeTests(SimpleTestCase):
    def assert_read(self, cases):
        for name, expected in cases.items():
            with self.subTest(name):
                self.assertEqual(GeoTIFFFormatPlugin().get_timestamps(name), [expected] if expected else [])

    def test_every_length_of_time_is_read_whole(self):
        self.assert_read(
            {
                "rain_20250115.tif": datetime(2025, 1, 15),
                "rain_2025011506.tif": datetime(2025, 1, 15, 6),
                "rain_202501150630.tif": datetime(2025, 1, 15, 6, 30),
                "rain_20250115063015.tif": datetime(2025, 1, 15, 6, 30, 15),
                "rain_20250115_0630.tif": datetime(2025, 1, 15, 6, 30),
                "rain_20250115_063015.tif": datetime(2025, 1, 15, 6, 30, 15),
                "rain_20250115T0630.tif": datetime(2025, 1, 15, 6, 30),
                "S2A_20250115T063015_T36.tif": datetime(2025, 1, 15, 6, 30, 15),
                "rain_2025-01-15.tif": datetime(2025, 1, 15),
                "chirps_2020-01-11T06:30:00.tif": datetime(2020, 1, 11, 6, 30),
            }
        )

    def test_a_second_date_is_not_read_as_an_hour(self):
        self.assert_read({"rain_20250115_20250120.tif": datetime(2025, 1, 15)})

    def test_the_run_is_not_the_valid_time(self):
        self.assert_read(
            {
                "GR--20250115T0600--20250117.tif": datetime(2025, 1, 17),
                "GR--20250115T0600--rain.tif": None,
            }
        )

    def test_part_of_a_longer_number_is_not_a_time(self):
        self.assert_read({"rain_202501159.tif": None, "rain_2025011599.tif": None})

    def test_a_time_typed_on_the_upload_page_is_read(self):
        self.assert_read({"VT--20250302T0630--scene_20240101.tif": datetime(2025, 3, 2, 6, 30)})
