"""
A file can say it is a forecast: a GRIB message a lead time past its run, a
NetCDF field with a run or lead-time axis. The push feed wizard asks a sample
for it, to tick "Forecast data?" for the operator (#851).
"""

import tempfile
from datetime import datetime
from pathlib import Path

import eccodes
import numpy as np
import pandas as pd
import xarray as xr
from django.test import SimpleTestCase

from georiva.formats.geotiff import GeoTIFFFormatPlugin
from georiva.formats.grib import GRIBFormatPlugin
from georiva.formats.netcdf import NetCDFFormatPlugin


class Files(SimpleTestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.folder = Path(self._tmp.name)


class AGribSaysItIsAForecastTests(Files):
    plugin = GRIBFormatPlugin()

    def grib(self, **keys) -> Path:
        """A GRIB2 file of one small 2 m temperature field with these keys."""
        path = self.folder / "field.grib2"
        handle = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
        try:
            for key, value in {
                "Ni": 3,
                "Nj": 3,
                "latitudeOfFirstGridPointInDegrees": 1.0,
                "latitudeOfLastGridPointInDegrees": -1.0,
                "longitudeOfFirstGridPointInDegrees": 0.0,
                "longitudeOfLastGridPointInDegrees": 2.0,
                "iDirectionIncrementInDegrees": 1.0,
                "jDirectionIncrementInDegrees": 1.0,
                "shortName": "2t",
                **keys,
            }.items():
                eccodes.codes_set(handle, key, value)
            eccodes.codes_set_values(handle, np.ones(9))
            with open(path, "wb") as out:
                eccodes.codes_write(handle, out)
        finally:
            eccodes.codes_release(handle)
        self.addCleanup(self.plugin.clear_cache)
        return path

    def test_a_message_a_lead_time_past_its_run_is_a_forecast(self):
        evidence = self.plugin.forecast_evidence(self.grib(forecastTime=6))

        self.assertIn("6 h", evidence)

    def test_a_message_at_its_run_time_is_not(self):
        self.assertEqual(self.plugin.forecast_evidence(self.grib(forecastTime=0)), "")


class ANetcdfSaysItIsAForecastTests(Files):
    plugin = NetCDFFormatPlugin()

    def netcdf(self, dims: dict[str, object]) -> Path:
        """A NetCDF file of one field over `dims` (name → coordinate values), then a 2 × 2 grid."""
        shape = [len(values) for values in dims.values()] + [2, 2]
        coords = {**dims, "lat": [0.0, 1.0], "lon": [0.0, 1.0]}
        dataset = xr.Dataset(
            {"t2m": ([*dims, "lat", "lon"], np.ones(shape, dtype="float32"))},
            coords=coords,
        )
        path = self.folder / "field.nc"
        dataset.to_netcdf(path)
        return path

    def test_a_run_axis_is_a_forecast(self):
        path = self.netcdf({"forecast_reference_time": pd.to_datetime(["2026-01-01"]), "time": [datetime(2026, 1, 1)]})

        self.assertIn("forecast_reference_time", self.plugin.forecast_evidence(path))

    def test_a_lead_time_axis_is_a_forecast(self):
        path = self.netcdf({"lead_time": pd.to_timedelta(["0h", "6h"]), "time": [datetime(2026, 1, 1)]})

        self.assertIn("lead_time", self.plugin.forecast_evidence(path))

    def test_plain_time_steps_are_not(self):
        path = self.netcdf({"time": pd.to_datetime(["2026-01-01", "2026-01-02"])})

        self.assertEqual(self.plugin.forecast_evidence(path), "")


class AFormatWithNoTimeOfItsOwnSaysNothingTests(SimpleTestCase):
    def test_a_geotiff_is_never_evidence(self):
        self.assertEqual(GeoTIFFFormatPlugin().forecast_evidence("/does/not/matter.tif"), "")
