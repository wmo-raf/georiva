"""Every time step a file holds is stored, at its own time (#1074, bugs 14-18).

Real GRIB and NetCDF files are taken through the whole pipeline into the suite's storage. A
field's value is its own lead time in hours (or its level, or its run's hour, where that is what
could be mixed up), and is read back from the COG of the Item at that run and valid time.
"""

import tempfile
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import cftime
import numpy as np
import pandas as pd
import rasterio
import xarray as xr
from django.core.files.uploadedfile import SimpleUploadedFile

from georiva.core.models import Asset, Catalog, Item, Unit, Variable
from georiva.core.storage import storage
from georiva.formats.grib import GRIBFormatPlugin
from georiva.formats.netcdf import NetCDFFormatPlugin
from georiva.formats.testing import grib_fields
from georiva.ingestion.derived_variables import primary_source_name
from georiva.ingestion.models import FileIngestion
from georiva.ingestion.upload_wizard_views import provision_variables, scan_sample

from .test_partial_ingestion import RUN, PipelineFixture

LATS = [1.0, 0.0, -1.0]
LONS = [0.0, 1.0, 2.0]


def at(hours, run=RUN):
    return run + timedelta(hours=hours)


def t2(step, value=None, **keys):
    return {"shortName": "2t", "run": RUN, "step": step, "value": step if value is None else value, **keys}


def tp(start, end, value=None, **keys):
    return {
        "shortName": "tp",
        "run": RUN,
        "stepType": "accum",
        "startStep": start,
        "endStep": end,
        "value": end if value is None else value,
        **keys,
    }


def levels(name, step, *values):
    return [
        {"shortName": name, "run": RUN, "typeOfLevel": "isobaricInhPa", "level": v, "step": step, "value": v}
        for v in values
    ]


class FileFixture(PipelineFixture):
    FORMAT = "grib2"
    #: The run stated by the file's name; None for a file of no run.
    NAME = "GR--20260101T0000--steps.grib2"

    def setUp(self):
        super().setUp()
        Catalog.objects.filter(pk=self.catalog.pk).update(file_format=self.FORMAT)
        Variable.objects.filter(collection=self.collection).delete()
        self.collection.delete()
        self.key = f"test-org/wrf/surface/{self.NAME}"

    def send(self, write, key=None):
        """Store the file ``write(path)`` makes under the key, and ingest it; whether the job finished."""
        if key:
            self.key = key
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sent"
            write(path)
            self.origin.save(self.key, path.read_bytes())
        FileIngestion.register(self.BUCKET, self.key, reference_time=RUN if "GR--" in self.key else None)
        return self.ingest()

    def send_fields(self, *fields, key=None):
        return self.send(lambda path: grib_fields(path, *fields), key)

    def stored(self):
        """{(variable, run, valid time): the one value of its COG}, every COG having one band."""
        found = {}
        for asset in Asset.objects.select_related("variable", "item"):
            with storage.assets.open_raster(asset.href) as cog:
                self.assertEqual(cog.count, 1, "a COG of one step has one band")
                [value] = np.unique(cog.read(1))
            found[(asset.variable.slug, asset.item.reference_time, asset.item.time)] = float(value)
        return found

    def assert_stored(self, expected, run=RUN):
        """``expected`` is {(variable, valid time): value}."""
        self.assertEqual(self.stored(), {(slug, run, time): value for (slug, time), value in expected.items()})

    def assert_whole(self):
        self.assertEqual((self.row().status, self.row().error), ("completed", ""))
        self.assertFalse(self.kept())


class AGribFileOfSeveralStepsTests(FileFixture):
    def test_each_step_of_a_run(self):
        self.make_collection("surface", {"t": "2t"})

        self.assertTrue(self.send_fields(t2(0), t2(6), t2(12)))

        self.assert_stored({("t", at(0)): 0, ("t", at(6)): 6, ("t", at(12)): 12})
        self.assert_whole()


class AGribFileOfNoRunTests(FileFixture):
    NAME = "analysis.grib2"

    def test_several_analysis_times(self):
        self.make_collection("surface", {"t": "2t"})

        self.assertTrue(self.send_fields(*[t2(0, hour, run=at(hour)) for hour in (0, 6, 12)]))

        self.assert_stored({("t", at(hour)): hour for hour in (0, 6, 12)}, run=None)

    def test_several_runs_of_several_steps(self):
        # As ERA5 sends its accumulations: each time is one run's step, 06 and 18 UTC +6 h and +9 h.
        self.make_collection("surface", {"t": "2t"})

        self.assertTrue(self.send_fields(*[t2(s, r + s, run=at(r)) for r in (6, 18) for s in (6, 9)]))

        self.assert_stored({("t", at(hour)): hour for hour in (12, 15, 24, 27)}, run=None)

    def test_two_runs_that_both_reach_a_time_are_refused_by_name(self):
        self.make_collection("surface", {"t": "2t"})

        self.assertFalse(self.send_fields(t2(12, 1, run=at(0)), t2(0, 2, run=at(12))))

        self.assertEqual(self.stored(), {})
        self.assertIn("2026-01-01 00:00", self.row().error)
        self.assertIn("2026-01-01 12:00", self.row().error)
        self.assertTrue(self.kept())


class AGribFileOfLevelsAndMembersTests(FileFixture):
    def variable_at(self, level, slug="t"):
        variable = self.collection.variables.get(slug=slug)
        variable.sources = [
            (
                "primary",
                {"source_name": "t", "vertical_dimension": "isobaricInhPa", "vertical_value": level},
            )
        ]
        variable.save()

    def test_a_variable_with_a_level_reads_that_level_at_each_step(self):
        self.collection = self.make_collection("surface", {"t": "t"})
        self.variable_at(850.0)

        fields = [{**f, "value": f["value"] + step} for step in (0, 6) for f in levels("t", step, 500, 850)]
        self.assertTrue(self.send_fields(*fields))

        self.assert_stored({("t", at(0)): 850, ("t", at(6)): 856})

    def test_a_variable_naming_no_level_of_several_is_refused_and_told_the_levels(self):
        self.make_collection("surface", {"t": "t"})

        self.assertFalse(self.send_fields(*levels("t", 0, 500, 850)))

        self.assertEqual(self.stored(), {})
        self.assertIn("t (isobaricInhPa=850)", self.row().error)
        self.assertIn("t (isobaricInhPa=500)", self.row().error)

    def test_several_members_are_refused_by_name(self):
        self.make_collection("surface", {"t": "2t"})

        self.assertFalse(self.send_fields(*[t2(6, m, member=m) for m in (1, 2)]))

        self.assertEqual(self.stored(), {})
        self.assertIn("ensemble member", self.row().error)

    def test_one_member_is_read(self):
        self.make_collection("surface", {"t": "2t"})

        self.assertTrue(self.send_fields(t2(6, member=3), t2(12, member=3)))

        self.assert_stored({("t", at(6)): 6, ("t", at(12)): 12})


class TwoAccumulationsEndingTogetherTests(FileFixture):
    # GFS: rain since its last reset, and since the run started.
    BOTH = (tp(0, 3, 3), tp(0, 3, 3), tp(6, 9, 30), tp(0, 9, 9))

    def test_each_is_read_by_its_own_name_whatever_order_they_come_in(self):
        self.make_collection("surface", {"total": "tp (run_start)", "bucket": "tp (interval)"})
        expected = {
            ("total", at(3)): 3,
            ("total", at(9)): 9,
            ("bucket", at(3)): 3,
            ("bucket", at(9)): 30,
        }
        for name, fields in (("a", self.BOTH), ("b", self.BOTH[::-1])):
            with self.subTest(order=name):
                self.assertTrue(self.send_fields(*fields, key=f"test-org/wrf/surface/GR--20260101T0000--{name}.grib2"))
                self.assert_stored(expected)

    def test_the_bare_name_is_refused_and_told_both_names(self):
        self.make_collection("surface", {"rain": "tp"})

        self.assertFalse(self.send_fields(*self.BOTH))

        self.assertEqual(self.stored(), {})
        for said in ("6-9", "0-9", "tp (run_start)", "tp (interval)"):
            self.assertIn(said, self.row().error)

    def test_a_value_and_its_average_at_one_time_are_told_apart(self):
        # GFS `prate`: at +6h, and averaged over 0-6 h.
        self.make_collection("surface", {"now": "prate (instant)", "mean": "prate (avg)"})

        self.assertTrue(
            self.send_fields(
                {"shortName": "prate", "run": RUN, "stepType": "instant", "step": 6, "value": 1},
                {"shortName": "prate", "run": RUN, "stepType": "avg", "startStep": 0, "endStep": 6, "value": 2},
            )
        )

        self.assert_stored({("now", at(6)): 1, ("mean", at(6)): 2})

    def test_a_repeated_message_that_says_otherwise_is_refused(self):
        self.make_collection("surface", {"rain": "tp"})

        self.assertFalse(self.send_fields(tp(0, 3, 3), tp(0, 3, 4)))

        self.assertEqual(self.stored(), {})

    def test_accumulations_that_do_not_end_together_are_one_variable(self):
        self.make_collection("surface", {"rain": "tp"})

        self.assertTrue(self.send_fields(tp(0, 6), tp(6, 12)))

        self.assert_stored({("rain", at(6)): 6, ("rain", at(12)): 12})


class AVariableMissingFromAStepTests(FileFixture):
    """The coordinator's decision: what a file does not hold is not lost. It is told, not failed."""

    def test_the_first_variable_missing_at_step_0_costs_the_others_nothing(self):
        # `rain` comes first, and a producer that writes no field of it at step 0.
        self.make_collection("surface", {"rain": "tp", "t": "2t"})

        self.assertTrue(self.send_fields(tp(0, 6), t2(0), t2(6)))

        self.assert_stored({("t", at(0)): 0, ("t", at(6)): 6, ("rain", at(6)): 6})
        self.assert_whole()
        self.assertIn("rain", self.row().not_held)
        self.assertIn("2026-01-01 00:00 UTC", self.row().not_held)

    def test_a_declared_statistics_missing_step_0_is_not_even_told(self):
        self.collection = self.make_collection("surface", {"rain": "tp", "t": "2t"})
        self.collection.variables.filter(slug="rain").update(time_statistic="sum", statistic_window="run_start")

        self.assertTrue(self.send_fields(tp(0, 6), t2(0), t2(6)))

        self.assertEqual(self.row().not_held, "")

    def test_a_file_of_step_0_alone(self):
        self.make_collection("surface", {"rain": "tp", "t": "2t"})

        self.assertTrue(self.send_fields(t2(0)))

        self.assert_stored({("t", at(0)): 0})
        self.assert_whole()

    def test_one_variable_a_file(self):
        # As the CDS plugin sends them.
        self.make_collection("surface", {"rain": "tp", "t": "2t"})

        self.assertTrue(self.send_fields(t2(6), key="test-org/wrf/surface/GR--20260101T0000--t.grib2"))
        self.assertTrue(self.send_fields(tp(0, 6, 60), key="test-org/wrf/surface/GR--20260101T0000--tp.grib2"))

        self.assert_stored({("t", at(6)): 6, ("rain", at(6)): 60})
        self.assertEqual(Item.objects.count(), 1)

    def test_a_whole_collection_the_file_does_not_hold(self):
        self.make_collection("surface", {"t": "2t"})
        self.make_collection("rain", {"rain": "tp"})

        self.assertTrue(self.send_fields(t2(6), key="test-org/wrf/GR--20260101T0000--t.grib2"))

        self.assert_stored({("t", at(6)): 6})
        self.assert_whole()
        self.assertIn("rain", self.row().not_held)

    def test_a_file_holding_none_of_them_fails(self):
        self.make_collection("surface", {"t": "2t"})

        self.assertFalse(self.send_fields(tp(0, 6)))

        self.assertEqual(self.row().status, "failed")
        self.assertIn("2t", self.row().error)
        self.assertTrue(self.kept())

    def test_wind_with_one_component_missing_at_a_step(self):
        collection = self.make_collection("surface", {"t": "2t", "speed": "10u"})
        speed = collection.variables.get(slug="speed")
        speed.transform_type = Variable.TransformType.VECTOR_MAGNITUDE
        speed.sources = [("u_component", {"source_name": "10u"}), ("v_component", {"source_name": "10v"})]
        speed.save()

        winds = (("10u", 0, 3), ("10u", 6, 3), ("10v", 6, 4))
        wind = [{"shortName": n, "run": RUN, "step": s, "value": v} for n, s, v in winds]
        self.assertTrue(self.send_fields(t2(0), t2(6), *wind))

        self.assert_stored({("t", at(0)): 0, ("t", at(6)): 6, ("speed", at(6)): 5})
        self.assertIn("speed", self.row().not_held)

    def test_a_field_it_holds_but_cannot_place_is_a_loss_not_an_absence(self):
        self.make_collection("surface", {"rain": "tp", "t": "2t"})

        self.assertFalse(self.send_fields(tp(0, 6), tp(0, 6, 7), t2(6)))

        self.assert_stored({("t", at(6)): 6})
        self.assertTrue(self.row().is_partial)
        self.assertTrue(self.kept())

    def test_a_truncated_file_does_not_pass_for_one_without_the_rest(self):
        self.make_collection("surface", {"t": "2t", "rain": "tp"})

        def cut(path):
            grib_fields(path, t2(6), tp(0, 6))
            path.write_bytes(path.read_bytes()[:-30])

        self.assertFalse(self.send(cut))

        self.assertTrue(self.kept())

    def test_a_large_file_is_scanned_once(self):
        self.make_collection("surface", {"rain": "tp", "t": "2t", "u": "10u"})
        self.make_collection("more", {"v": "10v", "t": "2t"})

        with patch.object(GRIBFormatPlugin, "_scan", autospec=True, side_effect=GRIBFormatPlugin._scan) as scan:
            self.send_fields(*[t2(s) for s in range(4)], key="test-org/wrf/GR--20260101T0000--t.grib2")

        self.assertEqual(scan.call_count, 1)

    def test_the_files_page_says_what_was_not_held(self):
        from django.urls import reverse

        from georiva.core.testing import sign_in_member
        from georiva.organisations.testing import dial_org

        self.make_collection("surface", {"rain": "tp", "t": "2t"})
        self.send_fields(t2(6))
        dial_org(self.client)
        sign_in_member(self.client)

        page = self.client.get(reverse("file_ingestion_detail", args=[self.row().pk]))

        self.assertContains(page, "Not in the file")
        self.assertContains(page, "surface/rain")


def field(dims, values):
    """A field over ``dims``, then (lat, lon), each of whose grids holds one of ``values``."""
    values = np.asarray(values, dtype="float32")
    return (*dims, "lat", "lon"), np.broadcast_to(values[..., None, None], (*values.shape, 3, 3)).copy()


def times(*hours):
    return pd.to_datetime([at(h).replace(tzinfo=None) for h in hours])


class NetCDFFixture(FileFixture):
    FORMAT = "netcdf"
    NAME = "GR--20260101T0000--steps.nc"

    def send_dataset(self, variables, coords, key=None, **attrs):
        ds = xr.Dataset(variables, coords={"lat": LATS, "lon": LONS, **coords})
        for name, said in attrs.items():
            ds[name].attrs.update(said)
        return self.send(lambda path: ds.to_netcdf(path, engine="netcdf4"), key)


class ANetCDFFilesTimesTests(NetCDFFixture):
    def setUp(self):
        super().setUp()
        self.collection = self.make_collection("surface", {"t": "t"})

    def test_a_scalar_time(self):
        self.assertTrue(self.send_dataset({"t": field((), 6)}, {"time": times(6)[0]}))

        self.assert_stored({("t", at(6)): 6})

    def test_a_scalar_time_no_variable_names_as_a_coordinate(self):
        # As `ncwa -a time` leaves it.
        def write(path):
            import netCDF4

            ds = xr.Dataset({"t": field((), 6)}, coords={"lat": LATS, "lon": LONS, "time": times(6)[0]})
            ds.to_netcdf(path, engine="netcdf4")
            with netCDF4.Dataset(path, "a") as nc:
                nc["t"].delncattr("coordinates")

        self.assertTrue(self.send(write))

        self.assert_stored({("t", at(6)): 6})

    def test_model_calendars(self):
        for calendar in ("noleap", "360_day", "julian"):
            with self.subTest(calendar=calendar):
                Item.objects.all().delete()
                days = [cftime.datetime(2026, 1, 1, h, calendar=calendar) for h in (6, 12)]

                self.assertTrue(
                    self.send_dataset(
                        {"t": field(("time",), [6, 12])},
                        {"time": days},
                        key=f"test-org/wrf/surface/GR--20260101T0000--{calendar}.nc",
                    )
                )

                self.assert_stored({("t", at(6)): 6, ("t", at(12)): 12})

    def test_a_date_no_other_calendar_has_is_refused_naming_the_calendar(self):
        days = [cftime.datetime(2026, 2, day, calendar="360_day") for day in (28, 30)]

        self.assertFalse(self.send_dataset({"t": field(("time",), [28, 30])}, {"time": days}))

        self.assertEqual(self.stored(), {})
        self.assertIn("360_day", self.row().error)
        self.assertIn("2026-02-30", self.row().error)

    def test_runs_by_steps_with_a_valid_time_of_two_dimensions(self):
        # What cfgrib's `to_netcdf` writes of a file of several runs.
        self.key = "test-org/wrf/surface/era5.nc"
        steps = pd.to_timedelta([6, 9], unit="h")
        runs = times(6, 18)
        valid = (("time", "step"), np.array([[r + s for s in steps] for r in runs]))

        self.assertTrue(
            self.send_dataset(
                {"t": field(("time", "step"), [[12, 15], [24, 27]])}, {"time": runs, "step": steps, "valid_time": valid}
            )
        )

        self.assert_stored({("t", at(h)): h for h in (12, 15, 24, 27)}, run=None)

    def test_the_steps_of_one_run(self):
        steps = pd.to_timedelta([0, 6, 12], unit="h")
        for name, more in (("said", {"valid_time": ("step", times(0, 6, 12))}), ("worked_out", {})):
            with self.subTest(name):
                Item.objects.all().delete()

                self.assertTrue(
                    self.send_dataset(
                        {"t": field(("step",), [0, 6, 12])},
                        {"time": times(0)[0], "step": steps, **more},
                        key=f"test-org/wrf/surface/GR--20260101T0000--{name}.nc",
                    )
                )

                self.assert_stored({("t", at(h)): h for h in (0, 6, 12)})

    def test_lead_times_in_plain_hours(self):
        self.assertTrue(
            self.send_dataset(
                {"t": field(("lead_time",), [0, 6])},
                {"forecast_reference_time": times(0)[0], "lead_time": [0, 6]},
                lead_time={"units": "hours"},
            )
        )

        self.assert_stored({("t", at(0)): 0, ("t", at(6)): 6})

    def test_what_any_format_plugin_gives_of_several_grids_is_refused(self):
        three = replace(
            NetCDFFormatPlugin().extract_variable(self.one_step(), "t"), data=np.zeros((3, 3, 3), dtype="float32")
        )
        with patch.object(NetCDFFormatPlugin, "extract_variable", return_value=three):
            self.assertFalse(self.send_dataset({"t": field(("time",), [6])}, {"time": times(6)}))

        self.assertEqual(self.stored(), {})
        self.assertIn("(3, 3, 3)", self.row().error)

    def one_step(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        path = Path(folder.name) / "one.nc"
        ds = xr.Dataset({"t": field(("time",), [6])}, coords={"lat": LATS, "lon": LONS, "time": times(6)})
        ds.to_netcdf(path, engine="netcdf4")
        return path

    def test_a_level_is_read_at_each_step_the_right_way_up(self):
        for order in (LATS, LATS[::-1]):
            with self.subTest(lats=order):
                Item.objects.all().delete()
                variable = self.collection.variables.get()
                variable.sources = [
                    ("primary", {"source_name": "t", "vertical_dimension": "level", "vertical_value": 850.0})
                ]
                variable.save()

                self.assertTrue(
                    self.send_dataset(
                        {"t": field(("time", "level"), [[500, 850], [506, 856]])},
                        {"time": times(0, 6), "level": [500, 850], "lat": order},
                        key=f"test-org/wrf/surface/GR--20260101T0000--{order[0]}.nc",
                    )
                )

                self.assert_stored({("t", at(0)): 850, ("t", at(6)): 856})

    def test_what_remains_after_the_time_is_refused_by_name(self):
        for dim in ("level", "number"):
            with self.subTest(dim=dim):
                self.assertFalse(
                    self.send_dataset(
                        {"t": field(("time", dim), [[1, 2]])},
                        {"time": times(6), dim: [1, 2]},
                        key=f"test-org/wrf/surface/GR--20260101T0000--{dim}.nc",
                    )
                )

                self.assertEqual(self.stored(), {})
                self.assertIn(f"“{dim}”", self.row().error)

    def test_a_time_held_twice_is_refused(self):
        self.assertFalse(self.send_dataset({"t": field(("time",), [1, 2])}, {"time": times(6, 6)}))

        self.assertEqual(self.stored(), {})
        self.assertIn("2026-01-01 06:00", self.row().error)

    def test_a_field_with_no_time_is_refused_saying_so(self):
        self.assertFalse(self.send_dataset({"t": field((), 6)}, {}))

        self.assertIn("No timestamps found", self.row().error)
        self.assertIn("no time coordinate", self.row().error)


class ANetCDFVariableMissingFromAStepTests(NetCDFFixture):
    def test_variables_on_time_axes_of_their_own(self):
        self.make_collection("surface", {"rain": "rain", "t": "t"})

        self.assertTrue(
            self.send_dataset(
                {"rain": field(("time_1",), [6]), "t": field(("time",), [0, 6])},
                {"time_1": times(6), "time": times(0, 6)},
                time_1={"standard_name": "time"},
            )
        )

        self.assert_stored({("t", at(0)): 0, ("t", at(6)): 6, ("rain", at(6)): 6})
        self.assertIn("surface/rain", self.row().not_held)


class ASampleTests(FileFixture):
    """What the wizard offers of a sample file, and what the Variables it makes of that then store."""

    def scan(self, write, name="sample.grib2"):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / name
            write(path)
            scanned = scan_sample(SimpleUploadedFile(name, path.read_bytes()))
        self.assertNotIn("error", scanned)
        return scanned["variables"]

    def provision(self, scanned, *names, derived=None):
        collection = self.make_collection("surface", {})
        unit = Unit.objects.get(symbol="K")
        common = {"collection_idx": 0, "unit_id": unit.pk, "value_min": 0, "value_max": 1000}
        assignments = [{"variable_name": name, **common} for name in names]
        if derived:
            assignments.append({"variable_name": "speed", "long_name": "speed", "derived": derived, **common})
        return provision_variables([collection], assignments, scanned)

    def test_each_level_is_a_variable_of_its_own(self):
        fields = levels("t", 6, 500, 850)
        scanned = self.scan(lambda path: grib_fields(path, *fields, t2(6)))

        self.assertEqual([v["name"] for v in scanned], ["t (isobaricInhPa=500)", "t (isobaricInhPa=850)", "t2m"])
        self.assertEqual(scanned[1]["long_name"], "Temperature (isobaricInhPa=850)")
        for listed, value in zip(scanned, (500, 850, 6), strict=True):
            self.assertTrue(listed["value_min"] <= value <= listed["value_max"], listed)
        made = self.provision(scanned, *[v["name"] for v in scanned])
        self.assertEqual(
            dict(made[1].sources[0].value),
            {"source_name": "t", "vertical_dimension": "isobaricInhPa", "vertical_value": 850.0},
        )
        self.assertEqual(primary_source_name(made[1]), "t (isobaricInhPa=850)")
        self.assertEqual(made[1].standard_name, "air_temperature")

        self.assertTrue(self.send_fields(*fields, t2(6)))

        self.assert_stored({(made[0].slug, at(6)): 500, (made[1].slug, at(6)): 850, (made[2].slug, at(6)): 6})

    def test_wind_speed_at_a_level(self):
        winds = [{**f, "value": v} for name, v in (("u", 3), ("v", 4)) for f in levels(name, 6, 500, 850)]
        winds[0]["value"] = 100
        scanned = self.scan(lambda path: grib_fields(path, *winds))
        self.provision(
            scanned,
            derived={
                "transform": Variable.TransformType.VECTOR_MAGNITUDE,
                "u_source": "u (isobaricInhPa=850)",
                "v_source": "v (isobaricInhPa=850)",
            },
        )

        self.assertTrue(self.send_fields(*winds))

        self.assert_stored({("speed", at(6)): 5})

    def test_two_accumulations_are_offered_apart_as_what_each_is(self):
        both = TwoAccumulationsEndingTogetherTests.BOTH
        scanned = self.scan(lambda path: grib_fields(path, *both))

        self.assertEqual(
            [(v["name"], v["time_statistic"], v["statistic_window"]) for v in scanned],
            [("tp (run_start)", "sum", "run_start"), ("tp (interval)", "sum", "preceding_interval")],
        )
        total, bucket = self.provision(scanned, "tp (run_start)", "tp (interval)")

        self.assertTrue(self.send_fields(*both))

        self.assert_stored(
            {(total.slug, at(3)): 3, (total.slug, at(9)): 9, (bucket.slug, at(3)): 3, (bucket.slug, at(9)): 30}
        )

    def test_members_are_shown_with_why_they_cannot_be_read(self):
        [listed] = self.scan(lambda path: grib_fields(path, t2(6, member=1), t2(6, member=2)))

        self.assertIn("ensemble members", listed["problem"])
        self.assertIsNone(listed["value_min"])

    def test_the_levels_of_a_netcdf_file(self):
        Catalog.objects.filter(pk=self.catalog.pk).update(file_format="netcdf")
        ds = xr.Dataset(
            {"t": field(("time", "level"), [[500, 850]]), "m": field(("time", "number"), [[1, 2]])},
            coords={"time": times(6), "level": [500, 850], "number": [0, 1], "lat": LATS, "lon": LONS},
        )
        scanned = self.scan(lambda path: ds.to_netcdf(path, engine="netcdf4"), "sample.nc")

        self.assertEqual(
            {v["name"]: bool(v["problem"]) for v in scanned},
            {"t (level=500)": False, "t (level=850)": False, "m": True},
        )
        [made] = self.provision(scanned, "t (level=850)")

        key = "test-org/wrf/surface/GR--20260101T0000--levels.nc"
        self.assertTrue(self.send(lambda path: ds.to_netcdf(path, engine="netcdf4"), key))

        self.assert_stored({(made.slug, at(6)): 850})


class AGeoTIFFWithoutABandTests(FileFixture):
    FORMAT = "geotiff"

    def test_a_band_it_does_not_have_is_not_a_loss(self):
        self.make_collection("surface", {"t": "band_1", "rain": "band_2"})

        def write(path):
            profile = {"driver": "GTiff", "width": 3, "height": 3, "count": 1, "dtype": "float32", "crs": "EPSG:4326"}
            with rasterio.open(path, "w", transform=rasterio.Affine(1, 0, 0, 0, -1, 2), **profile) as out:
                out.write(np.full((1, 3, 3), 6, dtype="float32"))

        self.assertTrue(self.send(write, "test-org/wrf/surface/GR--20260101T0000--2026010106.tif"))

        self.assert_stored({("t", at(6)): 6})
        self.assertIn("surface/rain (band_2)", self.row().not_held)


class AnAnalysisHourTests(FileFixture):
    """The time a step is asked for is told in UTC, whatever the file's own axis says of zones."""

    def test_the_run_of_a_cycle_that_is_not_midnight(self):
        self.make_collection("surface", {"t": "2t"})
        run = datetime(2026, 1, 1, 18, tzinfo=UTC)

        self.send_fields(t2(3, run=run), t2(9, run=run), key="test-org/wrf/surface/GR--20260101T1800--steps.grib2")

        self.assert_stored({("t", at(3, run)): 3, ("t", at(9, run)): 9}, run=run)
