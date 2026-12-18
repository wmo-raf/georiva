"""``slot_anomaly``: each period against the normal of its own calendar slot (ADR 0066 §17)."""

from pathlib import Path

import dask
import dask.array as da
import numpy as np
import pandas as pd
import xarray as xr
from django.test import SimpleTestCase

from georiva.processing.workflows.climate import slot_anomaly

REFERENCE = np.load(Path(__file__).parent / "fixtures" / "chirps_reference.npz")


def value_cube(fields, times, units="mm"):
    fields = fields if isinstance(fields, da.Array) else np.asarray(fields)
    return xr.DataArray(
        fields,
        dims=("t", "y", "x"),
        coords={"t": pd.DatetimeIndex(times), "y": np.arange(fields.shape[1]), "x": np.arange(fields.shape[2])},
        attrs={"units": units},
    )


def normal_cube(fields, indices, resolution="dekad", units="mm"):
    """A normal collection as ``load_collection`` gives it: one step per slot, with a ``slot`` coordinate."""
    from georiva.geoprocessing import slots

    times = [slots.start({"resolution": resolution, "index": i}, 1991).replace(tzinfo=None) for i in indices]
    cube = value_cube(fields, times, units)
    return cube.assign_coords(slot=("t", list(indices))).assign_attrs(slot_resolution=resolution)


def reference_normals():
    """Dekad 16 at ten times the reference normal, and dekad 17 the reference normal itself."""
    return normal_cube([REFERENCE["normal"] * 10, REFERENCE["normal"]], [16, 17])


class SlotAnomalyTests(SimpleTestCase):
    def test_it_matches_the_old_anomaly_recipe(self):
        value = value_cube([REFERENCE["value"]], ["2022-06-11"])
        anomaly = slot_anomaly(value, reference_normals())
        np.testing.assert_allclose(anomaly.values[0], REFERENCE["anomaly"], rtol=1e-6, equal_nan=True)

    def test_the_relative_anomaly_matches_too(self):
        value = value_cube([REFERENCE["value"]], ["2022-06-11"])
        relative = slot_anomaly(value, reference_normals(), relative=True)
        np.testing.assert_allclose(relative.values[0], REFERENCE["relative_anomaly"], rtol=1e-6, equal_nan=True)

    def test_an_anomaly_is_in_its_values_unit_and_a_relative_one_has_none(self):
        value = value_cube([REFERENCE["value"]], ["2022-06-11"])
        self.assertEqual(slot_anomaly(value, reference_normals()).attrs["units"], "mm")
        self.assertEqual(slot_anomaly(value, reference_normals(), relative=True).attrs["units"], "dimensionless")

    def test_a_difference_of_an_offset_unit_is_in_its_delta_unit(self):
        value = value_cube([np.ones((1, 1))], ["2022-06-11"], units="degC")
        normal = normal_cube([np.zeros((1, 1))], [17], units="degC")
        self.assertEqual(slot_anomaly(value, normal).attrs["units"], "delta_degC")

    def test_each_period_is_matched_to_its_own_slot_whatever_the_year(self):
        value = value_cube([np.full((1, 1), 15.0), np.full((1, 1), 15.0)], ["2022-06-01", "2022-06-11"])
        normal = normal_cube([np.full((1, 1), 10.0), np.full((1, 1), 1.0)], [16, 17])
        anomaly = slot_anomaly(value, normal)
        self.assertEqual(anomaly.values[:, 0, 0].tolist(), [5.0, 14.0])
        self.assertEqual(list(anomaly.indexes["t"]), list(value.indexes["t"]))

    def test_only_the_matching_normal_is_read(self):
        read = []

        def field(i):
            read.append(i)
            return np.full((1, 1), float(i), dtype="float32")

        steps = [da.from_delayed(dask.delayed(field)(i), shape=(1, 1), dtype="float32") for i in range(1, 37)]
        normal = normal_cube(da.stack(steps), range(1, 37))
        value = value_cube([np.full((1, 1), 20.0)], ["2022-06-11"])
        with dask.config.set(scheduler="synchronous"):
            slot_anomaly(value, normal).compute()
        self.assertEqual(read, [17])

    def test_a_period_whose_slot_has_no_normal_is_refused(self):
        value = value_cube([np.ones((1, 1))], ["2022-07-01"])
        with self.assertRaisesRegex(ValueError, "Dekad 19"):
            slot_anomaly(value, reference_normals())

    def test_a_normal_that_is_no_calendar_normal_is_refused(self):
        value = value_cube([np.ones((1, 1))], ["2022-06-11"])
        with self.assertRaisesRegex(ValueError, "calendar slot"):
            slot_anomaly(value, value)

    def test_a_normal_in_another_unit_is_refused(self):
        value = value_cube([np.ones((1, 1))], ["2022-06-11"])
        with self.assertRaisesRegex(ValueError, "unit"):
            slot_anomaly(value, normal_cube([np.ones((1, 1))], [17], units="cm"))
