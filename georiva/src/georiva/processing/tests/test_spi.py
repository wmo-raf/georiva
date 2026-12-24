"""``spi_fit`` and ``spi``: a drought index from distribution parameters fitted once (ADR 0066 §17, §24; #1028).

The parity reference is xclim computed directly on the same monthly rainfall: its
standardized index with the parameters fitted over the same calibration years, a
gamma distribution with zeros apart (McKee et al., 1993).
"""

import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr
from django.test import SimpleTestCase

from georiva.geoprocessing import slots
from georiva.processing.workflows.climate import BANDS, SPI_PARAMETERS, spi, spi_fit, xclim_stats
from georiva.processing.workflows.time import rolling_sum

#: 1991–2021 monthly: thirty calibration years, and one after them.
TIMES = pd.date_range("1991-01-01", "2021-12-01", freq="MS")
CALIBRATION = TIMES < "2021-01-01"
#: Each month of a season to compute SPI-3 for.
SCALE = 3


def rainfall(seed=7):
    """Monthly rain, mm, 3 x 4: gamma-like everywhere but for a place always dry, one dry about one month
    in three, one never observed, and one missing a month now and then."""
    rng = np.random.default_rng(seed)
    data = rng.gamma(2.0, 40.0, size=(len(TIMES), 3, 4)).astype("float32")
    data[:, 0, 0] = 0.0
    data[rng.random(len(TIMES)) < 0.35, 0, 1] = 0.0
    data[:, 1, 1] = np.nan
    data[::17, 2, 3] = np.nan
    return data


def cube(data, times=TIMES, units="mm"):
    return xr.DataArray(
        data,
        dims=("t", "y", "x"),
        coords={"t": pd.DatetimeIndex(times), "y": np.arange(data.shape[1]), "x": np.arange(data.shape[2])},
        attrs={"units": units},
    )


def month(index):
    return {"resolution": "month", "index": index}


MONTHS = tuple(range(1, 13))


def fitted(totals, months=MONTHS, method="ML"):
    """The fit of each month, as ``load_collection`` gives a fit product's band back: one step per slot."""
    fits = [spi_fit(totals, month(m), method=method) for m in months]
    times = [slots.start(month(m), 1991).replace(tzinfo=None) for m in months]

    def band(name):
        steps = np.stack([np.asarray(f.sel({BANDS: name}).values) for f in fits])
        units = fits[0].attrs["band_units"][name]
        return cube(steps, times, units).assign_coords(slot=("t", list(months))).assign_attrs(slot_resolution="month")

    return {name: band(name) for name in SPI_PARAMETERS}


def xclim_spi(data, method="ML"):
    """SPI-3 by xclim, its parameters fitted over the calibration years: the independent reference."""
    standardized_index = xclim_stats().standardized_index
    pr = xr.DataArray(data.astype("float64"), dims=("time", "y", "x"), coords={"time": TIMES}, attrs={"units": "mm"})
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return standardized_index(
            pr,
            freq=None,
            window=SCALE,
            dist="gamma",
            method=method,
            zero_inflated=True,
            fitkwargs={"floc": 0},
            cal_start="1991-01-01",
            cal_end="2020-12-31",
        ).values


class SpiFitTests(SimpleTestCase):
    def setUp(self):
        self.data = rainfall()
        self.totals = rolling_sum(cube(self.data[CALIBRATION], TIMES[CALIBRATION]), SCALE)

    def test_it_fits_a_gamma_distribution_and_the_share_of_dry_periods_per_place(self):
        fit = spi_fit(self.totals, month(7))
        self.assertEqual(list(fit[BANDS].values), ["alpha", "beta", "prob_zero"])
        self.assertEqual(fit.dims, (BANDS, "y", "x"))
        july = self.totals.isel(t=np.flatnonzero(self.totals.indexes["t"].month == 7)).values
        # The place dry throughout: every period dry, nothing to fit.
        self.assertEqual(float(fit.sel({BANDS: "prob_zero"})[0, 0]), 1.0)
        self.assertTrue(np.isnan(fit.sel({BANDS: "alpha"})[0, 0]))
        # The place never observed has nothing at all.
        self.assertTrue(np.isnan(fit.sel({BANDS: "prob_zero"})[1, 1]))
        # Gamma's mean is alpha x beta: the fit holds about the mean of the wet totals.
        wet = july[:, 2, 2]
        fit_mean = float(fit.sel({BANDS: "alpha"})[2, 2] * fit.sel({BANDS: "beta"})[2, 2])
        self.assertAlmostEqual(fit_mean / float(np.mean(wet)), 1.0, places=2)

    def test_its_scale_is_in_the_datas_unit_and_its_shape_and_share_have_none(self):
        fit = spi_fit(self.totals, month(7))
        self.assertEqual(
            fit.attrs["band_units"], {"alpha": "dimensionless", "beta": "mm", "prob_zero": "dimensionless"}
        )

    def test_a_preview_shows_the_first_parameter_and_says_there_are_three(self):
        from georiva.processing.previews import draw

        facts, picture = draw(spi_fit(self.totals, month(7)))
        self.assertEqual((facts["bands"], facts["unit"]), (["alpha", "beta", "prob_zero"], "dimensionless"))
        self.assertTrue(picture.startswith(b"\x89PNG"))

    def test_fitting_leaves_georivas_unit_conversions_as_they_were(self):
        """Importing xclim swaps pint's application registry for its own, without GeoRiva's units."""
        import pint

        from georiva.core.unit_utils import Conversion

        registry = pint.get_application_registry().get()
        spi_fit(self.totals, month(7))
        self.assertIs(pint.get_application_registry().get(), registry)
        self.assertAlmostEqual(Conversion.between("kg/m**2/s", "mm/h", water=True).scale, 3600.0)

    def test_a_slot_the_data_does_not_hold_is_refused(self):
        with self.assertRaisesMessage(ValueError, "no time step in"):
            spi_fit(cube(self.data[:6], TIMES[:6]), month(7))


def coast(times):
    """Rain over a coast, mm, 4 x 5, as CHIRPS holds it: ocean with no value, a desert where it never rains,
    places where every period holds the same total, one wet period in thirty, and the rest gamma-like."""
    rng = np.random.default_rng(11)
    data = rng.gamma(2.0, 40.0, size=(len(times), 4, 5)).astype("float32")
    data[:, 0, :] = np.nan  # ocean
    data[:, 1, 0] = 0.0  # desert
    data[:, 1, 1] = 5.0  # the same every period
    data[:, 1, 2] = np.float32(0.1)  # the same, a total a hair off itself once summed
    data[:, 1, 3] = 0.0
    data[::40, 1, 3] = 12.0  # wet once in a slot at most
    return data


class SpiFitOnRealShapedDataTests(SimpleTestCase):
    """CHIRPS holds ocean, desert and places where a slot's totals never change: no place stops the fit."""

    def check(self, fit):
        alpha, beta, dry = (fit.sel({BANDS: name}).values for name in SPI_PARAMETERS)
        self.assertTrue(np.isnan(alpha[0]).all() and np.isnan(dry[0]).all(), "ocean has nothing")
        self.assertTrue(np.isnan(alpha[1, 0]))
        self.assertEqual(dry[1, 0], 1.0)
        for place in (1, 2):
            self.assertTrue(np.isnan(alpha[1, place]) and np.isnan(beta[1, place]))
            self.assertEqual(dry[1, place], 0.0)
        self.assertTrue(np.isnan(alpha[1, 3]))
        self.assertTrue(np.isfinite(alpha[2:]).all() and np.isfinite(beta[2:]).all())

    def test_monthly(self):
        totals = rolling_sum(cube(coast(TIMES[CALIBRATION]), TIMES[CALIBRATION]), SCALE)
        for method in ("ML", "APP"):
            for m in MONTHS:
                with self.subTest(method=method, month=m):
                    self.check(spi_fit(totals, month(m), method=method))

    def test_dekadal(self):
        times = pd.DatetimeIndex(
            [pd.Timestamp(year, mon, day) for year in range(1991, 2021) for mon in range(1, 13) for day in (1, 11, 21)]
        )
        totals = rolling_sum(cube(coast(times), times), SCALE)
        for method in ("ML", "APP"):
            for index in (1, 17, 36):
                with self.subTest(method=method, dekad=index):
                    self.check(spi_fit(totals, {"resolution": "dekad", "index": index}, method=method))

    def test_an_index_from_such_a_fit_has_none_where_there_was_no_distribution(self):
        totals = rolling_sum(cube(coast(TIMES), TIMES), SCALE)
        calibration = totals.isel(t=np.flatnonzero(CALIBRATION))
        fits = [spi_fit(calibration, month(m)) for m in MONTHS]
        times = [slots.start(month(m), 1991).replace(tzinfo=None) for m in MONTHS]

        def band(name):
            steps = np.stack([np.asarray(f.sel({BANDS: name}).values) for f in fits])
            return (
                cube(steps, times, fits[0].attrs["band_units"][name])
                .assign_coords(slot=("t", list(MONTHS)))
                .assign_attrs(slot_resolution="month")
            )

        index = spi(totals.isel(t=slice(-12, None)), **{name: band(name) for name in SPI_PARAMETERS}).values
        self.assertTrue(np.isnan(index[:, 0]).all() and np.isnan(index[:, 1, :4]).all())
        self.assertTrue(np.isfinite(index[:, 1, 4]).all() and np.isfinite(index[:, 2:]).all())


class SpiTests(SimpleTestCase):
    def setUp(self):
        self.data = rainfall()
        self.parameters = fitted(rolling_sum(cube(self.data[CALIBRATION], TIMES[CALIBRATION]), SCALE))

    def test_it_matches_xclim_computed_directly(self):
        totals = rolling_sum(cube(self.data), SCALE)
        index = spi(totals, **self.parameters)
        expected = xclim_spi(self.data)
        # Where it never rains, xclim gives every period the top of the scale; GeoRiva gives no index.
        expected[:, 0, 0] = np.nan
        np.testing.assert_allclose(index.values, expected, rtol=1e-4, atol=1e-4, equal_nan=True)
        # Something was computed: wet places, a dry period of the sometimes-dry place.
        self.assertGreater(int(np.isfinite(index.values).sum()), 300)

    def test_it_matches_xclim_with_the_approximate_fit_too(self):
        parameters = fitted(rolling_sum(cube(self.data[CALIBRATION], TIMES[CALIBRATION]), SCALE), method="APP")
        index = spi(rolling_sum(cube(self.data), SCALE), **parameters)
        expected = xclim_spi(self.data, "APP")
        expected[:, 0, 0] = np.nan
        np.testing.assert_allclose(index.values, expected, rtol=1e-4, atol=1e-4, equal_nan=True)

    def test_a_place_where_it_never_rains_has_no_index(self):
        index = spi(rolling_sum(cube(self.data), SCALE), **self.parameters)
        self.assertTrue(np.isnan(index.values[:, 0, 0]).all())

    def test_it_has_no_unit(self):
        index = spi(rolling_sum(cube(self.data), SCALE), **self.parameters)
        self.assertEqual(index.attrs["units"], "dimensionless")

    def test_a_period_whose_slot_has_no_parameters_has_no_index(self):
        """A unit reads its own slot's parameters only: the window's earlier periods have none."""
        july = {name: band.isel(t=[6]) for name, band in self.parameters.items()}
        window = rolling_sum(cube(self.data[-8:-5], TIMES[-8:-5]), SCALE)
        index = spi(window, **july)
        self.assertTrue(np.isnan(index.values[:2]).all())
        self.assertEqual(int(np.isfinite(index.values[2]).sum()), 10)

    def test_a_fit_a_hair_off_the_datas_grid_gives_the_same_index(self):
        totals = rolling_sum(cube(self.data), SCALE)
        moved = {name: band.assign_coords(x=band["x"] + 1e-12) for name, band in self.parameters.items()}
        np.testing.assert_array_equal(spi(totals, **moved).values, spi(totals, **self.parameters).values)

    def test_a_fit_on_another_grid_is_refused(self):
        totals = rolling_sum(cube(self.data), SCALE)
        moved = {name: band.assign_coords(x=band["x"] + 0.5) for name, band in self.parameters.items()}
        with self.assertRaisesRegex(ValueError, "not on one grid"):
            spi(totals, **moved)

    def test_data_in_another_unit_than_the_fit_is_refused(self):
        totals = rolling_sum(cube(self.data / 1000, units="m"), SCALE)
        with self.assertRaisesMessage(ValueError, "one unit"):
            spi(totals, **self.parameters)

    def test_parameters_of_no_calendar_slot_are_refused(self):
        plain = {name: band.drop_vars("slot") for name, band in self.parameters.items()}
        with self.assertRaisesMessage(ValueError, "calendar slot"):
            spi(rolling_sum(cube(self.data), SCALE), **plain)


class SpiFitOnChirpsFailingCellsTests(SimpleTestCase):
    """Real CHIRPS monthly three-month totals, 1991 on, of the places whose fit stopped every place's:
    Saharan totals a hair apart in float32 ("The function value at x=inf is NaN"), a few hundred
    gamma-like places and some ocean (fixtures/chirps_spi_failing_cells.npz, January and July)."""

    FIXTURE = Path(__file__).parent / "fixtures" / "chirps_spi_failing_cells.npz"

    def totals(self, key, month_index):
        fixture = np.load(self.FIXTURE)
        data = fixture[key]
        times = [pd.Timestamp(int(year), month_index, 1) for year in fixture[f"{key}_years"]]
        return cube(data[:, np.newaxis, :], times), fixture[f"{key}_failing"].astype(bool)

    def check(self, key, month_index, method):
        totals, failing = self.totals(key, month_index)
        fit = spi_fit(totals, month(month_index), method=method)
        alpha, beta, dry = (fit.sel({BANDS: name}).values[0] for name in SPI_PARAMETERS)
        values = totals.values[:, 0, :]
        observed = np.isfinite(values).any(axis=0)
        # Every place wet in ten years or more whose wet totals vary by more than a tenth of themselves has a
        # distribution (a shape below MAX_SHAPE); ocean has nothing.
        with np.errstate(all="ignore"):
            wet = np.where(values > 0, values.astype("float64"), np.nan)
            varied = np.nanstd(wet, axis=0) / np.nanmean(wet, axis=0) > 0.12
        gamma_like = ~failing & varied & (np.isfinite(wet).sum(axis=0) >= 10)
        self.assertGreater(gamma_like.sum(), 30)
        self.assertTrue(np.isfinite(alpha[gamma_like]).all() and np.isfinite(beta[gamma_like]).all())
        self.assertTrue(np.isnan(dry[~observed]).all() and np.isnan(alpha[~observed]).all())
        # A distribution given is a distribution: both parameters finite and above nothing, or neither.
        given = np.isfinite(alpha)
        self.assertTrue(np.array_equal(given, np.isfinite(beta)))
        self.assertTrue((alpha[given] > 0).all() and (beta[given] > 0).all())
        self.assertTrue(np.isfinite(dry[observed]).all())

    def test_january_and_july_fit_without_stopping(self):
        for method in ("ML", "APP"):
            for key, month_index in (("m1", 1), ("m7", 7)):
                with self.subTest(method=method, month=month_index):
                    self.check(key, month_index, method)

    def test_totals_a_hair_apart_have_no_distribution(self):
        """A place whose totals differ by less than a thousandth of themselves is no rainfall record."""
        totals, failing = self.totals("m7", 7)
        alpha = spi_fit(totals, month(7)).sel({BANDS: "alpha"}).values[0]
        self.assertTrue(np.isnan(alpha[failing]).all())


class SpiOnChirpsDrySeasonTests(SimpleTestCase):
    """Real CHIRPS monthly June–August totals (fixtures/chirps_spi_dry_season_cells.npz): calibrated on
    1991–2005, the years the dev data holds of the template's baseline, and August 1984 measured against it.

    In the dry season, southern Africa's totals are a trickle a few hundredths of a millimetre to a
    millimetre, nearly the same every year: their gamma fit had a shape near half a million, and every
    1984 total off by a hair read ±8.21 — "below -1.5" swelled to 8.7 million km². ``kind``: 0 such a
    trickle, 1 a place where it rains, 3 ocean."""

    FIXTURE = Path(__file__).parent / "fixtures" / "chirps_spi_dry_season_cells.npz"

    def setUp(self):
        fixture = np.load(self.FIXTURE)
        times = [pd.Timestamp(int(year), 8, 1) for year in fixture["years"]]
        self.totals = cube(fixture["totals"][:, np.newaxis, :], times)
        self.kind = fixture["kind"]

    def index_1984(self, method="ML"):
        calibration = self.totals.isel(t=slice(1, None))
        fit = spi_fit(calibration, month(8), method=method)
        time = [slots.start(month(8), 1991).replace(tzinfo=None)]

        def band(name):
            values = np.asarray(fit.sel({BANDS: name}).values)[np.newaxis]
            return (
                cube(values, time, fit.attrs["band_units"][name])
                .assign_coords(slot=("t", [8]))
                .assign_attrs(slot_resolution="month")
            )

        parameters = {name: band(name) for name in SPI_PARAMETERS}
        return fit, spi(self.totals.isel(t=[0]), **parameters).values[0, 0]

    def test_a_trickle_nearly_the_same_every_year_has_no_distribution(self):
        for method in ("ML", "APP"):
            with self.subTest(method=method):
                fit, index = self.index_1984(method)
                alpha = fit.sel({BANDS: "alpha"}).values[0]
                self.assertTrue(np.isnan(alpha[self.kind == 0]).all())
                self.assertTrue(np.isnan(index[self.kind == 0]).all())

    def test_where_it_rains_the_index_is_a_plausible_one(self):
        for method in ("ML", "APP"):
            with self.subTest(method=method):
                fit, index = self.index_1984(method)
                alpha = fit.sel({BANDS: "alpha"}).values[0]
                rain = self.kind == 1
                self.assertTrue(np.isfinite(alpha[rain]).all())
                self.assertTrue(np.isfinite(index[rain]).all())
                # A drought year outside the calibration reads far out, but never at the end of the scale.
                self.assertLess(np.abs(index[rain]).max(), 7)
                self.assertTrue(np.isnan(index[self.kind == 3]).all())

    def test_no_shape_of_a_fit_is_beyond_a_rainfall_record(self):
        from georiva.processing.workflows.climate import MAX_SHAPE

        fit, _index = self.index_1984()
        alpha = fit.sel({BANDS: "alpha"}).values
        self.assertLessEqual(np.nanmax(alpha), MAX_SHAPE)


class SpiFitFewestWetTotalsTests(SimpleTestCase):
    """A place whose slot was wet in too few calibration years has no distribution: a gamma fitted to a
    handful of totals is no reference to measure a new one against."""

    def totals(self, wet_years):
        rng = np.random.default_rng(3)
        times = pd.date_range("1991-07-01", periods=30, freq="12MS")
        data = np.zeros((30, 1, 3), dtype="float32")
        for place, wet in enumerate(wet_years):
            data[:wet, 0, place] = rng.gamma(4.0, 30.0, size=wet)
        return cube(data, times)

    def test_fewer_wet_totals_than_ten_by_default_have_no_distribution(self):
        fit = spi_fit(self.totals((9, 10, 30)), month(7))
        alpha, dry = fit.sel({BANDS: "alpha"}).values[0], fit.sel({BANDS: "prob_zero"}).values[0]
        self.assertTrue(np.isnan(alpha[0]))
        self.assertTrue(np.isfinite(alpha[1:]).all())
        self.assertAlmostEqual(float(dry[0]), 21 / 30)

    def test_the_fewest_is_an_argument(self):
        fit = spi_fit(self.totals((5, 4, 30)), month(7), min_wet=5)
        alpha = fit.sel({BANDS: "alpha"}).values[0]
        self.assertTrue(np.isfinite(alpha[0]) and np.isnan(alpha[1]))
