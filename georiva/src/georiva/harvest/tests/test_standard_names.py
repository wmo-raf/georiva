"""A harvested Variable says what it measures as a CF standard name, so products are suggested for it
(ADR 0066 §19)."""

from django.test import SimpleTestCase, TestCase

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.harvest.models import VariableMapping
from georiva.harvest.setup import FeedPlan, PlannedVariable, provision_harvest_feed
from georiva.harvest.standard_names import fill_standard_names, standard_name_for
from georiva.organisations.testing import make_organisation


class StandardNameForTests(SimpleTestCase):
    def test_well_known_short_names(self):
        cases = {
            "tp": "precipitation_amount",
            "2t": "air_temperature",
            "t2m": "air_temperature",
            "temperature_2m": "air_temperature",
            "2m_temperature": "air_temperature",
            "10u": "eastward_wind",
            "wind_v_10m": "northward_wind",
            "10m_u_component_of_wind": "eastward_wind",
            "msl": "air_pressure_at_mean_sea_level",
            "pressure_reduced_to_mean_sea_level": "air_pressure_at_mean_sea_level",
            "total_precipitation_6hr": "precipitation_amount",
            "forecast/aifs/tp": "precipitation_amount",
            "convective_precipitation_run_total_surface": "convective_precipitation_amount",
            "cp": "convective_precipitation_amount",
            "skin_temperature_surface": "surface_temperature",
            "skt": "surface_temperature",
            "t2": "air_temperature",
            "T2": "air_temperature",
            "lightning_density": "",
            "": "",
        }
        for key, expected in cases.items():
            with self.subTest(key):
                self.assertEqual(standard_name_for(key), expected)

    def test_precipitation_in_a_rate_is_a_flux(self):
        self.assertEqual(standard_name_for("precipitation_surface", unit="kg m-2 s-1"), "precipitation_flux")
        self.assertEqual(standard_name_for("precipitation_surface", unit="kg/m**2/s"), "precipitation_flux")
        self.assertEqual(standard_name_for("precipitation_surface", unit="mm/h"), "precipitation_flux")
        self.assertEqual(standard_name_for("tp", unit="m"), "precipitation_amount")
        self.assertEqual(standard_name_for("cprat", unit="kg m-2 s-1"), "convective_precipitation_flux")

    def test_a_field_that_only_mentions_precipitation_is_no_amount(self):
        names = (
            "precipitation_type_surface",
            "precipitation_probability",
            "precip_quality_flag",
            "rain_fraction",
            "rainfall_percent_of_normal",
            "rainfall_anomaly",
            "precipitation-type",
            "tp_prob_gt_10mm",
            "convective_precipitation_flag",
        )
        for key in names:
            with self.subTest(key):
                self.assertEqual(standard_name_for(key), "")
                self.assertEqual(standard_name_for(key, unit="mm"), "")

    def test_precipitation_in_a_unit_of_something_else_is_no_amount(self):
        for unit in ("%", "1", "dimensionless", "K", "days", "J kg-1 K-1", "m**2"):
            with self.subTest(unit):
                self.assertEqual(standard_name_for("precip", unit=unit), "")
                self.assertEqual(standard_name_for("cp", unit=unit), "")

    def test_a_real_amount_or_rate_keeps_its_name(self):
        amounts = ("mm", "m", "inch", "kg m-2", "kg/m^2", "kg m**-2", "mm/3h", "", "-", "m of water equivalent")
        rates = ("mm/h", "mm/hr", "mm/day", "mm d-1", "mm h**-1", "m s-1", "kg m-2 s-1", "kg/m**2/s")
        keys = ("precipitation_surface", "precip", "total_precipitation_6hr", "rainfall_max", "precipitation_rate")
        for unit in (*amounts, *rates):
            for key in keys:
                with self.subTest(key=key, unit=unit):
                    kind = "flux" if unit in rates else "amount"
                    self.assertEqual(standard_name_for(key, unit=unit), f"precipitation_{kind}")

    def test_what_the_array_declares_comes_first(self):
        self.assertEqual(
            standard_name_for("tp", declared="lwe_thickness_of_precipitation_amount"),
            ("lwe_thickness_of_precipitation_amount"),
        )
        self.assertEqual(standard_name_for("tp", declared="not a CF name"), "precipitation_amount")

    def test_a_vector_of_two_winds_is_their_speed_or_direction(self):
        winds = ("wind_u_10m", "wind_v_10m")
        self.assertEqual(standard_name_for("", transform="vector_magnitude", components=winds), "wind_speed")
        self.assertEqual(standard_name_for("", transform="vector_direction", components=winds), "wind_from_direction")
        self.assertEqual(standard_name_for("", transform="vector_magnitude", components=("a", "b")), "")


class SetupGivesStandardNamesTests(TestCase):
    def setUp(self):
        self.organisation = make_organisation()
        self.mm, _ = Unit.objects.get_or_create(symbol="mm", defaults={"name": "Millimetre"})

    def planned(self, key, **fields):
        return PlannedVariable(asset_key=key, name=key, unit_id=self.mm.pk, value_min=0, value_max=1, **fields)

    def test_each_variable_set_up_gets_the_standard_name_it_declares_or_its_name_says(self):
        provision_harvest_feed(
            self.organisation,
            FeedPlan(
                name="AIFS",
                upstream_url="https://stac.upstream.example/api",
                upstream_collection_id="aifs",
                variables=[
                    self.planned("tp"),
                    self.planned("rain", standard_name="lwe_thickness_of_precipitation_amount"),
                    self.planned("lightning"),
                ],
                new_catalog_name="Forecasts",
            ),
        )
        names = dict(Variable.objects.values_list("slug", "standard_name"))
        self.assertEqual(
            names, {"tp": "precipitation_amount", "rain": "lwe_thickness_of_precipitation_amount", "lightning": ""}
        )


class FillStandardNamesTests(TestCase):
    """What the data migration does to Variables harvested before."""

    def setUp(self):
        from georiva.harvest.models import HarvestFeed

        organisation = make_organisation()
        kelvin, _ = Unit.objects.get_or_create(symbol="K", defaults={"name": "Kelvin"})
        mm, _ = Unit.objects.get_or_create(symbol="mm", defaults={"name": "Millimetre"})
        catalog = Catalog.objects.create(organisation=organisation, name="Forecasts", slug="forecasts")
        self.collection = Collection.objects.create(catalog=catalog, name="GFS", slug="gfs")
        feed = HarvestFeed.objects.create(
            name="GFS",
            catalog=catalog,
            upstream_url="https://stac.upstream.example/api",
            upstream_collection_id="gfs",
        )

        def variable(slug, key=None, **fields):
            made = Variable.objects.create(
                collection=self.collection, slug=slug, name=slug, source_unit=kelvin, unit=kelvin, **fields
            )
            if key:
                VariableMapping.objects.create(feed=feed, asset_key=key, variable=made)
            return made

        self.t2m = variable("t2m", "temperature_2m")
        self.u = variable("u", "wind_u_10m")
        self.v = variable("v", "wind_v_10m")
        self.speed = variable(
            "wind-speed",
            transform_type=Variable.TransformType.VECTOR_MAGNITUDE,
            sources=[
                {"type": "u_component", "value": {"source_name": "wind_u_10m"}},
                {"type": "v_component", "value": {"source_name": "wind_v_10m"}},
            ],
        )
        self.curated = variable("msl", "msl", standard_name="air_pressure")
        self.unknown = variable("cape", "cape_surface")
        other = Collection.objects.create(catalog=catalog, name="Own", slug="own")
        self.not_harvested = Variable.objects.create(
            collection=other, slug="t2m", name="t2m", source_unit=kelvin, unit=kelvin
        )
        # Uploaded: its field in the files is named apart from its slug.
        self.uploaded = Variable.objects.create(
            collection=other,
            slug="precip",
            name="Total precipitation",
            source_unit=mm,
            unit=mm,
            sources=[{"type": "primary", "value": {"source_name": "tp"}}],
        )

    def test_blank_ones_are_filled_and_an_operators_kept(self):
        filled = fill_standard_names(Variable, VariableMapping)
        names = {v.pk: v.standard_name for v in Variable.objects.all()}
        self.assertEqual(names[self.t2m.pk], "air_temperature")
        self.assertEqual(names[self.u.pk], "eastward_wind")
        self.assertEqual(names[self.v.pk], "northward_wind")
        self.assertEqual(names[self.speed.pk], "wind_speed")
        self.assertEqual(names[self.curated.pk], "air_pressure")
        self.assertEqual(names[self.unknown.pk], "")
        # Not harvested — uploaded, or a plugin's that declares none — its name says it as well.
        self.assertEqual(names[self.not_harvested.pk], "air_temperature")
        self.assertEqual(names[self.uploaded.pk], "precipitation_amount")
        self.assertEqual(filled, 6)
        self.assertEqual(fill_standard_names(Variable, VariableMapping), 0)
