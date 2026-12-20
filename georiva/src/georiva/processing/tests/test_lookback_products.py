"""A product run for each arriving period that reads a lookback window, and recompute through lineage
(ADR 0066 §9, §13; #1027).

``kenya`` publishes dekadal rainfall. Its 3-dekad total is run for each dekad as it
arrives, over that dekad and the two before it: a unit is ready once all three are
there, and a dekad arriving makes or refreshes every total it is in. A dekad that is
corrected makes every output made from it stale, and they are made again.
"""

from datetime import UTC, datetime
from unittest import mock

import numpy as np
from django.core.exceptions import ValidationError

from georiva.core import values
from georiva.core.models import Asset, Catalog, Collection, Item, Variable
from georiva.events.context import ensure_context
from georiva.ingestion.domain_signals import items_published
from georiva.processing import products
from georiva.processing.models import DerivationLink, DerivationRun, DerivedProduct
from georiva.processing.workflows import load

from .workflow_data import PublishedDailyTemperature, unit

#: Five dekads in a row: 11 May to 30 June 2024.
DEKADS = [
    datetime(*day, tzinfo=UTC) for day in ((2024, 5, 11), (2024, 5, 21), (2024, 6, 1), (2024, 6, 11), (2024, 6, 21))
]
BOUNDS = [30.0, -1.0, 33.0, 1.0]
#: Dekad n rains n mm everywhere, but for one place that is dry throughout.
FIELDS = [np.full((2, 3), float(n), dtype="float32") for n in range(1, 6)]
for _field in FIELDS:
    _field[0, 0] = 0.0


def total_graph(collection_id="rain/rain-dekadal"):
    """Each arriving dekad's total with the ``lookback`` - 1 dekads before it."""
    return {
        "process_graph": {
            "value": {
                "process_id": "load_collection",
                "arguments": {
                    "id": collection_id,
                    "bands": ["precip"],
                    "temporal_extent": {"from_parameter": "period"},
                },
            },
            "total": {
                "process_id": "rolling_sum",
                "arguments": {"data": {"from_node": "value"}, "size": {"from_parameter": "lookback"}},
                "result": True,
            },
        }
    }


def mean_graph(collection_id="rain/rain-dekadal"):
    """The mean dekad over the product's range."""
    return {
        "process_graph": {
            "load": {
                "process_id": "load_collection",
                "arguments": {
                    "id": collection_id,
                    "bands": ["precip"],
                    "temporal_extent": {"from_parameter": "range"},
                },
            },
            "mean": {
                "process_id": "reduce_dimension",
                "arguments": {
                    "data": {"from_node": "load"},
                    "dimension": "t",
                    "reducer": {
                        "process_graph": {
                            "m": {
                                "process_id": "mean",
                                "arguments": {"data": {"from_parameter": "data"}},
                                "result": True,
                            }
                        }
                    },
                },
                "result": True,
            },
        }
    }


def _run_inline(**kwargs):
    """A product's unit task, run where it is queued; another engine type's is not run."""
    from georiva.processing.tasks import run_unit_task

    if kwargs["engine_type"].startswith(DerivedProduct.ORIGIN_PREFIX):
        with ensure_context(actor="test"):
            return run_unit_task.apply(kwargs=kwargs)
    return None


class LookbackTestCase(PublishedDailyTemperature):
    def setUp(self):
        super().setUp()
        dispatching = mock.patch("georiva.processing.tasks.run_unit_task.delay", side_effect=_run_inline)
        dispatching.start()
        self.addCleanup(dispatching.stop)
        self.rain = Catalog.objects.create(
            organisation=self.organisation, name="Rain", slug="rain", file_format="geotiff"
        )
        self.dekadal = Collection.objects.create(
            catalog=self.rain,
            name="Dekadal rain",
            slug="rain-dekadal",
            time_resolution=Collection.TimeResolution.DEKADAL,
        )
        self.precip = Variable.objects.create(
            collection=self.dekadal,
            name="Precipitation",
            slug="precip",
            source_unit=unit("mm"),
            unit=unit("mm"),
            time_statistic=Variable.TimeStatistic.SUM,
            statistic_window=Variable.StatisticWindow.PRECEDING_INTERVAL,
            value_min=0.0,
            value_max=1000.0,
        )
        self.total = products.new_product(
            organisation=self.organisation,
            name="3-dekad total",
            slug="rain-3-dekad-total",
            graph=total_graph(),
            arguments={"lookback": 3},
            run_mode=DerivedProduct.RunMode.PER_ARRIVAL,
            output_variable="precip",
        )

    def publish(self, n, data=None, *, announce=True):
        """Dekad ``n`` (1-based) published, as ingestion publishes it — again, if it is there already."""
        moment = DEKADS[n - 1]
        data = FIELDS[n - 1] if data is None else data
        item, _ = Item.objects.get_or_create(
            collection=self.dekadal, time=moment, defaults={"bounds": BOUNDS, "width": 3, "height": 2}
        )
        self.materializer.materialize_variable(
            item=item,
            variable=self.precip,
            data=data,
            bounds=BOUNDS,
            crs="EPSG:4326",
            timestamp=moment,
            checksum=f"rain/{moment:%Y%m%d}/{float(np.nansum(data))}",
        )
        if announce:
            with self.captureOnCommitCallbacks(execute=True):
                items_published.send(sender=None, collection=self.dekadal, items=[item])
        return item

    def totals(self):
        return {item.time: item for item in Item.objects.filter(collection__slug="rain-3-dekad-total")}

    def field(self, item):
        return values.field(Asset.objects.get(item=item)).data

    def statuses(self, product=None):
        product = product or self.total
        found = DerivationRun.objects.filter(engine_type=product.engine_type)
        return {load._instant(run.unit_key["period"]): run.status for run in found}


class WindowReadinessTests(LookbackTestCase):
    def test_a_dekad_whose_window_is_whole_is_totalled_over_it(self):
        for n in (1, 2):
            self.publish(n, announce=False)
        products.publish(self.total)
        self.publish(3)
        total = self.totals()[DEKADS[2]]
        np.testing.assert_array_equal(self.field(total), FIELDS[0] + FIELDS[1] + FIELDS[2])
        self.assertEqual(self.field(total)[0, 0], 0.0)
        self.assertEqual(
            set(DerivationLink.objects.filter(derived_item=total).values_list("source_item__time", flat=True)),
            set(DEKADS[:3]),
        )

    def test_a_dekad_without_its_whole_window_waits(self):
        products.publish(self.total)
        self.publish(1)
        self.publish(2)
        self.assertEqual(self.totals(), {})
        self.assertEqual(set(self.statuses().values()), {DerivationRun.Status.NOT_READY})

    def test_a_gap_in_the_window_is_not_filled_by_an_older_dekad(self):
        for n in (1, 2, 4):
            self.publish(n, announce=False)
        products.start(self.total)
        self.assertNotIn(DEKADS[3], self.totals())
        self.assertEqual(self.statuses()[DEKADS[3]], DerivationRun.Status.NOT_READY)

    def test_the_arriving_period_is_the_last_of_its_window(self):
        unit = products.units_for_periods(self.total, [DEKADS[3].isoformat()])[0]
        self.assertEqual(
            products.unit_parameters(self.total, unit)["period"],
            [DEKADS[1].isoformat(), "2024-06-11T00:00:01+00:00"],
        )


class ArrivalRefreshTests(LookbackTestCase):
    def test_an_arrival_makes_every_total_whose_window_it_is_in(self):
        for n in (1, 2, 4, 5):
            self.publish(n, announce=False)
        products.start(self.total)
        self.assertEqual(self.totals(), {})

        self.publish(3)
        totals = self.totals()
        self.assertEqual(sorted(totals), DEKADS[2:])
        np.testing.assert_array_equal(self.field(totals[DEKADS[4]]), FIELDS[2] + FIELDS[3] + FIELDS[4])

    def test_the_units_an_arrival_reaches_are_its_own_and_those_of_the_dekads_after_it_that_are_there(self):
        for n in (1, 2, 3, 5):
            self.publish(n, announce=False)
        third = Item.objects.get(collection=self.dekadal, time=DEKADS[2])
        reached = products.arrival_units(self.total, [third])
        self.assertEqual([unit["period"] for unit in reached], [DEKADS[2].isoformat(), DEKADS[4].isoformat()])

    def test_without_a_lookback_an_arrival_reaches_its_own_unit_only(self):
        for n in (1, 2, 3):
            self.publish(n, announce=False)
        self.total.arguments = {"lookback": 1}
        self.total.save()
        first = Item.objects.get(collection=self.dekadal, time=DEKADS[0])
        reached = products.arrival_units(self.total, [first])
        self.assertEqual([unit["period"] for unit in reached], [DEKADS[0].isoformat()])


class ParkedUnitWakeTests(LookbackTestCase):
    """An arrival wakes the parked units whose window it is in, not every parked unit of the product (#1035).

    The first two dekads' windows reach back past the first dekad there is: they wait for periods
    no arrival after them can bring.
    """

    def looked_at(self, n):
        """The periods whose inputs are resolved while dekad ``n`` is published."""
        from georiva.processing.products.engine_adapter import ProductUnits

        seen = []
        resolve = ProductUnits.resolve_inputs

        def spy(adapter, unit):
            period = (unit or {}).get("period")
            seen.append(load._instant(period) if period else None)
            return resolve(adapter, unit)

        with mock.patch.object(ProductUnits, "resolve_inputs", spy):
            self.publish(n)
        return set(seen)

    def test_an_arrival_does_not_look_again_at_units_whose_window_it_is_not_in(self):
        products.publish(self.total)
        for n in (1, 2, 3):
            self.publish(n)
        self.assertEqual(self.statuses()[DEKADS[0]], DerivationRun.Status.NOT_READY)
        self.assertEqual(self.statuses()[DEKADS[1]], DerivationRun.Status.NOT_READY)

        looked_at = self.looked_at(4)
        self.assertIn(DEKADS[3], looked_at)
        self.assertNotIn(DEKADS[0], looked_at)
        self.assertNotIn(DEKADS[1], looked_at)
        self.assertIn(DEKADS[3], self.totals())

    def test_an_arrival_filling_a_gap_makes_the_parked_units_whose_window_it_completes(self):
        for n in (1, 2, 4, 5):
            self.publish(n, announce=False)
        products.start(self.total)
        self.assertEqual(self.statuses()[DEKADS[4]], DerivationRun.Status.NOT_READY)
        self.publish(3)
        self.assertEqual(sorted(self.totals()), DEKADS[2:])

    def test_a_unit_waiting_for_another_read_of_its_arriving_dataset_is_woken_by_it(self):
        # Each dekad less its mean over a baseline of the last dekad, read from the same dataset.
        graph = total_graph()
        nodes = graph["process_graph"]
        del nodes["total"]
        nodes["baseline"] = {
            **mean_graph()["process_graph"]["load"],
            "arguments": {
                **mean_graph()["process_graph"]["load"]["arguments"],
                "temporal_extent": ["2024-06-21T00:00:00Z", "2024-07-01T00:00:00Z"],
            },
        }
        nodes["normal"] = {**mean_graph()["process_graph"]["mean"], "result": False}
        nodes["normal"]["arguments"] = {**nodes["normal"]["arguments"], "data": {"from_node": "baseline"}}
        nodes["anomaly"] = {
            "process_id": "subtract",
            "arguments": {"x": {"from_node": "value"}, "y": {"from_node": "normal"}},
            "result": True,
        }
        anomaly = products.new_product(
            organisation=self.organisation,
            name="Dekad anomaly",
            slug="rain-anomaly",
            graph=graph,
            arguments={},
            run_mode=DerivedProduct.RunMode.PER_ARRIVAL,
            output_variable="precip",
        )
        products.publish(anomaly)
        self.publish(1)
        self.assertEqual(self.statuses(anomaly)[DEKADS[0]], DerivationRun.Status.NOT_READY)

        self.publish(5)
        made = {item.time: item for item in Item.objects.filter(collection__slug="rain-anomaly")}
        self.assertEqual(sorted(made), [DEKADS[0], DEKADS[4]])
        np.testing.assert_array_equal(self.field(made[DEKADS[0]]), FIELDS[0] - FIELDS[4])

    def test_a_product_reading_the_arriving_dataset_over_a_range_is_woken_by_it(self):
        mean = products.new_product(
            organisation=self.organisation,
            name="Mean dekad",
            slug="rain-mean",
            graph=mean_graph(),
            arguments={"range": ["2024-05-01T00:00:00Z", "2024-07-01T00:00:00Z"]},
            output_variable="precip",
        )
        products.start(mean)
        self.assertFalse(Item.objects.filter(collection__slug="rain-mean").exists())
        self.publish(1)
        (made,) = Item.objects.filter(collection__slug="rain-mean")
        np.testing.assert_array_equal(self.field(made), FIELDS[0])


class LookbackValidationTests(LookbackTestCase):
    def test_a_lookback_is_a_count_of_periods(self):
        for lookback in (0, -2, 1.5, "3", True, 1000):
            with self.subTest(lookback=lookback):
                self.total.arguments = {"lookback": lookback}
                with self.assertRaises(ValidationError):
                    products.validate(self.total)

    def test_a_lookback_needs_periods_it_can_count_back_through(self):
        self.dekadal.time_resolution = ""
        self.dekadal.save()
        with self.assertRaisesMessage(ValidationError, "time resolution"):
            products.validate(self.total)

    def test_a_total_over_another_window_than_its_lookback_is_refused(self):
        self.total.graph["process_graph"]["total"]["arguments"]["size"] = 2
        with self.assertRaisesMessage(ValidationError, "adds up 2 periods, but each output reads 3 periods"):
            products.validate(self.total)

    def test_a_lookback_of_one_needs_no_time_resolution(self):
        self.dekadal.time_resolution = ""
        self.dekadal.save()
        self.total.arguments = {"lookback": 1}
        products.validate(self.total)


class CorrectionTests(LookbackTestCase):
    """Every dekad is there and totalled; then the second is corrected."""

    def setUp(self):
        super().setUp()
        for n in range(1, 6):
            self.publish(n, announce=False)
        products.start(self.total)
        self.before = {time: item.properties["derivation"]["input_hash"] for time, item in self.totals().items()}

    def correct_second_dekad(self):
        self.corrected = FIELDS[1] + 10
        return self.publish(2, self.corrected)

    def test_the_totals_made_from_a_corrected_dekad_are_made_again(self):
        self.correct_second_dekad()
        totals = self.totals()
        np.testing.assert_array_equal(self.field(totals[DEKADS[2]]), FIELDS[0] + self.corrected + FIELDS[2])
        np.testing.assert_array_equal(self.field(totals[DEKADS[3]]), self.corrected + FIELDS[2] + FIELDS[3])

    def test_a_total_not_made_from_it_is_left_alone(self):
        last = self.totals()[DEKADS[4]]
        runs = DerivationRun.objects.filter(produced_item=last)
        attempts = runs.get().attempts
        self.correct_second_dekad()
        self.assertEqual(runs.get().attempts, attempts)
        self.assertEqual(self.totals()[DEKADS[4]].properties["derivation"]["input_hash"], self.before[DEKADS[4]])

    def test_the_outputs_linked_to_a_replaced_item_are_stale_before_they_are_made_again(self):
        second = Item.objects.get(collection=self.dekadal, time=DEKADS[1])
        stale = products.mark_linked_outputs_stale([second])
        self.assertEqual(
            {product.pk: sorted(unit["period"] for unit in units) for product, units in stale},
            {self.total.pk: [DEKADS[2].isoformat(), DEKADS[3].isoformat()]},
        )
        self.assertEqual(
            {time: item.properties["derivation"]["input_hash"] for time, item in self.totals().items()},
            {**self.before, DEKADS[2]: "", DEKADS[3]: ""},
        )

    def test_a_product_of_another_mode_made_from_it_is_made_again_too(self):
        mean = products.new_product(
            organisation=self.organisation,
            name="Mean dekad",
            slug="rain-mean",
            graph=mean_graph(),
            arguments={"range": ["2024-05-01T00:00:00Z", "2024-07-01T00:00:00Z"]},
            output_variable="precip",
        )
        products.start(mean)
        self.correct_second_dekad()
        (made,) = Item.objects.filter(collection__slug="rain-mean")
        expected = np.mean([FIELDS[0], self.corrected, *FIELDS[2:]], axis=0)
        np.testing.assert_allclose(self.field(made), expected, rtol=1e-6)

    def test_a_correction_runs_down_a_chain_of_products(self):
        # The total of the totals: what reads the 3-dekad total is made again when a total is.
        mean = products.new_product(
            organisation=self.organisation,
            name="Mean total",
            slug="rain-mean-total",
            graph=mean_graph("rain/rain-3-dekad-total"),
            arguments={"range": ["2024-05-01T00:00:00Z", "2024-07-01T00:00:00Z"]},
            output_variable="precip",
        )
        products.start(mean)
        self.correct_second_dekad()
        (made,) = Item.objects.filter(collection__slug="rain-mean-total")
        totals = [FIELDS[0] + self.corrected + FIELDS[2], self.corrected + FIELDS[2] + FIELDS[3], sum(FIELDS[2:])]
        expected = np.mean(totals, axis=0)
        np.testing.assert_allclose(self.field(made), expected, rtol=1e-6)

    def test_a_paused_product_is_not_made_again(self):
        products.pause(self.total)
        self.correct_second_dekad()
        self.assertEqual(
            {time: item.properties["derivation"]["input_hash"] for time, item in self.totals().items()}, self.before
        )


class LookbackPreviewTests(LookbackTestCase):
    """A preview of a unit is of its own period, as the engine writes it: the earlier periods of its window
    are what it reads (the SPI preview said "This step still has 3 times; the last is shown")."""

    def test_the_load_step_is_previewed_at_the_units_own_period(self):
        from georiva.processing import previews

        for n in (1, 2, 3):
            self.publish(n, announce=False)
        self.total.arguments = {"lookback": 3}
        unit = {"product": self.total.pk, "period": DEKADS[2].isoformat()}
        graph = total_graph()
        graph["process_graph"]["value"]["arguments"]["units"] = "mm"
        with mock.patch.object(previews, "_write"):
            facts = previews.make(
                organisation=self.organisation,
                graph={"process_graph": {"value": {**graph["process_graph"]["value"], "result": True}}},
                parameters=products.unit_parameters(self.total, unit),
                key="b" * 64,
                width=64,
            )
        self.assertEqual(facts["state"], previews.DONE, facts.get("error"))
        self.assertNotIn("times", facts)
        self.assertEqual(facts["max"], 3.0)


class OutputCadenceTests(LookbackTestCase):
    """A product run per arrival makes a period for each of its input's: its output has the input's
    cadence, and a unit of a product reading it is named as one of the input's ("1984-08-01" was said
    for an areas product reading an SPI, "Aug 1984" everywhere else)."""

    def test_the_output_collection_has_its_inputs_cadence(self):
        for n in (1, 2, 3):
            self.publish(n, announce=False)
        products.start(self.total)
        self.total.refresh_from_db()
        self.assertEqual(self.total.output_collection.time_resolution, Collection.TimeResolution.DEKADAL)

    def test_a_product_reading_an_output_made_without_one_names_its_units_by_the_inputs(self):
        for n in (1, 2, 3):
            self.publish(n, announce=False)
        products.start(self.total)
        self.total.refresh_from_db()
        output = self.total.output_collection
        Collection.objects.filter(pk=output.pk).update(time_resolution="")
        reader = products.new_product(
            organisation=self.organisation,
            name="Reader",
            slug="reader",
            graph=total_graph(f"rain/{output.slug}"),
            arguments={},
            run_mode=DerivedProduct.RunMode.PER_ARRIVAL,
            output_variable="precip",
        )
        title = products.unit_title(reader, {"product": reader.pk, "period": DEKADS[2].isoformat()})
        self.assertEqual(title, "2024 dekad 16")
