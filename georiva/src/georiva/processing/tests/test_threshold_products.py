"""Areas above or below thresholds on a forecast run: a ``per_run`` product writing GeoJSON.

ADR 0066 §9, §18, §20; #1024.

``kenya``'s AIFS-like total precipitation (a running total since the run's start, mm)
is made into 24-hour totals, and the areas above 30, 50 and 100 mm drawn for each
day of each closed run. Its first day rains, up to 160 mm at the centre; its second
is dry.
"""

import copy
import json
from datetime import timedelta
from unittest import mock

import numpy as np
from django.core.exceptions import ValidationError
from django.test import SimpleTestCase, override_settings
from shapely import get_num_coordinates
from shapely.geometry import shape

from georiva.core.models import Asset, Item
from georiva.core.storage import storage
from georiva.core.tasks import prune_forecast_items
from georiva.events.context import ensure_context
from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import RunIngestion
from georiva.processing import products
from georiva.processing.models import (
    DerivationLink,
    DerivedProduct,
    ProductOutputPublished,
    ProductOutputRetracted,
)
from georiva.processing.testing import run_queued_unit
from georiva.processing.workflows.templates import template_catalogue

from .workflow_data import RUN_TIME, PublishedForecastRainfall, publish_forecast_run

TEMPLATE = "core:areas-above-or-below-thresholds"


def inline_unit_tasks():
    """Run each product unit task where it is queued, as the processing worker would; the
    units of anything but a product are left out."""
    from georiva.processing.tasks import run_unit_task

    def run_now(**kwargs):
        if kwargs["engine_type"].startswith(DerivedProduct.ORIGIN_PREFIX):
            with ensure_context(actor="test:worker"):
                run_unit_task.apply(kwargs=kwargs)

    return mock.patch.object(run_unit_task, "delay", side_effect=run_now)


class ThresholdProductTestCase(PublishedForecastRainfall):
    def setUp(self):
        super().setUp()
        template = template_catalogue.get(TEMPLATE)
        self.product = products.from_template(
            template,
            organisation=self.organisation,
            name="Heavy rain areas",
            slug="heavy-rain-areas",
            inputs={"load": self.tp},
            arguments={"levels": [30, 50, 100], "holes": False, "days": 2, "min_area_km2": 0, "close_km": 0},
        )

    def start(self):
        with inline_unit_tasks(), ensure_context(actor="test", organisation_id=self.organisation.pk):
            products.start(self.product)
        self.product.refresh_from_db()

    def outputs(self):
        return list(Item.objects.filter(collection=self.product.output_collection).order_by("time"))

    def document(self, item):
        asset = Asset.objects.get(item=item)
        with storage.assets.open(asset.href) as f:
            return asset, json.loads(f.read())


class MadeFromTheTemplateTests(ThresholdProductTestCase):
    """The template reads a day's amounts: a running total since the run's start is undone when the product
    is made, and a day of an amount is its total. Summing the running totals themselves, as AIFS's total
    precipitation was, made a day of up to 1,150 mm where at most 160 mm fell (#1015)."""

    def test_a_running_total_is_undone_and_a_day_is_its_total(self):
        from georiva.processing.workflows import run as workflow

        self.assertIn("deaccumulate", workflow.process_ids(self.product.graph))
        self.assertEqual(self.product.arguments["statistic"], "sum")
        self.assertEqual(products.running_totals(self.product.graph, products.inputs(self.product)), [])
        products.validate(self.product)

    def test_a_temperature_day_is_its_highest_and_nothing_is_undone(self):
        from georiva.core.models import Variable
        from georiva.processing.workflows import run as workflow

        from .workflow_data import unit

        t2m = Variable.objects.create(
            collection=self.forecast,
            name="2 m temperature",
            slug="t2m",
            source_unit=unit("°C"),
            unit=unit("°C"),
            standard_name="air_temperature",
        )
        made = products.from_template(
            template_catalogue.get(TEMPLATE),
            organisation=self.organisation,
            name="Hot areas",
            slug="hot-areas",
            inputs={"load": t2m},
            arguments={"levels": [35]},
        )
        self.assertEqual(made.arguments["statistic"], "max")
        self.assertNotIn("deaccumulate", workflow.process_ids(made.graph))

    def test_a_product_that_has_made_nothing_offers_no_shapes(self):
        self.assertEqual(products.shapes_made_from(self.forecast), [])

    def test_what_the_person_gives_wins(self):
        made = products.from_template(
            template_catalogue.get(TEMPLATE),
            organisation=self.organisation,
            name="Wettest steps",
            slug="wettest-steps",
            inputs={"load": self.tp},
            arguments={"levels": [10], "statistic": "max"},
        )
        self.assertEqual(made.arguments["statistic"], "max")


class ATotalThatResetsTests(ThresholdProductTestCase):
    """Rain that starts again every so many hours, as NOAA's GFS writes it (#1037): each day's total is
    what fell that day. Read as each step's own rain, a cell of ~156 mm a day counted ~627."""

    def setUp(self):
        super().setUp()
        from georiva.core.models import Collection, Variable

        from .workflow_data import publish_forecast_run, unit

        self.resetting = Collection.objects.create(
            catalog=self.ecmwf, name="Resetting rain", slug="resetting", is_forecast=True
        )
        self.rain = Variable.objects.create(
            collection=self.resetting,
            name="Rain",
            slug="rain",
            source_unit=unit("mm"),
            unit=unit("mm"),
            standard_name="precipitation_amount",
            time_statistic="sum",
            statistic_window="since_reset",
            statistic_reset_hours=12,
            value_min=0.0,
            value_max=1000.0,
        )
        self.run, _items = publish_forecast_run(self.materializer, self.resetting, self.rain, reset_hours=12)
        self.run.close(RunIngestion.Closer.MANUAL)

    def make(self, levels):
        self.product = products.from_template(
            template_catalogue.get(TEMPLATE),
            organisation=self.organisation,
            name="Resetting rain areas",
            slug="resetting-rain-areas",
            inputs={"load": self.rain},
            arguments={"levels": levels, "holes": False, "days": 2, "min_area_km2": 0, "close_km": 0},
        )

    def test_a_day_is_what_fell_in_it(self):
        # 160 mm falls at the centre on the first day; its steps' totals add up to 240.
        self.make([100, 200])
        products.validate(self.product)
        self.start()

        first, second = (self.document(item)[1]["features"] for item in self.outputs())
        areas = {f["properties"]["level"]: shape(f["geometry"]) for f in first}
        self.assertFalse(areas[100].is_empty)
        self.assertTrue(200 not in areas or areas[200].is_empty)
        self.assertTrue(all(shape(f["geometry"]).is_empty for f in second))

    def test_the_builder_says_to_undo_it(self):
        self.make([100])
        graph = products.read_variable(template_catalogue.get(TEMPLATE).workflow, "load", self.organisation, self.rain)
        inputs = products.inputs(self.product)

        self.assertEqual([e.variable for e in products.running_totals(graph, inputs)], [self.rain])
        self.assertEqual(products.running_totals(self.product.graph, inputs), [])

    def test_undoing_one_of_no_forecast_run_is_said_not_to_fit(self):
        from georiva.processing.workflows import step_list

        self.make([100])
        self.resetting.is_forecast = False
        self.resetting.save(update_fields=["is_forecast"])
        found = step_list.problems(
            step_list.parse(self.product.graph),
            arguments=self.product.arguments,
            inputs=products.inputs(self.product),
            run_mode=self.product.run_mode,
        )

        self.assertIn("Undo running total takes a running total", " ".join(p.message for p in found))


class PerRunUnitTests(ThresholdProductTestCase):
    def test_a_unit_per_closed_run_and_day(self):
        self.run.close(RunIngestion.Closer.MANUAL)
        self.assertEqual(
            products.units(self.product),
            [
                {
                    "product": self.product.pk,
                    "run": "2026-03-01T00:00:00Z",
                    "window": ["2026-03-01T00:00:00Z", "2026-03-02T00:00:00Z"],
                },
                {
                    "product": self.product.pk,
                    "run": "2026-03-01T00:00:00Z",
                    "window": ["2026-03-02T00:00:00Z", "2026-03-03T00:00:00Z"],
                },
            ],
        )

    def test_an_open_run_has_no_units(self):
        self.assertEqual(products.units(self.product), [])

    def test_five_days_unless_it_says(self):
        self.run.close(RunIngestion.Closer.MANUAL)
        self.product.arguments.pop("days")
        self.assertEqual(len(products.units(self.product)), 5)

    def test_it_reads_a_forecast(self):
        self.product.graph = products.read_variable(self.product.graph, "load", self.organisation, self.variable)
        with self.assertRaises(ValidationError) as caught:
            products.validate(self.product)
        self.assertIn("A product run per forecast run reads a forecast", " ".join(caught.exception.messages))

    def test_it_names_at_least_one_level(self):
        self.product.arguments["levels"] = []
        with self.assertRaises(ValidationError) as caught:
            products.validate(self.product)
        self.assertIn("Choose levels for Areas above or below thresholds", " ".join(caught.exception.messages))

    def test_it_names_at_least_one_level_whatever_the_shape_of_its_workflow(self):
        # A second reader of the dataset: no longer a list of steps.
        also = {"process_id": "deaccumulate", "arguments": {"data": {"from_node": "load"}}}
        self.product.graph["process_graph"]["also"] = also
        self.product.arguments["levels"] = []
        with self.assertRaises(ValidationError) as caught:
            products.validate(self.product)
        self.assertIn("Choose levels for Areas above or below thresholds", " ".join(caught.exception.messages))


class PerRunOutputTests(ThresholdProductTestCase):
    def setUp(self):
        super().setUp()
        self.run.close(RunIngestion.Closer.MANUAL)
        self.start()

    def test_an_item_per_day_timed_at_its_end_of_the_run(self):
        self.assertEqual(
            [(i.time, i.reference_time) for i in self.outputs()],
            [(RUN_TIME + timedelta(days=1), RUN_TIME), (RUN_TIME + timedelta(days=2), RUN_TIME)],
        )
        self.assertTrue(self.product.output_collection.is_forecast)

    def test_one_geojson_asset_with_a_feature_per_level_of_valid_polygons(self):
        first = self.outputs()[0]
        asset, document = self.document(first)
        self.assertEqual(asset.format, Asset.Format.GEOJSON)
        self.assertEqual(asset.media_type, "application/geo+json")
        self.assertTrue(asset.href.startswith("kenya/ecmwf/heavy-rain-areas/"))
        self.assertTrue(asset.href.endswith(".geojson"))
        features = document["features"]
        self.assertEqual([f["properties"]["level"] for f in features], [30, 50, 100])
        for feature in features:
            geometry = shape(feature["geometry"])
            self.assertTrue(geometry.is_valid)
            self.assertFalse(geometry.is_empty)
            self.assertTrue(all(not p.interiors for p in geometry.geoms))

    def test_the_collections_extent_holds_items_of_areas_alone(self):
        """No COG is written, so nothing but the engine can say where and when they are (#1074)."""
        collection = self.product.output_collection
        collection.refresh_from_db()
        first, last = self.outputs()
        self.assertEqual((collection.time_start, collection.time_end), (first.time, last.time))
        self.assertIsNotNone(collection.bounds)
        self.assertEqual(collection.bounds, first.bounds)

    def test_its_shapes_are_found_from_the_data_they_outline(self):
        (made,) = products.shapes_made_from(self.forecast)
        self.assertEqual((made.product, made.source_variable), (self.product, self.tp))
        self.assertEqual(made.variable.collection, self.product.output_collection)
        self.assertEqual(products.shapes_made_from(self.product.output_collection), [])

    def test_the_day_total_is_what_fell_that_day(self):
        _, document = self.document(self.outputs()[0])
        # Four steps of up to 40 mm: 160 mm at the centre, more or less as the cells fall.
        self.assertAlmostEqual(document["features"][2]["properties"]["max"], 160, delta=15)

    def test_the_published_event_summarises_each_level(self):
        first, dry = self.outputs()
        summary = ProductOutputPublished.objects.get(produced_item_id=first.pk).output_summary
        self.assertFalse(summary["empty"])
        self.assertEqual([lv["level"] for lv in summary["levels"]], [30, 50, 100])
        for level in summary["levels"]:
            self.assertEqual(level["polygons"], 1)
            self.assertGreater(level["area_km2"], 0)
            self.assertGreaterEqual(level["max"], level["level"])
            self.assertFalse(level["empty"])
        self.assertGreater(summary["levels"][0]["area_km2"], summary["levels"][2]["area_km2"])

    def test_a_dry_day_is_empty(self):
        dry = self.outputs()[1]
        summary = ProductOutputPublished.objects.get(produced_item_id=dry.pk).output_summary
        self.assertTrue(summary["empty"])
        self.assertTrue(all(level["empty"] and level["polygons"] == 0 for level in summary["levels"]))
        _, document = self.document(dry)
        self.assertEqual(len(document["features"]), 3)

    def test_each_day_is_derived_from_its_steps(self):
        first = self.outputs()[0]
        sources = DerivationLink.objects.filter(derived_item=first).values_list("source_item__time", flat=True)
        self.assertEqual(sorted(sources), [RUN_TIME + timedelta(hours=h) for h in (6, 12, 18, 24)])

    def reopened(self):
        """The run, reopened as a late file reopens it."""
        self.run.refresh_from_db()
        self.run._reopen()
        self.run.save()

    def test_publishing_while_a_run_is_reopened_keeps_that_runs_outputs(self):
        made = [item.pk for item in self.outputs()]
        self.reopened()
        products.edit(self.product, arguments={**self.product.arguments, "levels": [40]})

        self.assertEqual(products.plan(self.product).retract, [])
        self.start()

        self.assertEqual([item.pk for item in self.outputs()], made)
        self.run.close(RunIngestion.Closer.MANUAL)
        products.run_units(self.product, dispatch=False)
        _, document = self.document(self.outputs()[0])
        self.assertEqual([f["properties"]["level"] for f in document["features"]], [40])

    def test_a_day_no_longer_made_is_withdrawn_of_a_reopened_run_too(self):
        first, second = self.outputs()
        self.reopened()
        products.edit(self.product, arguments={**self.product.arguments, "days": 1})

        self.assertEqual([unit["window"][1] for unit in products.plan(self.product).retract], ["2026-03-03T00:00:00Z"])
        self.start()

        self.assertEqual([item.pk for item in self.outputs()], [first.pk])

    def test_a_task_queued_for_a_day_no_longer_made_makes_nothing(self):
        first, second = self.outputs()
        queued = products.units(self.product)[1]
        products.edit(self.product, arguments={**self.product.arguments, "days": 1})
        self.start()

        run_queued_unit(engine_type=self.product.engine_type, unit=queued)

        self.assertEqual([item.pk for item in self.outputs()], [first.pk])

    def test_pruning_the_run_retracts_its_areas_and_their_files(self):
        from georiva.core import retention

        outputs = Asset.objects.filter(item__collection=self.product.output_collection)
        hrefs = set(outputs.values_list("href", flat=True))
        deleting = mock.patch("georiva.core.storage.asset_deletion.dispatch")
        with inline_unit_tasks(), deleting as dispatch, self.captureOnCommitCallbacks(execute=True):
            retention.prune(self.forecast, now=RUN_TIME + timedelta(days=3))
        self.assertEqual(self.outputs(), [])
        self.assertEqual(ProductOutputRetracted.objects.filter(product=self.product).count(), 2)
        deleted = {href for call in dispatch.call_args_list for href in call.args[0]}
        self.assertTrue(hrefs)
        self.assertLessEqual(hrefs, deleted)


class ClipTests(ThresholdProductTestCase):
    def test_areas_are_clipped_to_the_output_catalog_boundary_as_vectors(self):
        from django.contrib.gis.geos import GEOSGeometry
        from shapely.geometry import box

        boundary = mock.Mock(geom=GEOSGeometry(box(30.0, 0.0, 30.5, 1.0).wkt), bbox=[30.0, 0.0, 30.5, 1.0])
        self.run.close(RunIngestion.Closer.MANUAL)
        with mock.patch.object(products.engine_adapter, "_catalog_boundary", return_value=boundary):
            self.start()
        _, document = self.document(self.outputs()[0])
        for feature in document["features"]:
            self.assertLessEqual(shape(feature["geometry"]).bounds[2], 30.5 + 1e-9)


class PreviewClipTests(ThresholdProductTestCase):
    """A preview's areas are clipped as the published ones are: to the boundary of the catalog written to."""

    def setUp(self):
        from adminboundarymanager.models import AdminBoundary
        from django.contrib.gis.geos import GEOSGeometry, MultiPolygon

        from .test_product_previews import use_previews_bucket

        super().setUp()
        use_previews_bucket(self)
        self.run.close(RunIngestion.Closer.MANUAL)
        # A triangle over the west: its bounding box reaches farther than it does.
        west = GEOSGeometry("POLYGON((30 0, 30.6 0, 30 1, 30 0))", srid=4326)
        self.boundary = AdminBoundary.objects.create(name_0="West", gid_0="WST", level=0, geom=MultiPolygon(west))
        self.unit = products.units(self.product)[0]

    def clip_to(self, boundary, clip_mode):
        self.catalog = products.create.output_catalog(self.product)
        self.catalog.boundary, self.catalog.clip_mode = boundary, clip_mode
        self.catalog.save()
        self.product = DerivedProduct.objects.get(pk=self.product.pk)

    def preview(self, step=None):
        from .test_product_previews import made

        return made(self.product, self.unit, step)

    def previewed(self):
        from georiva.processing import previews

        found = self.preview()
        self.assertEqual(found.state, previews.DONE, found.facts.get("error"))
        return found, json.loads(previews.read_areas(found))

    def assertPreviewedAsPublished(self, clip_mode):
        whole, _ = self.previewed()
        self.clip_to(self.boundary, clip_mode)
        found, document = self.previewed()
        self.assertFalse(Item.objects.filter(collection__derived_by=self.product.engine_type).exists())
        self.start()
        _, published = self.document(self.outputs()[0])
        self.assertEqual(document, published)
        lowest = published["features"][0]["properties"]["area_km2"]
        self.assertEqual(found.facts["areas"]["levels"][0]["area_km2"], lowest)
        self.assertLess(lowest, whole.facts["areas"]["levels"][0]["area_km2"])

    def test_its_areas_are_the_published_ones_cut_to_the_boundary(self):
        self.assertPreviewedAsPublished("mask")

    def test_its_areas_are_the_published_ones_cut_to_the_bounding_box(self):
        self.assertPreviewedAsPublished("bbox")

    def test_its_areas_are_the_published_ones_in_a_catalog_not_clipped(self):
        """Its clean-up still clips them to the catalog's boundary, as "Clip to the catalog's boundary" says."""
        self.assertPreviewedAsPublished("none")

    def test_an_item_is_placed_where_its_areas_were_clipped_to_a_dry_day_too(self):
        self.clip_to(self.boundary, "mask")
        self.start()
        for item in self.outputs():
            for found, expected in zip(item.bounds, self.boundary.bbox, strict=True):
                self.assertAlmostEqual(found, expected, places=6)

    def test_areas_are_cut_along_a_border_lighter_than_the_boundary(self):
        import math

        from django.contrib.gis.geos import GEOSGeometry, MultiPolygon

        points = 20_000
        turns = [2 * math.pi * n / points for n in range(points)]
        # A circle whose edge wavers by 10 m, as a coast does.
        ring = [((0.4 + 0.0001 * math.sin(997 * t)) * math.cos(t) + 30.5, (0.4) * math.sin(t) + 0.5) for t in turns]
        coast = GEOSGeometry(shape({"type": "Polygon", "coordinates": [[*ring, ring[0]]]}).wkt, srid=4326)
        self.boundary.geom = MultiPolygon(coast)
        self.boundary.save()
        self.clip_to(self.boundary, "mask")

        border = products.engine_adapter.boundary_shape(self.catalog)

        whole = shape(json.loads(self.boundary.geom.geojson))
        self.assertLess(get_num_coordinates(border), points / 50)
        self.assertLess(border.hausdorff_distance(whole), 2 * products.engine_adapter.BORDER_TOLERANCE)

    @override_settings(GEORIVA_PREVIEW_MAX_WIDTH=4)
    def test_a_field_too_wide_to_read_whole_is_read_around_the_boundary(self):
        from georiva.processing.workflows import load

        whole, _ = self.previewed()
        with mock.patch.object(load, "NEAR_MARGIN", 0.0):
            self.clip_to(self.boundary, "mask")
            found, _ = self.previewed()
        self.assertTrue(whole.facts["reduced"])
        self.assertLess(found.facts["full_width"], whole.facts["full_width"])
        west, east = found.facts["corners"][0][0], found.facts["corners"][1][0]
        whole_west, whole_east = whole.facts["corners"][0][0], whole.facts["corners"][1][0]
        self.assertLess(east - west, whole_east - whole_west)

    def test_a_preview_is_drawn_and_its_values_said_within_the_boundary(self):
        whole, _ = self.previewed()
        self.clip_to(self.boundary, "mask")
        found, _ = self.previewed()
        self.assertFalse(found.facts["reduced"])
        self.assertLess(found.facts["width"], whole.facts["width"])

    def test_whole_cells_are_previewed_as_published(self):
        smooth, _ = self.previewed()
        graph = copy.deepcopy(self.product.graph)
        nodes = graph["process_graph"]
        step = next(node for node in nodes.values() if node["process_id"] == "contour_areas")
        step["arguments"]["outline"] = "cells"
        self.product.graph = graph
        self.product.save()
        found, document = self.previewed()
        self.assertNotEqual(found.key, smooth.key)
        self.start()
        _, published = self.document(self.outputs()[0])
        self.assertEqual(document, published)
        self.assertNotEqual(
            published["features"][0]["properties"]["area_km2"], smooth.facts["areas"]["levels"][0]["area_km2"]
        )

    def test_a_step_drawing_areas_before_their_clean_up_is_cut_too(self):
        self.clip_to(self.boundary, "mask")
        nodes = self.product.graph["process_graph"]
        step = next(name for name, node in nodes.items() if node["process_id"] == "contour_areas")
        found = self.preview(step)
        self.assertEqual(found.state, "done", found.facts.get("error"))
        from georiva.processing import previews

        document = json.loads(previews.read_areas(found))
        self.assertLessEqual(shape(document["features"][0]["geometry"]).bounds[2], 30.6 + 1e-9)

    def test_another_boundary_or_way_of_clipping_is_another_preview(self):
        from georiva.processing import previews

        keys = {previews.preview_key(self.product, self.unit)}
        for boundary, clip_mode in ((self.boundary, "mask"), (self.boundary, "bbox"), (self.boundary, "none")):
            self.clip_to(boundary, clip_mode)
            keys.add(previews.preview_key(self.product, self.unit))
        self.assertEqual(len(keys), 4)

    def test_a_catalog_whose_boundary_was_deleted_is_said_not_drawn_whole(self):
        from georiva.processing import previews

        self.clip_to(self.boundary, "mask")
        self.boundary.delete()
        self.product = DerivedProduct.objects.get(pk=self.product.pk)
        found = self.preview()
        self.assertEqual(found.state, previews.FAILED)
        self.assertIn("no longer loaded", found.facts["error"])


class AroundTests(SimpleTestCase):
    """Which cells a preview reads around a boundary."""

    def test_the_cells_from_one_side_to_the_other_and_a_margin_around_in_either_order(self):
        from georiva.processing.workflows.load import NEAR_MARGIN, around

        north_up = np.arange(90, -91, -1.0)
        for coords in (north_up, north_up[::-1]):
            kept = coords[around(coords, -5, 5)]
            self.assertEqual((kept.min(), kept.max()), (-5 - NEAR_MARGIN, 5 + NEAR_MARGIN))

    def test_all_of_them_where_none_is_there(self):
        from georiva.processing.workflows.load import around

        self.assertEqual(around(np.arange(10.0), 50, 60), slice(None))


class RunCloseTests(ThresholdProductTestCase):
    def setUp(self):
        super().setUp()
        self.run.close(RunIngestion.Closer.MANUAL)
        self.start()

    def test_a_closing_run_makes_its_days(self):
        later = RUN_TIME + timedelta(hours=12)
        run, _ = publish_forecast_run(self.materializer, self.forecast, self.tp, run_time=later)
        with inline_unit_tasks(), self.captureOnCommitCallbacks(execute=True):
            run.close(RunIngestion.Closer.MANUAL)
        made = {(i.reference_time, i.time) for i in self.outputs()}
        self.assertIn((later, later + timedelta(days=1)), made)
        self.assertIn((later, later + timedelta(days=2)), made)

    def test_a_paused_product_does_not_run(self):
        products.pause(self.product)
        later = RUN_TIME + timedelta(hours=12)
        run, _ = publish_forecast_run(self.materializer, self.forecast, self.tp, run_time=later)
        with inline_unit_tasks(), self.captureOnCommitCallbacks(execute=True):
            run.close(RunIngestion.Closer.MANUAL)
        self.assertFalse(Item.objects.filter(collection=self.product.output_collection, reference_time=later).exists())


class WindowReadinessTests(ThresholdProductTestCase):
    def test_a_day_past_the_run_is_not_made(self):
        self.product.arguments["days"] = 3
        self.product.save()
        self.run.close(RunIngestion.Closer.MANUAL)
        self.start()
        self.assertEqual(len(self.outputs()), 2)
        self.assertEqual(DerivedProduct.objects.get(pk=self.product.pk).state, DerivedProduct.State.LIVE)


class StoreHarvestedForecastTests(PublishedForecastRainfall):
    """A forecast harvested from an Upstream store (ADR 0044): its Items hold Store assets and no grid of
    their own (no width or height). The grid is the store's, read through ``core.values``."""

    def setUp(self):
        super().setUp()
        from georiva.harvest.testing import LocalStore, StoreArray, StoreVariable

        def running_total(run, step):
            # Rain from the first day only: 0, 15, 30, 45, 60 mm over the grid's middle by 24 h.
            field = np.zeros((4, 8), dtype="float32")
            field[1:3, 2:6] = 15.0 * min(step, 4)
            return field

        self.store = LocalStore(
            self,
            runs=[RUN_TIME],
            leads=[timedelta(hours=h) for h in range(0, 54, 6)],
            arrays=[StoreArray("total_precipitation", values=running_total)],
        )
        harvested = self.store.harvest(
            self.organisation,
            variables={
                "total_precipitation": StoreVariable(
                    "tp", source_unit="mm", time_statistic="sum", statistic_window="run_start"
                )
            },
            catalog_slug="gfs",
        )
        self.collection_harvested = harvested.collection
        self.collection_harvested.is_forecast = True  # as a store harvest of forecast runs marks it
        self.collection_harvested.save(update_fields=["is_forecast"])
        tp = harvested.variables["total_precipitation"]
        self.assertFalse(Item.objects.filter(collection=self.collection_harvested).exclude(width=None).exists())
        self.store_run = RunIngestion.objects.create(collection=self.collection_harvested, reference_time=RUN_TIME)
        self.store_run.close(RunIngestion.Closer.MANUAL)
        product = products.from_template(
            template_catalogue.get(TEMPLATE),
            organisation=self.organisation,
            name="Store rain areas",
            slug="store-rain-areas",
            inputs={"load": tp},
            arguments={"levels": [30, 50], "holes": False, "days": 2, "min_area_km2": 0, "close_km": 0},
        )
        self.store_product = product

    def test_a_store_harvested_forecast_makes_geojson_areas(self):
        with inline_unit_tasks(), ensure_context(actor="test", organisation_id=self.organisation.pk):
            products.start(self.store_product)
        self.store_product.refresh_from_db()
        made = list(Item.objects.filter(collection=self.store_product.output_collection).order_by("time"))
        self.assertEqual([i.time for i in made], [RUN_TIME + timedelta(days=1), RUN_TIME + timedelta(days=2)])
        asset = Asset.objects.get(item=made[0])
        self.assertEqual(asset.format, Asset.Format.GEOJSON)
        with storage.assets.open(asset.href) as f:
            document = json.loads(f.read())
        self.assertEqual([f["properties"]["level"] for f in document["features"]], [30, 50])
        wet = shape(document["features"][1]["geometry"])
        # The middle block of the store's grid (cell centres 25–55 E, -5–5 N), where 60 mm fell.
        self.assertFalse(wet.is_empty)
        west, south, east, north = wet.bounds
        self.assertTrue(20 <= west < 30 and 50 < east <= 60 and -10 <= south < 0 and 0 < north <= 10)

    def test_a_run_that_leaves_the_feeds_rolling_window_leaves_its_outputs(self):
        """#1078: they go when they age out of their own collection, not before."""
        with inline_unit_tasks(), ensure_context(actor="test", organisation_id=self.organisation.pk):
            products.start(self.store_product)
        self.store_product.refresh_from_db()
        output = self.store_product.output_collection
        type(output).objects.filter(pk=output.pk).update(retain_past_forecasts=True)
        HarvestFeed.objects.filter(collection_links__collection=self.collection_harvested).update(rolling_window_days=1)

        with inline_unit_tasks(), self.captureOnCommitCallbacks(execute=True):
            Item.objects.filter(collection=self.collection_harvested).delete()

        self.assertEqual(Item.objects.filter(collection=output).count(), 2)

    def harvested_with(self, **settings):
        """Its days made and kept, then a real harvest of the same store under ``settings``, a newer run beside it."""
        from georiva.harvest.testing import FakeUpstream

        with inline_unit_tasks(), ensure_context(actor="test", organisation_id=self.organisation.pk):
            products.start(self.store_product)
        self.store_product.refresh_from_db()
        self.output = self.store_product.output_collection
        type(self.output).objects.filter(pk=self.output.pk).update(retain_past_forecasts=True)
        self.feed = HarvestFeed.objects.get(collection_links__collection=self.collection_harvested)
        self.upstream = FakeUpstream(self.feed.upstream_collection_id)
        self.upstream.become_store(
            self.feed.store_href,
            {"init_time": None, "lead_time": 9, "latitude": 4, "longitude": 8},
            {"total_precipitation": (("init_time", "lead_time", "latitude", "longitude"), (1, 1, 4, 8))},
        )
        self.upstream.steps_per_run, self.upstream.lead_interval = 9, timedelta(hours=6)
        self.newer = RUN_TIME + timedelta(hours=12)
        for run in (RUN_TIME, self.newer):
            for hours in range(0, 54, 6):
                self.upstream.hold("total_precipitation", run + timedelta(hours=hours), run=run)
        self.settle(**settings)
        self.harvest_and_sweep()

    def settle(self, *, past=True, latest_only=False):
        type(self.output).objects.filter(pk=self.collection_harvested.pk).update(
            retain_past_forecasts=past, retain_latest_run_only=latest_only
        )

    def harvest_and_sweep(self, **kwargs):
        from georiva.harvest.harvester import harvest

        with inline_unit_tasks(), self.captureOnCommitCallbacks(execute=True):
            result = harvest(self.feed, upstream=self.upstream, **kwargs)
        self.assertEqual(result.errors, [])
        self.sweep()

    def sweep(self):
        from georiva.processing.tasks import sweep_derivations

        with inline_unit_tasks(), self.captureOnCommitCallbacks(execute=True):
            sweep_derivations.apply()

    def held(self, run=RUN_TIME):
        return Item.objects.filter(collection=self.collection_harvested, reference_time=run).count()

    def made(self):
        return Item.objects.filter(collection=self.output, reference_time=RUN_TIME).count()

    def test_a_run_its_harvest_drops_for_a_newer_one_leaves_its_outputs(self):
        """#817: *Keep the latest run only* on the harvested forecast is not the product's: its outputs stay."""
        self.harvested_with(latest_only=True)

        self.assertEqual((self.held(), self.held(self.newer) > 0), (0, True))
        self.assertFalse(RunIngestion.objects.filter(reference_time=RUN_TIME, collection=self.collection_harvested))
        self.assertEqual(self.made(), 2)
        self.assertEqual(products.plan(self.store_product).retract, [])

    def test_unticking_latest_run_only_withdraws_nothing_the_harvest_dropped(self):
        self.unticking(latest_only=True)

    def test_ticking_past_forecasts_again_withdraws_nothing_the_harvest_dropped(self):
        self.unticking(past=False)

    def unticking(self, **settings):
        self.harvested_with(**settings)
        self.assertEqual(self.held(), 0)
        self.settle()

        self.sweep()
        self.assertEqual((self.made(), products.plan(self.store_product).retract), (2, []))

        # The store has let go of the run since: it is never back, and the outputs are all there is.
        for hours in range(0, 54, 6):
            self.upstream.release("total_precipitation", RUN_TIME + timedelta(hours=hours), run=RUN_TIME)
        self.harvest_and_sweep()
        self.assertEqual((self.held(), self.made()), (0, 2))
        self.assertEqual(products.plan(self.store_product).retract, [])

    def test_widening_the_window_withdraws_nothing_of_a_run_it_had_left(self):
        self.harvested_with()
        HarvestFeed.objects.filter(pk=self.feed.pk).update(rolling_window_days=1)
        self.feed.refresh_from_db()
        self.harvest_and_sweep()
        self.assertEqual((self.held(), self.made()), (0, 2))
        HarvestFeed.objects.filter(pk=self.feed.pk).update(rolling_window_days=366)

        self.sweep()

        self.assertEqual((self.made(), products.plan(self.store_product).retract), (2, []))

    def test_a_feed_gone_withdraws_nothing_its_harvest_dropped(self):
        self.harvested_with(latest_only=True)
        self.settle()
        HarvestFeed.objects.filter(pk=self.feed.pk).update(catalog=None)
        HarvestFeed.objects.get(pk=self.feed.pk).delete()

        prune_forecast_items()
        self.sweep()

        self.assertEqual((self.made(), products.plan(self.store_product).retract), (2, []))

    def test_an_input_back_and_then_truly_gone_withdraws_them(self):
        self.harvested_with(latest_only=True)
        self.settle()
        self.harvest_and_sweep()
        self.assertEqual((self.held() > 0, self.made()), (True, 2))
        for hours in range(0, 54, 6):
            self.upstream.release("total_precipitation", RUN_TIME + timedelta(hours=hours), run=RUN_TIME)

        self.harvest_and_sweep(recheck=True)

        self.assertEqual((self.held(), self.made()), (0, 0))

    def test_one_an_admin_deletes_after_some_steps_went_for_their_age_withdraws_them(self):
        from georiva.core.item_deletion import delete
        from georiva.harvest.models import HarvestDrop

        self.harvested_with()
        self.variable = self.collection_harvested.variables.get()
        run = {"collection": self.collection_harvested, "reference_time": RUN_TIME}
        HarvestDrop.objects.create(feed=self.feed, steps={str(self.variable.pk): [21600]}, **run)

        with inline_unit_tasks(), self.captureOnCommitCallbacks(execute=True):
            delete(self.collection_harvested, Item.objects.filter(**run))

        self.assertEqual(self.made(), 0)

    def aged_out(self):
        """Its days made, then their run out of the feed's Rolling window, its record with it."""
        from georiva.harvest.runs import forget_aged_out

        self.test_a_run_that_leaves_the_feeds_rolling_window_leaves_its_outputs()
        forget_aged_out(self.collection_harvested, RUN_TIME + timedelta(days=1))
        self.assertFalse(RunIngestion.objects.filter(collection=self.collection_harvested).exists())

    def republish(self, **changes):
        products.edit(self.store_product, **changes)
        planned = products.plan(self.store_product)
        with inline_unit_tasks(), ensure_context(actor="test", organisation_id=self.organisation.pk):
            products.start(self.store_product)
        self.store_product.refresh_from_db()
        found = Item.objects.filter(collection=self.store_product.output_collection).order_by("time")
        return planned, [(item.time - RUN_TIME) // timedelta(days=1) for item in found]

    def test_publishing_a_change_keeps_the_outputs_of_a_run_that_aged_out(self):
        """#1078: the run's record went with it, but they go when they age out of their own collection."""
        from georiva.processing.tasks import sweep_derivations

        self.aged_out()
        planned, days = self.republish(arguments={**self.store_product.arguments, "levels": [40]})

        self.assertEqual((planned.retract, days), ([], [1, 2]))
        with inline_unit_tasks():
            sweep_derivations.apply()
        self.assertEqual(Item.objects.filter(collection=self.store_product.output_collection).count(), 2)

    def test_a_day_no_longer_made_of_a_run_that_aged_out_is_withdrawn(self):
        self.aged_out()
        planned, days = self.republish(arguments={**self.store_product.arguments, "days": 1})

        self.assertEqual((len(planned.retract), days), (1, [1]))

    def test_a_variant_no_longer_made_of_a_run_that_aged_out_is_withdrawn(self):
        from georiva.harvest.runs import forget_aged_out

        both = {**self.store_product.arguments, "direction": ["above", "below"]}
        products.edit(self.store_product, arguments=both, variants={"direction": products.VARIANT_COLLECTIONS})
        with inline_unit_tasks(), ensure_context(actor="test", organisation_id=self.organisation.pk):
            products.start(self.store_product)
        written = products.output_collections(self.store_product)
        made = {c.slug: c.items.count() for c in written}
        self.assertEqual(made, {"store-rain-areas-above": 2, "store-rain-areas-below": 2})
        type(written[0]).objects.filter(pk__in=[c.pk for c in written]).update(retain_past_forecasts=True)
        HarvestFeed.objects.filter(collection_links__collection=self.collection_harvested).update(rolling_window_days=1)
        with inline_unit_tasks(), self.captureOnCommitCallbacks(execute=True):
            Item.objects.filter(collection=self.collection_harvested).delete()
        forget_aged_out(self.collection_harvested, RUN_TIME + timedelta(days=1))

        products.edit(self.store_product, arguments={**both, "direction": ["above"]})
        planned = products.plan(self.store_product)
        products.publish(self.store_product)

        self.assertEqual([unit["direction"] for unit in planned.retract], ["below", "below"])
        left = Item.objects.filter(collection__derived_by=self.store_product.engine_type)
        self.assertEqual([item.collection.slug for item in left], ["store-rain-areas-above"] * 2)

    def test_outputs_of_a_forecast_it_reads_no_more_are_withdrawn(self):
        self.aged_out()
        RunIngestion.objects.filter(collection=self.forecast).delete()
        planned, days = self.republish(
            graph=products.read_variable(self.store_product.graph, "load", self.organisation, self.tp)
        )

        self.assertEqual((len(planned.retract), days), (2, []))

    def test_a_product_of_the_product_keeps_its_outputs_too(self):
        """Its input is what another product makes, whose own outputs of the run have gone as well."""
        from .test_run_chains import window_graph

        def make(slug, graph):
            made = products.new_product(
                organisation=self.organisation,
                name=slug,
                slug=slug,
                graph=graph,
                arguments={"days": 2},
                run_mode=DerivedProduct.RunMode.PER_RUN,
                output_catalog=self.ecmwf,
                output_variable="tp",
            )
            with ensure_context(actor="test", organisation_id=self.organisation.pk):
                products.start(made)
            made.refresh_from_db()
            return made

        catalog = self.collection_harvested.catalog
        source = f"{catalog.slug}/{self.collection_harvested.slug}"
        with inline_unit_tasks():
            first = make("day-total", window_graph(source, "tp", undo=True))
            second = make("day-peak", window_graph("ecmwf/day-total", "tp", statistic="max"))
        output = second.output_collection
        type(output).objects.filter(pk=output.pk).update(retain_past_forecasts=True)
        self.aged_out()
        with inline_unit_tasks(), self.captureOnCommitCallbacks(execute=True):
            Item.objects.filter(collection=first.output_collection).delete()
        self.assertEqual(Item.objects.filter(collection=output).count(), 2)

        products.edit(second, graph=window_graph("ecmwf/day-total", "tp", statistic="min"))
        with inline_unit_tasks(), ensure_context(actor="test", organisation_id=self.organisation.pk):
            products.start(second)

        self.assertEqual(Item.objects.filter(collection=output).count(), 2)

    def test_a_variable_its_store_declares_a_running_total_is_said_to_be_declared_otherwise(self):
        """The dev stack's AIFS total precipitation: its store says a sum since the run's start, its
        Variable says instant (ADR 0062: the Variable decides). Its days would add up running totals."""
        from georiva.harvest.models import VariableMapping

        entry = products.inputs(self.store_product)[0]
        tp = entry.variable
        self.assertEqual(products.declared_otherwise([entry]), [])
        tp.time_statistic, tp.statistic_window = "instant", ""
        tp.save(update_fields=["time_statistic", "statistic_window"])
        VariableMapping.objects.filter(variable=tp).update(store_declared={"statistic": "sum", "window": "run_start"})
        entry = products.inputs(self.store_product)[0]
        ((found, declared),) = products.declared_otherwise([entry])
        self.assertEqual((found.variable.pk, declared.window), (tp.pk, "run_start"))

    def test_its_preview_draws(self):
        from georiva.processing import previews

        unit = products.units(self.store_product)[0]
        with mock.patch.object(previews, "_write"):
            facts = previews.make(
                organisation=self.organisation,
                graph=self.store_product.graph,
                parameters=products.unit_parameters(self.store_product, unit),
                key=previews.preview_key(self.store_product, unit),
                width=previews.max_width(),
            )
        self.assertEqual(facts["state"], previews.DONE, facts.get("error"))
        self.assertEqual([level["level"] for level in facts["areas"]["levels"]], [30, 50])
        # The store's grid is 8 cells wide, though its Items say no width.
        self.assertEqual((facts["full_width"], facts["reduced"]), (8, False))
