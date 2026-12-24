"""A derived product's preview: one unit, up to any step, drawn for a map (ADR 0066 §25; #1022).

It runs on ``georiva-processing``, writes to the ``previews`` bucket only — no Item,
no lineage, no run — at most 512 cells wide unless told otherwise, saying so, and
is cached by the graph's digest up to the step, the arguments and the unit.
"""

import shutil
import tempfile
from unittest import mock

import numpy as np
from django.conf import settings
from django.test import override_settings

from georiva.core.models import Collection, Item
from georiva.core.storage import storage
from georiva.processing import previews, products
from georiva.processing.models import DerivationLink, DerivationRun
from georiva.processing.tasks import preview_task

from .workflow_data import (
    BASELINE_RANGE,
    DEKAD_16,
    MAX_DEGC,
    MEAN_DEGC,
    RANGE,
    PublishedDailyTemperature,
    PublishedDekadalRainfall,
    reduce_over_t,
    slot_normal_graph,
)


def use_previews_bucket(case):
    """Give ``case`` a ``previews`` bucket of its own, on disk, for the length of the test."""
    case.previews_dir = tempfile.mkdtemp()
    case.addCleanup(shutil.rmtree, case.previews_dir, ignore_errors=True)
    override = override_settings(
        STORAGES={
            **settings.STORAGES,
            "georiva-previews": {
                "BACKEND": "django.core.files.storage.FileSystemStorage",
                "OPTIONS": {"location": case.previews_dir},
            },
        }
    )
    override.enable()
    case.addCleanup(override.disable)
    storage.forget_buckets()


def made(product, unit, step=None):
    """``product``'s preview of ``unit`` up to ``step``, asked for and made where it is queued."""
    with mock.patch.object(preview_task, "delay", side_effect=lambda **kw: preview_task.apply(kwargs=kw)):
        previews.request(product, unit, step)
    return previews.find(product, unit, step)


class PreviewTestCase(PublishedDailyTemperature):
    def setUp(self):
        super().setUp()
        use_previews_bucket(self)
        self.product = products.new_product(
            organisation=self.organisation,
            name="Mean temperature",
            slug="t2m-mean",
            graph=reduce_over_t("mean"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )
        self.unit = products.units(self.product)[0]

    def preview(self, product=None, step=None):
        """The preview, asked for and made where it is queued."""
        return made(product or self.product, self.unit, step)


class PreviewTests(PreviewTestCase):
    def test_it_draws_one_unit_with_its_value_range_and_unit(self):
        found = self.preview()

        self.assertEqual(found.state, previews.DONE)
        self.assertAlmostEqual(found.facts["min"], float(MEAN_DEGC[0, 0]), places=4)
        self.assertAlmostEqual(found.facts["max"], float(MEAN_DEGC[0, 0]), places=4)
        self.assertEqual(found.facts["unit"], "degC")
        self.assertTrue(previews.read_image(found).startswith(b"\x89PNG"))
        (west, north), _, (east, south), _ = found.facts["corners"]
        self.assertAlmostEqual(west, 30.0, places=3)
        self.assertAlmostEqual(east, 35.0, places=3)
        self.assertAlmostEqual(north, 2.0, places=2)
        self.assertAlmostEqual(south, -2.0, places=2)

    def test_it_creates_no_item_no_lineage_and_no_run(self):
        items = Item.objects.count()

        self.preview()

        self.assertEqual(Item.objects.count(), items)
        self.assertFalse(DerivationRun.objects.exists())
        self.assertFalse(DerivationLink.objects.exists())
        self.assertFalse(Collection.objects.filter(slug="t2m-mean").exists())

    def test_it_is_kept_under_the_organisation_in_the_previews_bucket(self):
        found = self.preview()

        self.assertEqual(found.image_path, f"kenya/previews/{found.key}.png")
        self.assertTrue(storage.previews.exists(found.image_path))

    def test_it_is_made_once_and_then_found(self):
        self.preview()

        with mock.patch.object(preview_task, "delay") as delay:
            found = previews.request(self.product, self.unit)

        delay.assert_not_called()
        self.assertEqual(found.state, previews.DONE)

    def test_it_runs_on_its_own_queue_never_behind_a_backfill(self):
        self.assertEqual(preview_task.queue, "georiva-previews")

    def test_it_reads_at_most_512_cells_wide_by_default_and_says_whether_that_reduced_it(self):
        found = self.preview()

        self.assertEqual((found.facts["max_width"], found.facts["full_width"], found.facts["reduced"]), (512, 5, False))

    @override_settings(GEORIVA_PREVIEW_MAX_WIDTH=2)
    def test_a_wider_field_is_read_reduced_and_it_says_so(self):
        found = self.preview()

        self.assertEqual((found.facts["full_width"], found.facts["reduced"]), (5, True))
        self.assertLessEqual(found.facts["width"], 2)
        self.assertAlmostEqual(found.facts["min"], float(MEAN_DEGC[0, 0]), places=4)

    def test_it_previews_up_to_a_step(self):
        found = self.preview(step="load")

        self.assertEqual(found.state, previews.DONE)
        self.assertEqual(found.facts["times"], 3)

    def test_a_live_product_is_previewed_as_its_draft(self):
        products.publish(self.product)
        products.edit(self.product, graph=reduce_over_t("max", units="degC"))

        found = self.preview()

        self.assertAlmostEqual(found.facts["max"], float(np.nanmax(MAX_DEGC)), places=4)

    def test_a_preview_that_fails_says_why(self):
        products.edit(self.product, arguments={"range": ["2027-01-01T00:00:00Z", "2027-02-01T00:00:00Z"]})

        found = self.preview()

        self.assertEqual(found.state, previews.FAILED)
        self.assertIn("Nothing to load", found.facts["error"])

    def test_a_picture_that_cannot_be_kept_is_a_failure_said_not_a_preview_still_computing(self):
        bucket = type(storage.previews)
        put = bucket.put

        def full(this, path, content, *args, **kwargs):
            if path.endswith(".png"):
                raise OSError("No space left on the storage")
            return put(this, path, content, *args, **kwargs)

        with mock.patch.object(bucket, "put", full):
            found = self.preview()

        self.assertEqual(found.state, previews.FAILED)
        self.assertIn("No space left", found.facts["error"])


class RefusedPreviewTests(PreviewTestCase):
    """A preview the queue or storage refuses says why at once: nothing is coming that its page could wait for."""

    def refusing(self, allowed=0):
        """The previews bucket takes ``allowed`` more objects, then no more."""
        bucket = type(storage.previews)
        put, taken = bucket.put, []

        def full(this, path, content, *args, **kwargs):
            taken.append(path)
            if len(taken) > allowed:
                raise OSError("No space left on the storage")
            return put(this, path, content, *args, **kwargs)

        return mock.patch.object(bucket, "put", full)

    def assert_failed(self, found, why):
        self.assertEqual(found.state, previews.FAILED)
        self.assertIn(why, found.facts["error"])
        self.assertEqual(previews.states(self.product, self.unit, [None]), {None: previews.FAILED})

    def test_one_that_cannot_be_queued(self):
        with mock.patch.object(preview_task, "delay", side_effect=ConnectionError("Redis is unreachable")):
            asked = previews.request(self.product, self.unit)

        self.assert_failed(asked, "Redis is unreachable")
        self.assert_failed(previews.find(self.product, self.unit), "Redis is unreachable")
        self.assertEqual(self.preview().state, previews.DONE)

    def test_one_whose_failure_storage_refuses_too(self):
        with self.refusing(allowed=1):
            found = self.preview()

        self.assert_failed(found, "No space left")
        with mock.patch.object(preview_task, "delay"):
            previews.request(self.product, self.unit)
        self.assertEqual(previews.find(self.product, self.unit).state, previews.RUNNING)

    def test_one_storage_refuses_from_the_start(self):
        with self.refusing(), mock.patch.object(preview_task, "delay") as delay:
            previews.request(self.product, self.unit)

        delay.assert_not_called()
        self.assert_failed(previews.find(self.product, self.unit), "No space left")
        self.assertEqual(self.preview().state, previews.DONE)

    def test_the_page_opens_with_the_cache_down(self):
        with mock.patch.object(preview_task, "delay"):
            previews.request(self.product, self.unit)
        with mock.patch("georiva.processing.previews.cache.get", side_effect=ConnectionError("Redis is unreachable")):
            self.assertEqual(previews.find(self.product, self.unit).state, previews.RUNNING)


class PreviewKeyTests(PreviewTestCase):
    def test_the_same_graph_arguments_and_unit_are_the_same_preview(self):
        self.assertEqual(previews.preview_key(self.product, self.unit), previews.preview_key(self.product, self.unit))

    def test_another_step_unit_or_argument_is_another_preview(self):
        key = previews.preview_key(self.product, self.unit)

        self.assertNotEqual(previews.preview_key(self.product, self.unit, "load"), key)
        self.assertNotEqual(previews.preview_key(self.product, {**self.unit, "member": 2}), key)
        products.edit(self.product, arguments={"range": ["2026-01-02T00:00:00Z", "2026-01-04T00:00:00Z"]})
        self.assertNotEqual(previews.preview_key(self.product, self.unit), key)

    def test_a_step_keeps_its_preview_when_only_a_later_step_changes(self):
        graph = reduce_over_t("mean")
        graph["process_graph"]["reduce"].pop("result")
        graph["process_graph"]["less"] = {
            "process_id": "subtract",
            "arguments": {"x": {"from_node": "reduce"}, "y": {"from_parameter": "offset"}},
            "result": True,
        }
        product = products.new_product(
            organisation=self.organisation,
            name="Offset mean",
            slug="t2m-offset",
            graph=graph,
            arguments={"range": RANGE, "offset": 1},
            output_variable="t2m",
        )
        unit = products.units(product)[0]
        before = {step: previews.preview_key(product, unit, step) for step in ("load", "reduce", None)}

        products.edit(product, arguments={"range": RANGE, "offset": 2})

        self.assertEqual(previews.preview_key(product, unit, "load"), before["load"])
        self.assertEqual(previews.preview_key(product, unit, "reduce"), before["reduce"])
        self.assertNotEqual(previews.preview_key(product, unit), before[None])


class MovingBetweenStepsTests(PreviewTestCase):
    def test_moving_between_steps_already_previewed_computes_nothing(self):
        self.preview(step="load")
        self.preview()

        with mock.patch.object(preview_task, "delay") as delay:
            found = [previews.request(self.product, self.unit, step) for step in ("load", None, "load")]

        delay.assert_not_called()
        self.assertEqual([f.state for f in found], [previews.DONE] * 3)
        self.assertEqual(found[0].facts["times"], 3)
        self.assertNotIn("times", found[1].facts)

    def test_each_step_says_whether_it_has_a_preview_yet(self):
        self.preview(step="load")

        states = previews.states(self.product, self.unit, ["load", "reduce"])

        self.assertEqual(states, {"load": previews.DONE, "reduce": previews.MISSING})


class EmptyPreviewTests(PublishedDekadalRainfall):
    """A preview with no value says why, where that is known (#1015's browser check)."""

    def setUp(self):
        super().setUp()
        self.previews_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.previews_dir, ignore_errors=True)
        override = override_settings(
            STORAGES={
                **settings.STORAGES,
                "georiva-previews": {
                    "BACKEND": "django.core.files.storage.FileSystemStorage",
                    "OPTIONS": {"location": self.previews_dir},
                },
            }
        )
        override.enable()
        self.addCleanup(override.disable)
        storage.forget_buckets()

    def make(self, parameters):
        graph = slot_normal_graph()
        graph["process_graph"]["load"]["arguments"]["units"] = "mm"
        return previews.make(organisation=self.organisation, graph=graph, parameters=parameters, key="a" * 64, width=64)

    def test_fewer_years_than_a_normal_needs_are_said(self):
        facts = self.make({"range": BASELINE_RANGE, "slot": DEKAD_16, "min_count": 500})
        self.assertIsNone(facts.get("min"), facts)
        self.assertIn("fewer than the fewest", facts["empty_why"])
        self.assertIn("500", facts["empty_why"])

    def test_no_input_in_range_is_said(self):
        facts = self.make({"range": ["2040-01-01T00:00:00Z", "2041-01-01T00:00:00Z"], "slot": DEKAD_16, "min_count": 1})
        why = facts["empty_why"]
        self.assertIn("nothing from 2040-01-01 to 2040-12-31", why)
