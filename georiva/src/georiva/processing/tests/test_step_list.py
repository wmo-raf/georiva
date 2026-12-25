"""A workflow as a list of steps that can be changed (ADR 0066 §24; #1029): read, written back, added to,
moved and removed, the palette, and what does not fit said in words."""

import copy

from django.test import SimpleTestCase

from georiva.processing.workflows import step_list
from georiva.processing.workflows.processes import Group, process_registry
from georiva.processing.workflows.templates import template_catalogue

from .workflow_data import reduce_over_t, slot_anomaly_graph, slot_normal_graph


def _load(node_id="load", **arguments):
    return {"process_id": "load_collection", "arguments": {"id": "", "bands": [], **arguments}}


class ReadingTests(SimpleTestCase):
    def test_core_templates_are_lists_and_are_written_back_as_they_were(self):
        for template in template_catalogue.all():
            if not template.id.startswith("core:") or template.id == "core:relative-anomaly":
                continue
            with self.subTest(template=template.id):
                graph = template.graph()
                self.assertEqual(step_list.build(step_list.parse(graph), graph), graph)

    def test_the_relative_anomaly_is_not_a_list_its_normal_is_read_twice(self):
        with self.assertRaisesMessage(step_list.NotAList, "is read by more than one step"):
            step_list.parse(template_catalogue.get("core:relative-anomaly").graph())

    def test_a_combine_step_holds_its_second_datasets_steps(self):
        steps = step_list.parse(template_catalogue.get("core:anomaly").graph())
        self.assertEqual([s.node_id for s in steps], ["load", "season", "mean", "anomaly"])
        self.assertEqual([s.node_id for s in steps[-1].lane], ["baseline_load", "baseline_season", "normal"])
        self.assertEqual(step_list.numbers(steps)["normal"], "4.3")

    def test_the_test_graphs_are_lists(self):
        for graph in (reduce_over_t(), slot_normal_graph(), slot_anomaly_graph()):
            self.assertEqual(step_list.build(step_list.parse(graph), graph), graph)

    def test_an_empty_graph_is_an_empty_list(self):
        self.assertEqual(step_list.parse({"process_graph": {}}), [])

    def test_a_reduction_over_time_is_named_by_its_reducer(self):
        steps = step_list.parse(reduce_over_t("max"))
        self.assertEqual([s.label for s in steps], ["Load dataset", "Maximum over time"])


class NotAListTests(SimpleTestCase):
    def assertNotAList(self, graph, words):
        with self.assertRaises(step_list.NotAList) as raised:
            step_list.parse(graph)
        self.assertIn(words, str(raised.exception))

    def test_a_step_read_by_two_steps(self):
        graph = {
            "process_graph": {
                "load": _load(),
                "x": {"process_id": "subtract", "arguments": {"x": {"from_node": "load"}, "y": {"from_node": "load"}}},
            }
        }
        graph["process_graph"]["x"]["result"] = True
        self.assertNotAList(graph, "read by more than one step")

    def test_a_step_nothing_reads(self):
        graph = copy.deepcopy(reduce_over_t())
        graph["process_graph"]["spare"] = _load()
        self.assertNotAList(graph, "read by no later step")

    def test_a_formula_of_its_own(self):
        graph = copy.deepcopy(reduce_over_t())
        graph["process_graph"]["reduce"]["arguments"]["reducer"]["process_graph"]["r"]["arguments"]["data"] = 1
        self.assertNotAList(graph, "formula of its own")

    def test_a_process_not_registered(self):
        graph = copy.deepcopy(reduce_over_t())
        graph["process_graph"]["reduce"]["process_id"] = "ndvi"
        self.assertNotAList(graph, "not available")

    def test_two_outputs(self):
        graph = copy.deepcopy(reduce_over_t())
        graph["process_graph"]["load"]["result"] = True
        self.assertNotAList(graph, "2 outputs")


class ChangingTests(SimpleTestCase):
    def test_a_list_is_built_from_nothing(self):
        graph, load = step_list.add({"process_graph": {}}, "load_collection")
        graph, season = step_list.add(graph, "filter_season")
        graph, mean = step_list.add(graph, "reduce:mean")
        nodes = graph["process_graph"]
        self.assertEqual(nodes[load]["arguments"]["temporal_extent"], {"from_parameter": "range"})
        self.assertEqual(nodes[season]["arguments"]["data"], {"from_node": load})
        self.assertEqual(nodes[mean]["arguments"]["data"], {"from_node": season})
        self.assertEqual(nodes[mean]["arguments"]["dimension"], "t")
        self.assertTrue(nodes[mean]["result"])
        self.assertNotIn("result", nodes[season])

    def test_a_load_is_bound_to_what_its_run_mode_gives(self):
        empty = {"process_graph": {}}
        arriving, load = step_list.add(empty, "load_collection", run_mode="per_arrival")
        self.assertEqual(arriving["process_graph"][load]["arguments"]["temporal_extent"], {"from_parameter": "period"})
        per_run, load = step_list.add(empty, "load_collection", run_mode="per_run")
        self.assertEqual(per_run["process_graph"][load]["arguments"]["reference_time"], {"from_parameter": "run"})

    def test_a_step_given_by_the_run_mode_is_bound_to_it(self):
        graph, _load_id = step_list.add({"process_graph": {}}, "load_collection", run_mode="per_run")
        graph, window = step_list.add(graph, "window_statistic", run_mode="per_run")
        self.assertEqual(graph["process_graph"][window]["arguments"]["window"], {"from_parameter": "window"})

    def test_a_total_over_a_window_follows_the_products_lookback(self):
        graph, _load_id = step_list.add({"process_graph": {}}, "load_collection", run_mode="per_arrival")
        graph, total = step_list.add(graph, "rolling_sum", run_mode="per_arrival")
        self.assertEqual(graph["process_graph"][total]["arguments"]["size"], {"from_parameter": "lookback"})
        found = step_list.problems(step_list.parse(graph), arguments={"lookback": 3})
        self.assertEqual([p for p in found if p.node_id == total], [])

    def test_a_total_over_another_window_than_the_lookback_does_not_fit(self):
        graph, _load_id = step_list.add({"process_graph": {}}, "load_collection", run_mode="per_arrival")
        graph, total = step_list.add(graph, "rolling_sum", run_mode="per_arrival")
        graph["process_graph"][total]["arguments"]["size"] = 3
        found = step_list.problems(step_list.parse(graph), arguments={}, run_mode="per_arrival")
        self.assertIn(
            step_list.Problem(
                "Totals over a window adds up 3 periods, but each output reads 1 period of its data: "
                "make them one lookback, on When it runs.",
                total,
            ),
            found,
        )
        found = step_list.problems(step_list.parse(graph), arguments={"lookback": 3})
        self.assertEqual([p for p in found if p.node_id == total], [])

    def test_a_step_is_inserted_after_another_and_the_list_rewired(self):
        graph = reduce_over_t()
        graph, season = step_list.add(graph, "filter_season", at=1)
        nodes = graph["process_graph"]
        self.assertEqual(nodes[season]["arguments"]["data"], {"from_node": "load"})
        self.assertEqual(nodes["reduce"]["arguments"]["data"], {"from_node": season})

    def test_moving_and_removing(self):
        graph, season = step_list.add(reduce_over_t(), "filter_season", at=1)
        moved = step_list.move(graph, season, up=False)
        self.assertEqual([s.node_id for s in step_list.parse(moved)], ["load", "reduce", season])
        self.assertTrue(moved["process_graph"][season]["result"])
        removed = step_list.remove(moved, "reduce")
        self.assertEqual([s.node_id for s in step_list.parse(removed)], ["load", season])
        self.assertEqual(removed["process_graph"][season]["arguments"]["data"], {"from_node": "load"})

    def test_a_load_stays_first(self):
        graph, season = step_list.add(reduce_over_t(), "filter_season", at=1)
        with self.assertRaisesMessage(step_list.StepRefused, "stays first"):
            step_list.move(graph, season, up=True)
        with self.assertRaisesMessage(step_list.StepRefused, "stays first"):
            step_list.move(graph, "load", up=False)
        with self.assertRaisesMessage(step_list.StepRefused, "already has its data"):
            step_list.add(graph, "load_collection", at=0)
        with self.assertRaisesMessage(step_list.StepRefused, "add Load dataset first"):
            step_list.add({"process_graph": {}}, "filter_season")

    def test_a_combine_steps_lane_is_changed_the_same_way(self):
        graph, subtract = step_list.add(reduce_over_t(), "subtract")
        graph, second = step_list.add(graph, "load_collection", lane_key=subtract)
        graph, mean = step_list.add(graph, "reduce:mean", lane_key=subtract)
        steps = step_list.parse(graph)
        self.assertEqual([s.node_id for s in steps[-1].lane], [second, mean])
        self.assertEqual(graph["process_graph"][subtract]["arguments"]["y"], {"from_node": mean})
        graph = step_list.remove(graph, mean)
        self.assertEqual(graph["process_graph"][subtract]["arguments"]["y"], {"from_node": second})
        graph = step_list.remove(graph, subtract)
        self.assertEqual([s.node_id for s in step_list.parse(graph)], ["load", "reduce"])
        self.assertNotIn(second, graph["process_graph"])

    def test_areas_are_not_added_where_a_field_is_taken(self):
        graph, _areas = step_list.add(reduce_over_t(), "contour_areas")
        with self.assertRaisesMessage(step_list.StepRefused, "gives areas"):
            step_list.add(graph, "filter_season")
        with self.assertRaisesMessage(step_list.StepRefused, "takes areas"):
            step_list.add(reduce_over_t(), "clean_polygons")


class PaletteTests(SimpleTestCase):
    def test_about_twenty_processes_in_plain_language_by_group(self):
        offered = step_list.palette()
        self.assertGreaterEqual(len(offered), 15)
        self.assertEqual(
            [g for g in Group if any(e.group == g for e in offered)],
            [Group.LOAD, Group.TIME, Group.CLIMATE, Group.ARITHMETIC, Group.AREAS],
        )
        labels = {e.key: e.label for e in offered}
        self.assertEqual(labels["load_collection"], "Load dataset")
        self.assertEqual(labels["deaccumulate"], "Undo running total")
        self.assertEqual(labels["reduce:mean"], "Mean over time")
        self.assertNotIn("reduce_dimension", labels)

    def test_a_process_out_of_the_palette_runs_but_is_not_offered(self):
        self.assertIsNotNone(process_registry.get("reduce_dimension"))
        self.assertIsNone(step_list.palette_entry("reduce_dimension"))


class AdviceTests(SimpleTestCase):
    """What a step does that a person may not expect, said without refusing it."""

    def advice(self, outline=None, arguments=None, **sizes):
        graph, areas = step_list.add(reduce_over_t(), "contour_areas")
        graph, clean = step_list.add(graph, "clean_polygons")
        nodes = graph["process_graph"]
        if outline is not None:
            nodes[areas]["arguments"]["outline"] = outline
        nodes[clean]["arguments"].update(sizes)
        found = step_list.advice(step_list.parse(graph), arguments)
        self.assertTrue(all(advice.node_id == clean for advice in found))
        return [advice.message for advice in found]

    def test_a_clean_up_that_changes_whole_cells_says_so(self):
        for size in ("close_km", "min_area_km2", "simplify_km"):
            with self.subTest(size):
                (message,) = self.advice("cells", **{size: 10})
                self.assertIn("Set them to 0", message)

    def test_nothing_is_said_of_smooth_areas_or_of_sizes_at_0(self):
        self.assertEqual(self.advice(close_km=10), [])
        self.assertEqual(self.advice("smooth", close_km=10), [])
        self.assertEqual(self.advice("cells"), [])
        self.assertEqual(self.advice("cells", close_km=0, min_area_km2=0, simplify_km=0), [])

    def test_values_kept_as_the_products_arguments_count_one_or_several(self):
        size, outline = {"from_parameter": "close_km"}, {"from_parameter": "outline"}
        self.assertEqual(len(self.advice("cells", {"close_km": 10}, close_km=size)), 1)
        self.assertEqual(self.advice("cells", {"close_km": 0}, close_km=size), [])
        several = {"close_km": [0, 10], "outline": ["smooth", "cells"]}
        self.assertEqual(len(self.advice(outline, several, close_km=size)), 1)

    def test_it_is_not_a_problem(self):
        graph, areas = step_list.add(reduce_over_t(), "contour_areas")
        graph, clean = step_list.add(graph, "clean_polygons")
        before = step_list.problems(step_list.parse(graph))
        graph["process_graph"][areas]["arguments"]["outline"] = "cells"
        graph["process_graph"][clean]["arguments"]["close_km"] = 10
        self.assertEqual(step_list.problems(step_list.parse(graph)), before)


class ProblemTests(SimpleTestCase):
    def messages(self, graph, **kwargs):
        return [p.message for p in step_list.problems(step_list.parse(graph), **kwargs)]

    def test_an_empty_list_starts_with_a_load(self):
        self.assertEqual(self.messages({"process_graph": {}}), ["There are no steps yet: start with Load dataset."])

    def test_a_step_without_data(self):
        graph = step_list.remove(reduce_over_t(), "load")
        self.assertIn("Mean over time needs data before it: add Load dataset first.", self.messages(graph))

    def test_a_dataset_and_a_value_not_chosen(self):
        graph, _areas = step_list.add({"process_graph": {}}, "load_collection")
        graph, _areas = step_list.add(graph, "contour_areas")
        found = self.messages(graph, arguments={"range": ["2026-01-01", "2026-02-01"]})
        self.assertIn("Choose the dataset Load dataset reads.", found)
        self.assertIn("Choose levels for Areas above or below thresholds.", found)

    def test_a_template_parameter_with_no_value(self):
        graph = template_catalogue.get("core:anomaly").graph()
        self.assertIn("Choose time for Load dataset.", self.messages(graph, arguments={"season": "annual"}))
        found = self.messages(graph, arguments={"season": "annual", "baseline": ["1991", "2021"]})
        self.assertFalse([m for m in found if "time" in m])

    def test_a_combine_step_without_its_second_dataset(self):
        graph, _subtract = step_list.add(reduce_over_t(), "subtract")
        self.assertIn(
            "Subtract combines with a second dataset: add its steps, starting with Load dataset.",
            self.messages(graph),
        )

    def combined(self, **given):
        """A subtraction whose sides are ``given``, a number or what the load gives."""
        load = _load(id="models/daily", bands=["t2m"])
        subtract = {"process_id": "subtract", "arguments": given, "result": True}
        return {"process_graph": {"load": load, "less": subtract}}

    def test_a_number_on_either_side_is_given_and_needs_no_dataset(self):
        """#1078: ``field - 273.15`` and ``100 - field`` run, so they fit."""
        field = {"from_node": "load"}
        self.assertEqual(self.messages(self.combined(x=field, y=273.15)), [])
        self.assertEqual(self.messages(self.combined(x=100, y=field)), [])
        named = self.combined(x=field, y={"from_parameter": "offset"})
        self.assertEqual(self.messages(named, arguments={"offset": 0}), [])
        self.assertTrue(self.messages(named, arguments={}))

    def test_what_is_no_number_is_not_given(self):
        for value in (True, "ten", None):
            with self.subTest(value=value):
                self.assertTrue(self.messages(self.combined(x={"from_node": "load"}, y=value)))

    def test_a_number_is_no_normal(self):
        """Only an arithmetic takes a number where a dataset may be."""
        graph = self.combined(data={"from_node": "load"}, normal=5)
        graph["process_graph"]["less"]["process_id"] = "slot_anomaly"
        self.assertEqual(
            self.messages(graph),
            ["Anomaly against a normal combines with a second dataset: add its steps, starting with Load dataset."],
        )

    def test_a_number_is_kept_when_the_list_is_written_back(self):
        for graph in (
            self.combined(x={"from_node": "load"}, y=273.15),
            self.combined(x=100, y={"from_node": "load"}),
        ):
            built = step_list.build(step_list.parse(graph), graph)
            self.assertEqual(built["process_graph"], graph["process_graph"])

    def test_areas_where_a_field_is_taken_and_a_field_where_areas_are(self):
        graph, _areas = step_list.add(reduce_over_t(), "contour_areas")
        graph, clean = step_list.add(graph, "clean_polygons")
        graph = step_list.move(graph, clean, up=True)
        found = self.messages(graph, arguments={"levels": [1]})
        self.assertIn("Clean up polygons takes areas: add Areas above or below thresholds before it.", found)
        self.assertIn(
            "Areas above or below thresholds takes a field, and step 3, Clean up polygons, gives areas.", found
        )
