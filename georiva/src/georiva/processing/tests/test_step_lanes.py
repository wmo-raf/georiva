"""The read-only step list: a step combining with a second dataset holds that dataset's steps (ADR 0066 §24)."""

from bs4 import BeautifulSoup
from django.template.loader import render_to_string
from django.test import SimpleTestCase

from georiva.processing.views import steps

from .workflow_data import slot_anomaly_graph, slot_normal_graph


class StepLaneTests(SimpleTestCase):
    def cards(self, graph):
        return steps.step_cards(graph, {"relative": [False, True]})

    def test_the_second_dataset_of_a_combine_step_is_its_input_lane(self):
        cards = self.cards(slot_anomaly_graph())
        self.assertEqual([(c.number, c.process_id) for c in cards], [("1", "load_collection"), ("2", "slot_anomaly")])
        (normal,) = cards[1].lane
        self.assertEqual((normal.number, normal.node_id), ("2.1", "normal"))
        self.assertEqual(normal.description, "The normal of every calendar slot")

    def test_the_combine_step_names_its_lane_step(self):
        anomaly = self.cards(slot_anomaly_graph())[1]
        shown = {argument.name: argument.value for argument in anomaly.arguments}
        self.assertEqual((shown["data"], shown["normal"]), ("the result of step 1", "the result of step 2.1"))

    def test_a_chain_has_no_lane(self):
        self.assertEqual([c.lane for c in steps.step_cards(slot_normal_graph(), {})], [[], []])

    def test_every_step_is_listed_once_lanes_included(self):
        every = steps.every_card(self.cards(slot_anomaly_graph()))
        self.assertEqual([c.node_id for c in every], ["value", "anomaly", "normal"])

    def test_the_lane_is_drawn_inside_its_step_card(self):
        html = render_to_string("georivaprocessing/products/_steps.html", {"steps": self.cards(slot_anomaly_graph())})
        soup = BeautifulSoup(html, "html.parser")
        top = soup.find("ol", class_="gr-product-steps").find_all("li", recursive=False)
        self.assertEqual(len(top), 2)
        lane = top[1].select_one(".gr-product-step__lane")
        self.assertIn("2.1", lane.select_one(".gr-product-step__number").text)
        self.assertIn("The normal of every calendar slot", lane.text)
