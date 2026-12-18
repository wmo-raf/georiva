"""A plugin offering a normal and an anomaly that needs it: a template depending on another (ADR 0066 §22)."""

from georiva.processing.workflows.templates import Match, ProductTemplate, TemplateInput

from ..workflow_data import BASELINE_RANGE, DEKAD_16, DEKAD_17, slot_anomaly_graph, slot_normal_graph


def _blank(graph):
    """A template's workflow: its loads name no dataset until a product is made from it."""
    for node in graph["process_graph"].values():
        if node["process_id"] == "load_collection":
            node["arguments"].update({"id": "", "bands": []})
            node["arguments"].pop("units", None)
    return graph


NORMAL = "test-climate:dekadal-normal"
ANOMALY = "test-climate:dekadal-anomaly"

TEMPLATES = [
    ProductTemplate(
        id=NORMAL,
        name="Dekadal normal",
        summary="The typical rainfall of each dekad over a baseline.",
        workflow=_blank(slot_normal_graph()),
        inputs=[TemplateInput("load", "Dekadal rainfall", match=Match(cadences=("dekadal",)))],
        arguments={"range": BASELINE_RANGE, "slot": [DEKAD_16, DEKAD_17], "min_count": 1},
        variants={"slot": "items"},
        display={"output_variable": "precip", "slug": "dekadal-normal"},
    ),
    ProductTemplate(
        id=ANOMALY,
        name="Dekadal anomaly",
        summary="How each new dekad departs from the normal of its dekad.",
        workflow=_blank(slot_anomaly_graph()),
        inputs=[
            TemplateInput("value", "Dekadal rainfall", match=Match(cadences=("dekadal",))),
            TemplateInput("normal", "Its normal", made_by=NORMAL),
        ],
        arguments={"relative": [False, True]},
        run_mode="per_arrival",
        variants={"relative": "collections"},
        display={"output_variable": "precip", "slug": "dekadal-anomaly"},
    ),
]
