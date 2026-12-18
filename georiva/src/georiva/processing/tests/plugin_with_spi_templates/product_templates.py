"""A plugin offering SPI-3 as two templates: the fit, and the index needing it (ADR 0066 §22; #1028).

The index reads the fit's three bands, one step each, chosen once: ``also``.
"""

from georiva.processing.workflows.templates import Match, ProductTemplate, TemplateInput

from ..workflow_data import spi_fit_graph, spi_graph


def _blank(graph):
    """A template's workflow: its loads name no dataset until a product is made from it, but keep a band."""
    for node in graph["process_graph"].values():
        if node["process_id"] == "load_collection":
            bands = [b for b in node["arguments"].get("bands", []) if b != "rain"]
            node["arguments"].update({"id": "", "bands": bands})
            node["arguments"].pop("units", None)
    return graph


FIT = "test-spi:fit"
SPI = "test-spi:spi-3"
CALIBRATION = ["2001-01-01T00:00:00Z", "2011-01-01T00:00:00Z"]
MONTHS = [{"resolution": "month", "index": m} for m in (6, 7)]

TEMPLATES = [
    ProductTemplate(
        id=FIT,
        name="SPI-3 fit",
        summary="The distribution of 3-month totals, per month of the year.",
        workflow=_blank(spi_fit_graph()),
        inputs=[TemplateInput("load", "Monthly rainfall", match=Match(cadences=("monthly",)))],
        arguments={"range": CALIBRATION, "slot": MONTHS, "lookback": 3},
        variants={"slot": "items"},
        display={"output_variable": "spi-fit", "slug": "spi-3-fit"},
    ),
    ProductTemplate(
        id=SPI,
        name="SPI-3",
        summary="How unusual each month's 3-month total is.",
        workflow=_blank(spi_graph()),
        inputs=[
            TemplateInput("value", "Monthly rainfall", match=Match(cadences=("monthly",))),
            TemplateInput("alpha", "Its fit", made_by=FIT, also=("beta", "prob_zero")),
        ],
        arguments={"lookback": 3},
        run_mode="per_arrival",
        display={"output_variable": "spi", "slug": "spi-3"},
    ),
]
