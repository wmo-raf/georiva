from georiva.processing.workflows.templates import ProductTemplate, TemplateInput, workflow_file

TEMPLATES = [
    ProductTemplate(
        id="test-plugin:maximum",
        name="Maximum over a range",
        summary="The highest value each place had over a range of time.",
        workflow=workflow_file(__file__, "maximum.json"),
        inputs=[TemplateInput("load", "Data")],
    ),
    # Takes an id core already has: refused, and the plugin's other templates kept.
    ProductTemplate(
        id="core:mean-over-range",
        name="Not core's mean",
        summary="",
        workflow={"process_graph": {}},
        inputs=[],
    ),
]
