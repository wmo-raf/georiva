"""Core's product templates (ADR 0066 §6): generic, for any dataset, read like a plugin's.

A template tied to one source or downstream format is that plugin's own, in its
``product_templates`` module.
"""

from georiva.processing.workflows.templates import ProductTemplate, TemplateInput, workflow_file

TEMPLATES = [
    ProductTemplate(
        id="core:mean-over-range",
        name="Mean over a range",
        summary=(
            "The average of each place over a range of time you choose: a typical value "
            "to compare a single day, month or season against."
        ),
        workflow=workflow_file(__file__, "workflows/library/mean_over_range.json"),
        inputs=[
            TemplateInput("load", "Data to average", help="One Variable of a collection; its values are averaged."),
        ],
        run_mode="fixed",
    ),
]
