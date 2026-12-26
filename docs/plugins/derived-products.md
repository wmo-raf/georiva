# Derived products from a plugin

A derived product is something an organisation makes from published data: a normal, an anomaly against it, the
areas above a threshold in a forecast. Since ADR 0066 a product is **data the user owns**, not code a plugin runs: an
openEO workflow, its arguments, a run mode, variants and outputs. A plugin does not declare or run products. It may
offer two things:

- **Product templates** — ready-made products a user accepts in the admin, which copies one into a product their
  organisation owns.
- **Processes** — operators a workflow can call by id, when core's library has none that fits.

Both are found by module convention, the way `api_urls` and `web_app` are (ADR 0028, ADR 0039): no registry, no
`AppConfig.ready()` hook, no setting. A plain ingest-and-serve plugin offers neither.

There are no recipes, no `DerivedProductDefinition` and no `DataFeed.get_derived_products()`: they were removed with
ADR 0066 (#1032).

## Product templates — `<your_module>/product_templates.py`

The module lists its templates in `TEMPLATES`. A template names a workflow — openEO JSON, inline or read from a file
beside the module with `workflow_file` — the `load_collection` steps a user fills with a dataset, and the arguments,
run mode and variants the product starts with.

```python
from georiva.processing.workflows.templates import Match, ProductTemplate, TemplateInput, workflow_file

TEMPLATES = [
    ProductTemplate(
        id="my_plugin:monthly-normal",
        name="Monthly normal",
        summary="The typical value of each month of the year over a baseline of years.",
        workflow=workflow_file(__file__, "workflows/monthly_normal.json"),
        inputs=[
            TemplateInput(
                "load",  # the load_collection node the user's dataset goes into
                "Monthly rainfall",
                match=Match(collections=("my_plugin/rainfall-monthly",)),
            )
        ],
        arguments={"range": ["1991-01-01T00:00:00Z", "2021-01-01T00:00:00Z"]},
        run_mode="fixed",
        variants={"slot": "items"},
        display={"output_variable": "precip", "slug": "rainfall-monthly-normal"},
    )
]
```

- **`id`** is unique across core and every plugin; prefix it with your plugin. A template whose id is taken, or a
  module that will not import, is logged and left out; the rest still load.
- **`inputs`** — each `TemplateInput` names a `load_collection` node. `match` says what data it is suggested for
  (`processing.suggestions`): CF standard names and statistics for a generic template, or your feed's own
  collections as `"<app label>/<definition key>"`. `made_by` names another template whose product this input reads
  (an anomaly reads a normal); the wizard offers the organisation's product made from it, or makes one first.
- **`run_mode`** — `fixed`, `per_run` or `per_arrival` (ADR 0066 §9).
- **`variants`** — each list-valued argument that multiplies units, and whether its values make `items` in one
  collection (a slot, a window) or `collections`, one per value (absolute and relative anomaly) (ADR 0066 §10).
- **`display`** — `output_variable` (the output Variable's slug) and `slug` (the address name the wizard suggests). The output Collections and Variables
  are provisioned when the user publishes the product, in the catalog they chose; they are not your feed's.

A template never runs, and changing it changes no product already made from it. Keep a template domain-specific to
your source; a generic one (a climatology of any series) belongs in core (`processing/product_templates.py`).

## Processes — `<your_module>/processes.py`

Importing the module registers what it marks with `@process`. A process is a function of xarray in, xarray out, with
**no side effects** — only the engine writes, and declaring an effect refuses the process (ADR 0066 §3).

```python
from georiva.processing.workflows.processes import Group, process


@process(label="Days above a threshold", group=Group.CLIMATE, units="dimensionless", version="1")
def days_above(data, threshold):
    return (data > threshold).sum("t")
```

A parameter with a default is optional: left empty in the form, or given `null` in a graph, it takes the default. Annotate
one for which no value means something of its own with `None` (`limit: int | None = 5`): it is then given `None`.

`labels`, `choices` and `help_texts` say a parameter in words, by its name: what it is called, what each of its choices
is called, and what is said under its field where that is not enough to choose by.

Bump `version` when what the process computes changes: it is part of every product's digest, so the outputs of the
products using it are rebuilt. A new parameter whose default computes what the process did before needs no bump. Look in
`georiva/processing/workflows/` for core's library before adding one.

## Running, checking and changing a product

Products are made, edited, published and run in the admin (Derived products) or from the command line with
`georiva run_product <organisation>/<product> [--units …] [--rebuild]`. The engine runs each unit on `georiva-processing`, records
it as a `DerivationRun` and its lineage as `DerivationLink`s, and retracts an output whose inputs are gone (ADR 0041).
See `CONTEXT.md` (Derivation engine) for the words, and ADR 0066 for the decisions.
