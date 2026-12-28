# Products are workflows: sources are plugins, products are data

> Supersedes [ADR 0004](0004-staging-tier-and-abstract-stac-models.md) (the staging tier),
> [ADR 0005](0005-generic-derivation-engine.md) where it makes the recipe the extension point,
> [ADR 0007](0007-chirps-rolling-anomaly-product-structure.md) and
> [ADR 0008](0008-configurable-derivation-products.md), and the recipe parts of
> [ADR 0009](0009-derived-product-chain-and-lifecycle.md) and
> [ADR 0010](0010-pinned-collection-bindings-for-derived-products.md). Keeps
> [ADR 0041](0041-derived-items-follow-their-inputs-out.md), [ADR 0054](0054-a-build-that-cannot-run-is-blocked-not-failed.md),
> [ADR 0055](0055-a-build-attempt-is-recorded-from-its-start.md) and the queue rules of ADR 0025 and ADR 0037.

## Status

accepted, amended by the spike (#1018) where §2 said which parts of `openeo-processes-dask` are taken: its
process descriptions only, not its implementations; and by #1019 where §16 said `load_collection` reads in the
served unit: it reads in the unit the product names, filled with the served unit when the product is created.
#1024 adds to §9 what a `per_run` window holds: the run's steps after its start up to and including its end,
each holding the interval ending at it; the graph reads the unit's run and window as the parameters `run` and
`window`.
#1027 adds to §9 how a lookback window is declared and counted, and to §13 what is made again.
#1028 adds to §14 a result of several fields (`bands`), and to §17 the SPI processes, which read their
parameters by slot.

## Context

A plugin today brings both its data and the products derived from it. Each product is a Python recipe
(`BaseRecipe` in `processing/recipe.py`, registered with `RecipeRegistry`) that enumerates its own units, resolves its
inputs and computes its output; the feed declares which recipes it offers through `DataFeed.get_derived_products()`
and `DerivedProductDefinition`. An NMHS that wants a normal over a different baseline, an anomaly for a pushed
dataset, or areas above a level in a forecast, needs a developer and a release.

The Derivation Engine around the recipes is sound and independent of them: readiness, idempotency, `DerivationLink`
lineage, retraction (ADR 0041), pinned bindings (ADR 0010), build discipline (ADR 0054, ADR 0055) and the queues.

Four facts shape the decision:

- **The staging tier serves only derivation.** A raw CHIRPS collection is routed to staging because a product reads
  it there, and promotion (`processing/recipes/promotion.py`) is the product that publishes it. No other plugin
  declares one, and the `staging` bucket has no other user.
- **An Item is identified by its time.** `(collection, time)`, or `(collection, time, reference_time)` for a forecast
  (`core/models/item.py`). `time` is not nullable, and storage keys, ordering and timelines are built on it. The
  CHIRPS climatology works around this with a sentinel year (1991) that every reader must know about.
- **A Variable does not say what it measures.** It has a name, a unit and a time statistic, but nothing a generic
  product could recognise as rainfall or temperature.
- **Every value read goes through `core.values`** (`core/tests/test_values_guard.py`), which already reads local COGs,
  Remote COGs and Store assets in a declared unit.

## Options considered

- **(A) Keep recipes, make them configurable.** Least change, but every new kind of product still needs code.
- **(B) A graph format of our own.** Fits exactly, but has to be designed, documented and tooled, and nothing outside
  GeoRiva can read it.
- **(C) openEO process graphs.** A published, versioned format for exactly this (a chain of operators over a data
  cube, typed parameters, user-defined processes), with a parser (`openeo-pg-parser-networkx`), a library of standard
  operators (`openeo-processes-dask`) and an editor that reads and writes it. It names the time dimension `t`, which
  xclim and earthkit do not, and its full implementation set pulls heavy dependencies (GDAL from PyPI, `distributed`,
  `odc-stac`).

We take (C), keeping the registry ours and taking only the operators we choose. Both libraries resolve with zarr 3
and icechunk without overrides. None of `openeo-processes-dask`'s implementation modules imports without its
`[implementations]` extra: importing any one runs the package's `__init__`, which imports every cube module and with
them `odc-stac`, `pystac-client`, `planetary-computer`, `stac-validator`, `geopandas`, `dask-geopandas` and
`rioxarray`. Its process descriptions (`openeo_processes_dask.specs`) import on their own.

## Decision

### What is what

1. **Plugins bring data and, optionally, processes. Users make products.** A **process** is one operator called by
   id. A **derived product** is a process graph plus its bound arguments, run mode, variants and outputs, configured
   by a user. A **product template** is a ready-made product a plugin or core offers; accepting one copies it into a
   product the user owns. Templates never run. **Recipes are removed**, with `RecipeRegistry`,
   `DerivedProductDefinition` and `DataFeed.get_derived_products()`. A custom transform is a custom process.

2. **The graph is openEO JSON.** It is run by `openeo-pg-parser-networkx` against a process registry GeoRiva owns.
   A standard operator is registered with openEO's own description, taken from `openeo-processes-dask`'s specs
   (installed without its `[implementations]` extra), and an implementation of GeoRiva's: a few lines of xarray each.
   `run_udf` is never registered. GeoRiva's own processes are registered with a `@process` decorator that builds their
   openEO description, and GeoRiva-only metadata, from the function: a plain-language label, a group, whether it is
   in the builder's palette, what it accepts and produces (raster or vector), unit rules and a `version`.

3. **Processes have no side effects.** A process computes; only the engine writes, and only to its output path.
   Nothing sends, posts or writes elsewhere. Preview, rebuild and retraction depend on running a product twice
   changing nothing outside GeoRiva. A process that declares an effect is refused at registration.

4. **A product owns a copy of its graph.** Built-in workflows are openEO JSON files in core or a plugin and serve only
   as template material. There is no shared user `Workflow` object in this version, so editing one product never
   rebuilds another.

5. **Plugins contribute by module convention, like `api_urls` and `web_app` (ADR 0028, ADR 0039).** A plugin's
   `product_templates` module lists its `ProductTemplate`s and the workflow files they use; its `processes` module
   registers processes. Discovery only: no registry of plugins, no settings list.

6. **Core is generic; anything domain-specific is a plugin.** Core ships the process library and generic templates.
   A template tied to one source (the CHIRPS normal) lives in that source's plugin; one tied to a downstream format
   or service (CAP) lives in a plugin of its own.

### Products

7. **A product belongs to its organisation**, not to a feed or a catalog. It may read collections from several feeds
   and catalogs, and only those its organisation can see (`visible_to`, `scope_rows`).

8. **Products read published data only. The staging tier is removed**: the `staging` app and `StagingItem`, the
   `staging-consumer`, `sweep_staging`, `DataFeed.target_tier` and the `staging` bucket. Promotion goes with it; a
   feed ingests to published as every feed but CHIRPS already does.

9. **Run modes.** Each unit of a product makes exactly one output Item.

   | Mode | Unit | Runs when |
   |---|---|---|
   | `fixed` | the product's fixed range (e.g. a 1991–2020 baseline) | published, or run by hand |
   | `per_run` | one closed forecast run × one forecast window | the run closes (`run_ingestion_closed`) |
   | `per_arrival` | one new period of an input | the period arrives (`dispatch_for_input`) |

   - A `per_run` window is 24h by default, consecutive and aligned to the run start (0–24h, 24–48h, …), for a
     configurable number of days (5 by default). Its Item has `time` = window end, `reference_time` = the run.
     It holds the steps after its start up to and including its end (a step's sum or mean is over the
     interval ending at it); the graph reads the run as `run` and the window as `window`.
     It may read what another `per_run` product makes (#1078). Nothing records that collection's runs as closing: a
     run of it is closed once the runs its product reads are, and that product has ended every unit it makes of it
     (made, skipped, failed or not ready). Its last output of a run starts the reader's units of that run, and the
     derivations sweep starts those whose last unit ended without one. A day missing there holds up its own day only.
   - A `per_arrival` input may declare a **lookback window** of N periods. The unit is ready when the whole window is
     present. An arriving period creates or refreshes every unit whose window includes it.
     The product's `lookback` argument is N (1 when it names none), so it is in the digest; the arriving load reads
     the window's first period up to the unit's own. Periods are counted in the arriving collection's
     `time_resolution`: a month, dekad or pentad as a calendar period, a year from 1 January, a step of hours or
     days from the period's own time; a resolution with no period of fixed length (seasonal, a climatology) takes no
     window above 1. A step that totals the window (`rolling_sum`) reads its size from `lookback` too. The output is
     the result's step at the unit's period. In any run mode, a step whose window reaches across a missing period
     has no total.
     The lookback is asked, and shown, with when the product runs (the wizard's step and Settings), for a product
     run per arrival and for any other whose workflow reads it (a fit to 3-month totals). A process parameter
     declared `Field.LOOKBACK` is bound to it when the step is added; one given another size is refused in words.
     A product matching each period to what another product made for its slot (an SPI to its fit) reads as many
     periods as that product was made from, where that product names a lookback. The other product changes first,
     since its reader cannot be published against the one that is live: its Publish page names each live product that
     will then differ. Such a reader is held back (#1078): it runs nothing, by an arrival, a sweep or by hand, its
     outputs stand, and its page says why, until it is published with the same lookback or the other has its own back.
     Publishing the other then catches it up, as resuming a paused product does: what was corrected, deleted or never
     queued meanwhile is made.
   - Readiness stays generic: the required inputs are present. Conditions on the data (a minimum count of years)
     belong to the process. A `per_run` unit also needs its window whole: the step at its end, and its first
     step. That of the run's first window is the run's own first (the first the run is expected to hold, else one no
     further from the run's start than its steps are apart). That of a later one is told the same way, from the
     window's start and with the other runs' steps there; the step at the window's start is the window before's, and
     only a running total, undone from it, needs that one too.
   - A `per_arrival` product's arriving input is the `load_collection` whose temporal extent is the graph parameter
     `period`; a unit is `{product, period, …its variants' values}` and gives that load the period's instant.
     Ingestion publishing a period and the engine making one both queue the units it arrives for, and wake the
     parked units of every product reading it. Publishing the product runs it for every period already there.

10. **Variants** are list-valued arguments that multiply a mode's units. A variant becomes **Items in one collection
    only when it determines the output's time** (a calendar slot, a forecast window); otherwise it becomes a
    **separate collection** (absolute and relative anomaly, whose units differ). The product records which, per
    variant argument. A template says which of its arguments are variants; on the Steps page (the wizard's and
    Settings') a value of a kind that may vary is made one, changed or made one value again: "items" is offered for a
    calendar slot only, "collections" for any. A step's own value made a variant becomes a parameter of the product,
    named after its argument. Variants are kept in the draft with the graph and arguments, so a live product's
    change waits for publishing, which runs only the units added and retracts those removed. Every
    variant is read by a step: removing the step takes the variant and its values away, and a product with one no
    step reads is refused. A separate collection's address name is the product's
    with the value added (`relative: true` makes `<slug>-relative`; `false` adds nothing). A list of levels for one output (thresholds) is an argument,
    not a variant.

11. **A digest decides what is stale.** It covers the canonical graph, the fixed arguments and the id and `version`
    of every process the graph uses. Package versions are not part of it; a process's `version` is bumped when its
    behaviour changes. The idempotency key of a unit becomes its inputs (each Item and Asset it reads, and when
    the Asset was last written), the digest and its variant values.
    A product records the version of each process it was published with. When its digest differs from the published
    one only because a process it calls has a later version — its graph, arguments and variants as published — it
    is not "changed since published": it takes the new versions as published by itself and rebuilds every output it
    has made, whatever its run mode. (Those of a forecast run that is open again wait for it to close, §12.) The
    derivations sweep does it for every live product, and an arrival, a run closing or a run by hand does it first
    for the product it reaches. A draft beside it changes nothing of that.

12. **Draft beside live.** Editing a live product makes a draft; the live version keeps running until the draft is
    published or discarded. Publishing validates the product and shows how many units will run, asking for
    confirmation above 100. A changed digest rebuilds every output; changed variant values only add the new units and
    retract the removed ones (ADR 0041). Preview is offered at any time but is not required to publish.
    An output retention has deleted, for its age or for a newer run, is not made again by it: the next prune would
    delete it once more (#1079).
    What the product no longer makes leaves nothing behind (#1078). A unit removed is forgotten whatever became of
    it — parked, failed or running, not only one with an output — and a task still queued for it makes nothing. An
    Item built again keeps only the assets that build wrote: a raster now made as areas, or a band no longer made,
    goes with its file. The outputs of a forecast run that is open again are not among those withdrawn: they stand
    until the run closes and they are made anew. Nor are those of a run whose record went as it aged out of the
    forecast (a harvest's Rolling window): they go when they age out of their own collection (ADR 0041). Of either,
    a day or a variant the product no longer makes is withdrawn, and so is an aged-out run's output when the product
    reads another forecast instead. No sweep makes an output of a run that is open again before it closes, whether
    the product's workflow, a process's version or an input changed meanwhile, or its unit failed.
    Publishing holds the product's row from before it plans until it is done. An edit saved meanwhile waits, then is
    a draft beside the version just published; only publishing writes a published product's live version (#1078).

13. **Recompute follows lineage.** When an input Item is replaced, the outputs linked to it by `DerivationLink` are
    stale and rebuilt through the same path as a digest change. This is what makes lookback windows safe.
    An Item is replaced when it is published again (ingestion re-publishing a period, or a product making an output
    again), whatever the run mode of the products made from it; the outputs made again are published in turn, so a
    correction runs down a chain. A product paused, or changed since it was published, is left as it is until it is
    resumed or published.
    An input replaced while a unit reading it runs is taken up by the next derivations sweep, which finds that the
    unit's inputs are no longer those it recorded.
    **No unit depends on its arrival being heard** (#1078). A harvest announces what it indexed or re-synced, once,
    and a harvested file made local, as ingestion does a file. A unit has its `DerivationRun` from when it is queued,
    so the derivations sweep finds the units of a live product that were never queued, whatever lost them, and queues
    them; one waiting on the queue (`queued_at`, for up to 6 hours) is not queued again. Resuming a product queues all
    it missed: periods and runs with no output, and outputs whose inputs were corrected or deleted meanwhile.
    A **failed** unit is run again by the sweep, not by Celery: 5 minutes, 1, 6 and 24 hours after each failure in a
    row, then no more. It is run at once, its tries starting again, when its inputs or its product's digest are no
    longer those it failed on.

14. **Outputs are provisioned on publish.** The output Collections and Variables are created in the catalog chosen
    in the wizard (by default, the first input's catalog; or a new one, clipped to a boundary chosen there), `private` by default, with name, unit and styling from the
    template's display hints, then changed on their usual settings tabs. A collection is written by one product only.
    Deleting a product asks whether to keep its outputs as plain data or retract them. It is refused while
    another product reads what it makes (made yet or not): its Delete page names those products, which are
    deleted, or changed to read something else, first. Kept outputs would leave a reader running on data
    nothing updates, and retracted ones would leave it without an input; neither is decided for it.
    A reader names what it reads by catalog and address name, so before the output is made, when both may still
    change, a change of either is refused too while a product, or its draft, reads it (#1078).
    Deleting a feed deletes its catalog, and with it any product output there: its Delete page names the
    products losing their outputs and those losing an input, and pauses the live ones, kept for the user to
    change and resume. Removing one collection from a feed does the same (#1076), and so does deleting a Catalog
    or a Collection from the Catalogs index (#1094): one function, `products.pausing_those_losing`, serves all four
    pages. A delete made elsewhere (a shell, a cascade from an organisation) pauses nothing.

    A result may hold several fields along openEO's `bands` dimension — a fitted distribution's parameters, which
    are only useful together. Its process declares each band with its own unit rule; each band is a Variable of the
    one output collection, named by the band, and each output Item holds an asset per band. A product reading it
    loads one band per `load_collection` step (`bands: ["alpha"]`); the template asks for the product once and
    fills the other steps with it (`TemplateInput.also`).

15. **Publishing and retracting an output are domain events** (ADR 0030): `ProductOutputPublished` and
    `ProductOutputRetracted`, with the product, the unit, the Item and a summary computed from the result. A raster:
    min, max, mean and the count of valid cells. Areas: per level, the polygon count, total area, the maximum inside
    and `empty`. A later delivery layer filters on the summary without reading the output again.
    `DerivationAttemptFinished` stays about the build.

### Data

16. **`load_collection` is GeoRiva's.** It reads through `core.values` and returns a lazy DataArray with dimensions
    `t, y, x`, read in the unit its `units` argument names, and the Variable's `time_statistic` and
    `statistic_window` as attributes. When a product is created (from a template or by hand), each
    `load_collection` is given the Variable's served unit (ADR 0046) at that moment, kept in the product's graph and
    so in its digest. It is never inferred as the product runs: an admin changing the served unit later changes no
    product's output, as ADR 0046 §13 requires of anything written down for good. A product reads every collection
    of its own organisation, whatever its visibility, and the `public` collections of others, named
    `<organisation>/<catalog>/<collection>`. Products read own-organisation and public collections, one rule:
    `Collection.objects.readable_by_org(organisation)`. A forecast is loaded one run at a time. A slot collection carries a `slot`
    coordinate; any cube but a forecast run's carries the collection's `time_resolution`, by which a later step
    tells a missing period. Two fields are combined on one grid only: coordinates a rounding apart (a tenth of a
    cell at most) are taken as the same cells, and any other grid is refused, never matched on what they share.
    A ratio of two units has its divisor in brackets unless it is a single term: K over kg m-2 is `K/(kg m-2)`. An
    output Variable labelled before that (`K/kg m-2`, which reads as another unit; #1079) keeps its label: its
    product keeps running, with a warning in the log, and what reads it in that unit is combined with the ratio as
    before. A product made anew gets the right label.
    openEO's dimension names are used throughout; wrappers around xclim and earthkit rename `t` to `time`
    at their boundary. Tasks run on `georiva-processing` with dask's synchronous scheduler.

17. **A calendar slot is a property, not a date.** A slot Item keeps `time` = the slot's start in the baseline's first
    year, as its storage and ordering key only. Its meaning is in `properties["georiva:slot"]`
    (`{"resolution": "dekad", "index": 14}`) and `properties["georiva:baseline"]` (`[1991, 2020]`). STAC serves it
    with `datetime: null` and `start_datetime` / `end_datetime` spanning the baseline. Every reader matches on the
    slot, never on the year.

    SPI is two products (#1028). `spi_fit` is a `fixed` product with a slot variant: for each slot, a gamma
    distribution fitted to each place's totals above nothing over the calibration range (maximum likelihood or
    Thom's approximation), and the share of totals that are nothing — the bands `alpha`, `beta` (in the
    totals' unit) and `prob_zero`. `spi` is `per_arrival`, its lookback the time scale: it totals the window with
    `rolling_sum`, as the fit did over the calibration range, and turns the period's total into a normal deviate
    from its slot's parameters, matched by slot as an anomaly matches its normal, clipped to ±8.21 as xclim clips
    it. It matches xclim's standardized index computed directly, but for one choice: where the calibration held no
    rain at all, there is no index (xclim gives every period the top of the scale). The fit is GeoRiva's own, place
    by place in float64, and checked against xclim's: on real CHIRPS totals xclim's fit stops the whole field at
    one place whose totals are a hair apart (its starting shape, computed in float32, is endless or negative).
    Such a place — totals within about a thousandth of each other — has no distribution, and a place where
    maximum likelihood finds none keeps Thom's approximation: no place stops another's fit.

18. **Vector outputs are GeoJSON assets** (`format=GEOJSON`) in the assets bucket, under the usual org-first,
    time-partitioned key. They are clipped to the catalog boundary as vectors, not by the raster clipper, deleted with
    their Item (ADR 0041, ADR 0032), and drawn with MapLibre on the admin's item preview. No tile server serves them.

19. **A Variable may declare a CF `standard_name`** (`precipitation_amount`, `air_temperature`, …). Plugins set it in
    their collection specs; format plugins fill it where the file states it; an admin changes it on the Variable's
    settings tab. Core templates match collections on it with `time_statistic` and cadence, so a pushed or harvested
    collection is offered the same products as a plugin's.

    *Amended (#1077):* where nothing declares one, a well-known short name says it, and a unit that contradicts the name
    means none. A field that only mentions precipitation (its type, probability, quality, fraction, anomaly) gets none.

20. **Areas above or below thresholds are generic.** `contour_areas` contours the continuous field at a list of
    levels in a direction (`above` or `below`), not a mask, so edges are not staircased. `clean_polygons` closes,
    drops small parts, simplifies, optionally removes holes and clips to the catalog boundary. The levels are asked a row
    each — its value, colour and name — and kept mildest first: upwards for `above`, downwards for `below`. Colour and
    name are display only (ADR 0067 §4). One Item holds one
    GeoJSON asset with a feature per level. Core offers them as the template "Areas above or below thresholds" for
    any continuous Variable — as two templates under that one name: one `per_run` for a forecast (each day of each
    run), one `per_arrival` for anything else (each period as it arrives; a total over several periods is a
    rolling-total product chained first). A collection is offered the one that fits it, matched on whether it is a
    forecast. Both match quantities a threshold makes sense of on its own — an amount or intensity, a temperature —
    not a vector component, a fraction, a category or a direction; the second also any field another product writes
    (an anomaly, an SPI below -1.5 as drought outlines), whatever its standard name (`Match.products`), but not
    areas or a fit's several parameters. Their clean-up (gaps closed, smallest part, simplification) is sized in
    cells of the input's grid when a product is made (`ProductTemplate.per_cell`: about 2 cells, 4 cells², half a
    cell), still editable; where the grid cannot be told, the template's own values stand.

    *Amended (#1097):* contours suit a continuous field only. Classes and counts have nothing between one value and
    the next for a line to follow, and their areas came out too small: a 3×3 block of an alert class measured about 4
    cells, a single cell almost nothing. `contour_areas` takes an `outline`: `smooth` (the default, as above) or
    `cells`, the union of the cells at or beyond the level. The person chooses. It is not told from the data, since a
    rainfall field may hold only whole numbers one day, and its outline would then change style between runs. The
    templates do not name it: it is asked at the areas step, in Steps, `smooth` until changed. `clean_polygons` is the
    same for both, and its default sizes suit a smooth outline: closing gaps of 2 cells also fills cells below the
    level, or with no value, between or inside an area, whether or not holes are kept; a smallest part of 4 cells² drops
    a single cell. All three sizes at 0 keep exactly the cells. The clean-up's card says so when
    it follows whole cells with any size above 0, and so does the page the wizard's Next leads to. It is advice: it
    refuses nothing and changes no value, since dropping lone cells of a noisy field may be what is wanted. A process's `version` is not bumped for a new argument whose default
    computes what it did, and the Steps form leaves an unwritten default unwritten, so no product is rebuilt by either.

### Admin

21. **Products have their own place in the admin.** "Derived products" is a card listing of the organisation's
    products. A product has an object page (header panel; tabs Overview, Workflow, Inputs & outputs, Runs, Settings).
    A product is created by a wizard (inputs, steps, when it runs, outputs, preview, publish), from a template with
    its steps filled in, or from an empty list. Every wizard question has a place on the product's Settings, as for a
    feed (ADR 0061).
    An input is answered with a product where its template has another product make it (`made_by`), or where its
    collection is not made yet; a derived collection that is there, another organisation's included, is chosen as
    a dataset. A product making several collections is not offered: a step reads one. When the data chosen on
    the wizard's Inputs changes, what it decided (a day's statistic, the clean-up's sizes) is decided again,
    except a value the user changed on Steps. An optional value left empty is the process's default.
    A preview needs a product, so the wizard saves one as a **draft** of the organisation as soon as its outputs
    are named, and keeps it in step with the answers on each later step; the Preview step, and each step card once
    it is saved, preview that draft. A wizard left unfinished leaves that draft in the products listing, where it
    is deleted like any other; the wizard's Discard deletes it. Previews being keyed by digest, not by product, an
    unsaved product could be previewed too, but saving a draft keeps one path for previews, their state and their
    pictures (their addresses take a product). The wizard's last step publishes as the product's Publish page
    does — one code path: the units counted, more than 100 confirmed.

22. **Products are suggested where the data is.** On the feed wizard's last page, on a Derived products tab of the
    feed's page, on the Collection page, and on the empty products listing, from one list of templates matching each
    collection. The feed wizard's Derived Products step is removed; setting up a feed creates no product. A template
    that needs another product (an anomaly needs a normal) offers a matching existing one, or walks through creating
    it first in the same flow. A template's input declares what it matches (`Match`: standard names, time
    statistics and windows, cadences, forecast or not, or a plugin's own collections as `<app label>/<definition
    key>`); `processing.suggestions.suggestions(collections, organisation)` is the one list, leaving out a template
    a product already made reads that Variable with. Each place shows a card per template
    (`suggestions.by_template`), not per Variable: its "Fits:" line names the Variables there it fits (each starting
    the wizard with that one chosen), and its Create button starts the wizard offering only what fits the input, the
    data of the place first. A feed's tab shows a template once for all its collections. A template a product
    already uses stays while a fitting Variable there is not read by one, saying which products use it; with none
    left it is not suggested. The pull feed wizard's last page is a "Set up" page after the
    feed is saved, listing the suggestions; with none it ends on the feed's page as ADR 0061 §6 has it.

23. **Pages link both ways.** Every Collection and product names what it is derived from and what uses it; a
    product's Inputs & outputs tab shows the whole chain; an output Item shows the Items it was made from. A product
    whose input is another product's output is an edge of the chain, and a publish that would close a cycle is
    refused.
    An input is an edge whether the output it names is made yet or not (the product that will make it when it
    first runs). A product's chain is what it is built on, back to the data, and what is built on it, onwards —
    not every product sharing its data — drawn as stages from the data to the last product. Edges are between
    an organisation's own products: another organisation's output is data here, like a feed's. The cycle check
    is part of validation, so the Publish page says which products the cycle passes (`processing.lineage`).

24. **The workflow is a list of steps.** The graph is shown and edited as a vertical list of step cards; a step that
    combines with a second dataset holds that dataset's steps as a nested lane. There is no free wiring and no canvas.
    An arithmetic may take a number on either side instead (`field - 273.15`): its card shows it, with no lane.
    Step forms are generated from process metadata. The builder shows a curated palette of about twenty processes in
    plain language, grouped Load, Time, Climate, Arithmetic, Areas; other registered processes run but are not offered.
    Validation is in words ("this is a running total; add *Undo running total* first"). A graph that is not such a
    list opens read-only. It is server-rendered, with MapLibre for previews; core gains no JavaScript build.

25. **A preview runs one unit, up to any step.** It runs on `georiva-previews`, a queue with a worker of its own: a
    person waits on it, and on `georiva-processing` it waited minutes behind a product's backfill of hundreds of
    derivation units (ADR 0025's split by what waits on a task). It writes to a `previews` bucket whose
    objects (under `{org}/previews/`) expire after 24 hours, creates no Item and no lineage, is cached by the digest of the graph up to that
    step, the arguments and the unit, and may run at reduced resolution (512 px wide by default), which it says.
    Areas it draws are clipped to the boundary of the catalog the product writes to, as the published ones are; that
    boundary and the clip mode are part of what it is cached by. In such a catalog a field too wide to
    be read whole is read around the boundary only, so at a finer step (a country in a global grid), and what is
    drawn, and its lowest and highest value, are of the boundary's box.
    One the queue or storage refuses fails at once with the reason (#1078); where storage refuses to keep that as
    well, the cache holds it, so that no page waits for a preview that is not coming.

26. **Permissions** are Wagtail model permissions on products: view, add and change, publish and pause. Previewing
    costs compute, so it needs more than view: change, or add for the draft the user's own wizard is making. That
    one rule covers asking for a preview, waiting for it and reading it. Showing a
    graph's JSON has its own permission. No user edits a file: built-in workflows are developers' files, and sharing
    products between instances is left for later.

## Consequences

- The CHIRPS plugin becomes data plus templates: its normal, anomaly, rolling total and SPI are templates over core
  processes (`slot_normal`, `slot_anomaly`, `rolling_sum`, `spi_fit`, `spi`), and its slot logic (`periods.py`) moves
  into core. The core `ClimatologyRecipe` products become core templates.
- New core dependencies: `openeo-pg-parser-networkx`, `openeo-processes-dask` for its process descriptions, xclim,
  earthkit-transforms, shapely and scikit-image.
- `run_recipe` is replaced by `run_product <product> [--units …] [--rebuild]`; `--rebuild` marks outputs stale and
  takes the digest-change path. `rematerialize_derived_assets` is deleted.
- The bucket set changes: `staging` goes, `previews` comes.
- CAP alerting is not in core. A CAP plugin can later add CAP templates, the CAP encoding and delivery, reacting to
  `ProductOutputPublished`; this decision leaves it GeoJSON areas and a per-level summary.
- ADR 0037's list of bookkeeping tasks is already stale (`build_virtual_zarr_manifest` is gone;
  `compute_boundary_zonal_stats` and `update_timeseries_store` run there). That is corrected separately.
- `CONTEXT.md` gains Process, Workflow, Derived product, Product template, Run mode and Variant, and loses Recipe and
  the staging tier, when this lands.

## Not decided here

- Products spanning periods in other ways than a lookback window (seasonal accumulations across a year boundary).
- Reusable user workflows called by name from other products.
- Exporting and importing products between instances.
- Delivery to other systems.
