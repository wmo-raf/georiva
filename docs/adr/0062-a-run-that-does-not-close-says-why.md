# A run that does not close says why

## Status

accepted. Amends [ADR 0026](0026-a-model-run-is-a-first-class-ingestion-record.md) (a run record carries why it is
open) and [ADR 0044](0044-an-upstream-store-is-harvested-step-by-step-and-titiler-reads-the-store.md) §6 (a store
harvest records each run's **Shortfall** and keeps what the store declares of each array). Uses
[ADR 0051](0051-a-variable-declares-its-time-statistic-a-non-instant-field-has-no-step-0.md)'s expected leads, ADR 0060's feed page and ADR 0061's feed
Settings.

## Context

The forecast viewer showed "No complete run yet for this model" for GFS, a store harvest. Every GFS run was `open`,
and `latest_complete` was null. Each run held all 209 of its 209 expected steps. Two Variables,
`total_precipitation_surface` and `total_cloud_cover_atmosphere`, were declared `instant`, so each was expected at
lead 0. The store, which holds a GFS interval statistic from lead 1 on, never held that step. No run could be whole,
so none closed (ADR 0044 §6, `store_held`), and the viewer, which offers complete runs only, had nothing to show.

None of this could be seen from the admin:

- A run's page showed its status and **Files 209 / 209**, a count that reads as finished. It did not say which
  Variable was short, or at which step.
- Nothing led to a run's page. A harvest feed's Runs tab lists its FetchRuns, not its model runs. The Collection page
  shows a run when it closes or reopens, so a run that never closes is never shown.
- The store said, on every harvest, that the two arrays are a `sum` and a `mean` over the preceding interval.
  `Variable.agrees_with` logged it and kept the operator's value (ADR 0051), and the fact went no further than the
  worker's log.

Everything needed to explain the run was already computed on every harvest: `keep_runs` holds each run's expected
leads per Variable and the leads its rows hold, and judges `_whole` from them. It kept the verdict and dropped the
reason.

## Decision

### 1. A run records its Shortfall

`RunIngestion.shortfall` records, for each Variable that is short, the leads it is expected at and has no row for:
`{variable_pk: [lead seconds]}`. It is empty when the run is whole. `keep_runs` writes it beside the verdict for every
run it judges, from the numbers it already has, so it costs no extra query and is never computed on read. An open run
is judged on every harvest, so a run already open fills in at the next harvest. No backfill is needed.

It is the run's explanation slot, not a store harvest's own. A file feed's closer (ADR 0026) may fill it in its own
terms later. This decision fills it for store harvests only.

### 2. A store run is Stuck when it is still short after a newer run has begun

A store run is **Stuck** when it is open, its Shortfall is not empty, and a newer run of the same collection has a
record. There is no time threshold. Upstream publishes a model's runs one after another, so once a newer run has begun
the older one is finished there, and waiting will not close it: either a Variable is expected at a step the store does
not hold (a wrong Time statistic, the GFS case), or a step never came or has gone upstream. The newest run is never
Stuck. It is flagged once the run after it begins, six hours later for GFS.

The first rule tried, "holds every step the store expects and is still short", was wrong. A run's held steps count a
step once *any* Variable holds it, so a run whose one array trails the rest read as Stuck and closed by itself at the
next harvest.

Since #817 a run whose every step is past, in a collection that does not keep past forecasts, has no Shortfall: nothing
it lacks can still come (ADR 0044 §7). A run closed by hand keeps its Shortfall, brought up to date by each harvest: it
is not Stuck, being closed, but whoever would delete an older run for it reads there that it is not whole (ADR 0026).

### 3. A harvest keeps what the store declares

`VariableMapping.store_declared` holds what the store last declared of the mapped array's Time statistic: the
statistic and its window, or nothing when the store says nothing. Each harvest overwrites it. The operator's value
still wins (ADR 0051); the store's value is kept so the admin can show where the two disagree, not used.

### 4. Where an admin sees it

- **The Feeds card** carries a warning chip beside its health, "1 run stuck", when the feed has Stuck runs. It is
  a chip, the health chips' own, not a badge: a badge does not link. `feed_history.py` reads it from the recorded
  Shortfall with the card's other history, in one more query for the page.
- **The feed's rhythm band** (ADR 0060) shows the same chip under its last run.
- Both link to **the newest Stuck run's page**. Stuck runs nearly always share a cause, so the newest explains the rest.
  A harvest feed gets no Model runs tab.
- **The run page** shows a **Why this run is open** panel under its facts. It has one row per short Variable: expected
  and held counts, and the missing leads (`+0h`). The Variable links to its Settings through the feed
  (`feed_settings.variable_url`, ADR 0061). Where `store_declared` differs from the Variable's own, the row says so: "The
  store says sum over the interval before each step; this Variable says instantaneous". The panel ends with "Takes
  effect at the next harvest" and the feed's **Run now**. "Close this run" stays below the panel, with a line saying
  a manual close is for this run only.
- **The Variable's Time statistic tab** carries a note when `store_declared` differs: "The store declares this array
  as …". It is shown only then.

### 5. Fixing the cause changes nothing until the store is asked again

A run's expected leads per Variable were recorded under the Variable's declaration at the time. Saving a new Time
statistic queues nothing; a Settings tab has no side effects. The next harvest, or Run now, asks the store again and
judges the open runs under the new declaration.

## Consequences

- `RunIngestion` gains `shortfall`, and `VariableMapping` gains `store_declared`: two migrations, no backfill.
- `harvest/runs.py`'s `keep_runs` writes the Shortfall it already computes. `RunIngestion.record_held_steps` takes it.
- `Variable.agrees_with` still logs. The harvest now also saves the store's declaration on the mapping.
- `CONTEXT.md` gains **Shortfall** and **Stuck run**.
- The runs API is unchanged. A Stuck run is still incomplete to a forecast client.

## Out of scope

- **Preventing a wrong declaration.** The GFS Variables were created before ADR 0051's migration, which made every
  Variable that already existed `instant`. Correcting those Variables, and whether a feed should offer to take the
  store's value, is its own issue (#952).
- **Explaining a file feed's open run.** Its Shortfall slot exists. What it says ("waiting for files, quiet since …")
  is for its closers to decide.
- **Alerting.** Nothing is sent. An alert would read the recorded Shortfall later.

## Alternatives considered

- **Compute Stuck on read.** This means joining Assets for every open run of every feed on each Feeds page load. It
  was rejected: the harvest already has the numbers.
- **A time threshold for Stuck.** It was rejected for store runs: rule §2 is exact and needs no tuning.
- **Flag a hole straight away** (a Variable missing a lead earlier than one it holds, such as lead 0 while +3h is held).
  It would flag the newest GFS run at once, but a store that writes steps out of order would raise brief false alarms.
- **A Model runs tab on a harvest feed's page.** It was deferred: a link to the newest Stuck run answers the question
  asked, and browsing runs is not yet a need.
- **Queue a harvest when a Time statistic is saved.** It was rejected: it would tie a Settings tab to harvest dispatch.
  Run now on the panel is one click.
