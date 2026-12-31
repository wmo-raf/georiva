# Writing a Source Plugin

An orientation guide for implementing a new GeoRiva source plugin, using
`georiva-source-chirps` as the worked reference. For installing and running
plugins (production and local dev), see [installation.md](installation.md). For
which parts of core are safe to build on, see
[what-a-plugin-may-rely-on.md](what-a-plugin-may-rely-on.md).

---

## The one-sentence version

A plugin is a **pip-installable Python package that is also a Django app**. It
contributes two things: a `DataFeed` model subclass (the operator-facing config,
rendered by Wagtail) and a `BaseDataSource` subclass (pure logic that turns a
time window into a list of files to fetch). Core owns everything else — fetching,
storage, ingestion, STAC.

---

## The five moving parts

### 1. Packaging and discovery

Files: `pyproject.toml`, `georiva_plugin_info.json`, `src/<module>/__init__.py`,
`src/<module>/apps.py`

Flat PEP 621 package: repo root is the package, code lives under `src/<module>/`.
No `setup.py`, no `requirements/`.

Two non-obvious rules:

- **Never declare `georiva` as a dependency.** Core is provided by the runtime
  environment (the GeoRiva Docker image, or the uv workspace where core is a
  sibling member in the same virtualenv). Libraries core already ships
  (`rasterio`, `requests`, `xarray`, …) don't need declaring either. CHIRPS
  declares `dependencies = []`.
- **Discovery is a folder scan; there is no hook to write.** At startup core
  looks in every directory named by `GEORIVA_PLUGIN_DIRS` (and `dev-plugins/`
  when it is mounted), and for each plugin folder there adds every package
  under `src/` that has an `__init__.py` to `INSTALLED_APPS`
  (`config/settings/base.py`). A package that is not found this way is not
  loaded, however it was installed.

The Django app name is derived from the package under `src/`, **not** from the
checkout folder name — so a plugin can be cloned into any directory.

> A plugin generated from an older boilerplate may carry a
> `config/settings/settings.py` with a `setup(settings)` function. Nothing in
> core calls it; you can delete it.

`georiva_plugin_info.json` is installer metadata (name, version, author, and
`requires_env` listing environment variables the plugin needs, by name only).
Each entry is `{"name": "...", "required": true|false, "description": "..."}`.
`manage.py check` (which also runs on web boot via `migrate`) warns `Plugin
'<app>' requires <NAME>, but it is not set` for every unset `required` entry and
for malformed entries; optional ones never warn. Set `GEORIVA_STRICT_PLUGIN_ENV=true`
to make a missing required variable an error.

### 2. The `DataFeed` subclass — `models.py`

`DataFeed` (`georiva/src/georiva/sources/models.py`) is a polymorphic model. You subclass it, add your operator-configurable fields, and override a
handful of hooks.

CHIRPS ships **no `wagtail_hooks.py` and no `views.py`** — core builds and
registers the admin viewset for every `DataFeed` subclass. The cookiecutter boilerplate still
includes those files; you most likely do not need them.

The hooks, in the order the setup wizard calls them:

| Hook                                   | Purpose                                                                    |
|----------------------------------------|----------------------------------------------------------------------------|
| `get_catalog_defaults()`               | Pre-fills wizard step 1 — catalog name, `file_format`, description         |
| `get_collection_definitions()`         | The finite checklist of collections this plugin can create                 |
| `get_link_config_for_definition(defn)` | Bakes non-editable per-link fields from the definition key                 |
| `get_collection_link_model()`          | Your `DataFeedCollectionLink` subclass, if per-collection config is needed |
| `data_source_cls`                      | Property returning your `BaseDataSource` subclass                          |
| `get_loader_config()`                  | Feed-level config dict passed to the data source                           |
| `get_wizard_defaults()`                | Field values applied when the wizard creates the instance                  |

**A key or password** is a field whose panel asks for it with a `PasswordInput`:
`FieldPanel("api_key", widget=forms.PasswordInput())`. Core never sends its value
back to a page, in the wizard or in the feed's Settings: the box opens empty and says
when one is saved, and left empty it keeps it. A plugin with a `base_form_class` of
its own extends `DataFeedForm` to have the same.

`get_link_config_for_definition` is worth understanding: CHIRPS derives `period`
(`monthly` / `pentadal` / `dekadal`) from the definition key so the operator
never sees it as an editable field. Use it for anything that is a property of
the collection rather than a choice.

### 3. `CollectionDefinition` — the data-model declaration

`parse_collection_defs(COLLECTIONS)`
(`georiva/src/georiva/sources/collection_definitions.py`) lets you write a
plain dict instead of constructing dataclasses. This dict is the canonical spec
of your plugin — edit it to add or remove collections:

```python
COLLECTIONS = {
    "chirps-monthly": {
        "name": "CHIRPS Monthly",
        "time_resolution": "monthly",
        "default_interval_minutes": 43200,
        "variables": [
            {
                "key": "precip",
                "name": "Precipitation",
                "source_units": "mm",
                "source_variable": "band_1",
                "value_range": (0.0, 300.0),
                "palette": "viridis",
            }
        ],
    },
}
```

Each selected entry provisions one `Collection`, one `Variable` per declared
variable, and one `DataFeedCollectionLink`.

Per-collection fields, besides `name`, `time_resolution` and `variables`:
`description`, `default_interval_minutes` (the link's interval when the operator
leaves it blank, in the wizard or adding the collection later),
`groups`, and `is_forecast` — set it for a collection whose items belong to
model runs, so each run is kept apart.

Key per-variable fields:

- `key` — optional; slugified from `name` when absent. `description` is
  optional too.
- `source_variable` — how the format plugin finds it in the file (`band_1` for
  GeoTIFF, a short name for GRIB). Accepts a string shorthand or a dict with
  `name` and `level`.
- `source_units` vs `output_units` — the raw unit as it leaves the file vs the
  unit you expose. Data is stored as the file carries it and converted when
  read (ADR 0046). `output_units` defaults to `source_units`: no conversion.
- `time_statistic` / `statistic_window` — the variable's time statistic
  (ADR 0051): `instant`, or a `sum` / `mean` / `max` / `min` over
  `run_start`, `preceding_interval` or `since_reset` — a total that starts
  again every `statistic_reset_hours` of the run (6 for GFS). Declare it for anything that is not
  instantaneous — an accumulation has no step 0, and GeoRiva needs to know.
  A create-only seed, like the styling fields. The dict form reads it for
  passthrough variables only; a vector-derived one is created `instant`.
- `value_range` — seeds the variable's min/max at creation, **in the exposed
  unit** (`output_units`); it is stored converted to `source_units`. Defaults to
  `(0.0, 1.0)` when omitted.
- `palette` — a color ramp name from the instance catalog (matplotlib-compatible
  names such as `"viridis"`, `"RdBu"`; your organisation's own ramps also
  resolve, and win a name collision). The ramp is stretched over `value_range`
  into the variable's default style. An unknown name falls back to grayscale
  with a logged warning.
- `palette_stops` — exact `(value, "#RRGGBB")` pairs for canonical palettes
  whose colors pin physical thresholds, in the exposed unit like `value_range`
  (a `0.0` stop with `output_units="degC"` pins 0 °C). Materialized as the default
  style, and the variable's range is **derived from the stops** — declaring
  both `value_range` and `palette_stops` merely warns if they disagree.
  Malformed stops fall back to `style_template`, then `palette` (or
  grayscale), with a warning; provisioning never fails on styling.
- `style_template` — a Style template slug from the template catalogue (the
  shipped earthkit-plots catalogue, e.g. `"precipitation-0-5-to-200mm"` or
  `"temperature-4c-bands"`, or one of your organisation's own templates, which
  win a slug collision). Its bands become the variable's **stepped** default
  style, converted into `source_units` (a °C template applies to a variable
  stored in K; an mm template to a `kg m-2` one only when the variable is
  declared as water — see below), with the template's under/over. The template also **sets the variable's range**
  (its first and last levels) **and `scale_type`** (its recommended curve) —
  declaring a disagreeing `value_range` merely warns. An unknown slug or a
  template whose unit does not convert falls back to `palette` (or grayscale)
  with a logged warning.

Precedence: `palette_stops` > `style_template` > `palette` > grayscale.

All four styling fields are **create-only seeds** (ADR 0022): re-provisioning
a feed never overwrites an existing variable's range or styles, so an
operator's tuning always survives.

- `transform` / `components` — for vector-derived variables
  (`vector_magnitude`, `vector_direction`).
- `groups` — pure UX grouping in the wizard; no effect on the data model.

**Declaring water.** `CollectionVariable.water` says the values are water
(precipitation, snowfall or runoff water equivalent, column water), which is
what lets `kg m-2` and `mm` convert into each other (ADR 0046 §6). Declare
it with `"water": True` on the variable (default `False`); the operator can
also set the Water flag on the Variable after the feed is created.

### 4. The `BaseDataSource` subclass — `source.py`

This is the only genuinely source-specific code. The contract
(`BaseDataSource` in `georiva/src/georiva/sources/source.py`) is narrow:

- **`type` and `label`** — class attributes (`"chirps"`, `"CHIRPS"`). Both are
  required: the constructor raises `ValueError` without them.
- **`__init__(self, config)`** — core builds the source as
  `source_class(config)`, with nothing else, so your own `__init__` must hand
  the fetch strategy to the base class, which raises without one:

  ```python
  class CHIRPSDataSource(BaseDataSource):
      type = "chirps"
      label = "CHIRPS"

      def __init__(self, config):
          super().__init__(config, fetch_strategy=HTTPFetchStrategy)
  ```

- **`generate_requests(start_time, end_time, variables=None, **kwargs) -> Iterator[FileRequest]`**
  — the core method. It does *not* fetch; it yields descriptors. A `FileRequest`
  carries `identifier`, `filename`, `valid_time`, `reference_time` (`None` for
  non-forecasts), `params` (including `url`), `expected_format`, `variables`.
  Keep `**kwargs` in the signature: core calls it with `collection=<Collection>`,
  which is how a source serving several collections tells which one it is for.
- **`name`, `source_type`** — abstract properties. `source_type` is a
  `DataSourceType`: `FORECAST`, `REANALYSIS`, `SATELLITE`, `OBSERVATION`,
  `DERIVED`.
- **`config`** arrives as `get_loader_config()` merged with the per-collection
  link's `config` property (`DataFeed.get_data_source`). That is how one CHIRPS
  feed gives each collection its own `period`.
- **`advance_start_from_latest(latest, collection=)`** — override so incremental
  runs don't refetch the last period. CHIRPS jumps to the next
  month/pentad/dekad boundary.
- **`get_default_start_date()`** — the backfill floor when nothing is stored yet.
- **`get_latest_available()`** — optional remote probing for the newest file.
- **`not_published(request, fetch_result) -> NotPublished | None`** — for an
  upstream that publishes late: answer `NotPublished(due_by=...)` for a failed
  fetch (a 404, say) of a file that is not out yet, and the run waits for it
  instead of failing (ADR 0070). Answer only before its release date; after it,
  return `None` so a file that really is missing still fails.
- **`post_process_fetched_file(request, local_path) -> (path, filename)`** — the
  escape hatch, called after fetch and before storage. CHIRPS uses it to gunzip
  `.tif.gz` → `.tif`, validate with rasterio, and stamp nodata.

Two subtleties that will bite you:

**The filename is a contract with the format plugin.** CHIRPS embeds
`YYYY-MM-DDTHH:MM:SS` in every filename because `GeoTIFFFormatPlugin.get_timestamps()`
parses it back out. (It also reads `YYYYMMDD`, with an hour, minutes and seconds after it
where the name has them; a number of any other length is not a time.) Check what your target format plugin expects before you
choose a naming scheme.

**Fetch strategy is a separate concern.** `HTTPFetchStrategy` / `FTPFetchStrategy`
know *how* to retrieve; your source knows *what*. Pass the strategy **class**
(not an instance) — `Loader` instantiates it with no arguments, so bind
the configuration of one that needs some (below). For queued APIs there is
`FetchMode.ASYNC` with `check_status(job_id)`; look at `georiva-source-cds` rather
than CHIRPS for that pattern.

`HTTPFetchStrategy` retries a passing server error itself, but hands a 429, or a
503 with `Retry-After`, straight back: the Loader decides how long to wait. If
your strategy calls the session directly, it sees those answers too, and should
return them as failures rather than ask for something else. It asks for files
uncompressed (`Accept-Encoding: identity`); a body sent compressed anyway is
stored decoded, except a `.gz` file, which is stored as the `.gz` it is.

`FTPFetchStrategy` speaks FTP, FTPS and SFTP:

```python
from functools import partial

super().__init__(config, fetch_strategy=partial(FTPFetchStrategy, {
    "protocol": "sftp",
    "host": "sftp.example.org",
    "username": config["username"],
    "password": config["password"],   # or "private_key": the unencrypted key's text
    "host_key": "ssh-ed25519 AAAAC3Nza...",
}))
```

Over SFTP the server must show the `host_key` you give, or nothing is sent to it,
so that a password never goes to someone else's machine. It takes a line of
`ssh-keyscan <host>` or of a `known_hosts` file, or several. Leave it out and the
connection is refused with an error that holds the key the server offered: check
it with whoever runs the server, then set it. `"verify_host_key": False` trusts
whoever answers. The strategy does not check an FTPS server's certificate.

### 5. Derived products — optional

A plugin does not run derived products: users make them, from published data (ADR 0066). A plugin may offer
**product templates** — ready-made products a user accepts, in a `product_templates` module — and **processes** a
workflow can call, in a `processes` module. Both are found by convention; nothing is registered in `ready()`.
CHIRPS offers a normal and an anomaly template per resolution. See [derived-products.md](derived-products.md).
A plain ingest-and-serve feed can skip it entirely.

A useful CHIRPS convention: keep every collection slug behind a helper function
in `constants.py` (`source_slug`, `climatology_slug`, `anomaly_slug`, …) so the
collection definitions and the templates can never disagree about a name.

---

## What the runtime does for you

`DataFeed.run_now()` → `Loader.run()`, and for each `FileRequest`:

1. Skip if the file already exists in storage. If a sibling collection holds a
   file of that name, fetched by a request for the same content, it is copied
   instead of downloaded (see below).
2. Fetch to a temp path via the fetch strategy.
3. Call your `post_process_fetched_file()`.
4. Store it in the sources bucket.
5. The MinIO-event → ingestion pipeline takes over from there.

You never write storage paths, STAC items, or Celery tasks.

Five things the Loader does that shape what you yield:

- **The plan is recorded before anything is fetched.** Every request becomes a
  pending `FetchedFile` row on the run, so a run shows what it meant to fetch
  as well as what it got.
- **One request per storage path.** Two requests that would be stored under
  the same key are a slip in the source: the second is dropped with a warning.
- **A file is shared between collections only when their requests ask for the
  same content.** With `HTTPFetchStrategy` or `FTPFetchStrategy`, and no
  `post_process_fetched_file()` of your own, that means the same `url` or
  `remote_path`. Otherwise the whole requests must be equal. So put
  everything that decides a file's content in the request: a selection of
  variables or an area left out of it would let a collection get a sibling's
  file. A strategy of your own that stores the file whole, and reads one param
  only, can say so with `whole_file_param = "<that param>"`. A subclass that
  overrides `fetch()` does not inherit it.
- **A failure's scope decides whether the run goes on.** A fetch strategy
  marks a failed `FetchResult` with a `FailureScope`: `FILE` (this file only —
  a 404) lets the run continue; `SOURCE` (the source cannot serve us now)
  stops it at once; `TRANSIENT`, the default, stops it after several in a row.
  A stopped run retries its own plan later (ADR 0031). So does one that
  reached its time limit (2 hours by default): you need not plan around it.
- **A retry rebuilds your requests from storage.** Each request is saved with
  `FileRequest.to_dict()` and brought back with `from_dict()`, so everything
  you put in `params` must be JSON-safe. A request that cannot be serialised
  is still fetched, but cannot be retried on its own.

For the full picture — scheduling, the MinIO/Redis handoff, publishing, the
derivations an arrival triggers, and recovery sweeps — see
[architecture/runtime-flow.md](../architecture/runtime-flow.md).

---

## Optional: recording Domain events

A plugin that does something worth tracing (a publisher writing to an external system, say) can record its own
**Domain events**, so its work appears in the same History panels and Timelines as core's. The boilerplate ships a
working example in `events.py`; the full guide, including why your tasks should move onto the `georiva.events.tasks`
base classes, is [domain-events.md](domain-events.md).

---

## Suggested order of work

1. `cookiecutter source-plugin-boilerplate`; fix `pyproject.toml`.
2. Write the `COLLECTIONS` dict — it forces the data-model decisions up front.
3. Write `source.py` `generate_requests()` and test it standalone (just print
   the URLs it yields).
4. Wire the `models.py` hooks, make migrations, run the setup wizard in the admin.
5. Add `post_process_fetched_file()` only if the raw file isn't directly readable
   by a format plugin.

Two things to settle before you start: **which format plugin will read your
files** (and what it expects from the filename), and **whether your fetch is
sync or async**. Those two decisions shape most of `source.py`.

---

## Reference files

- `georiva/src/georiva/sources/source.py` — `DataSource` protocol, `BaseDataSource`
- `georiva/src/georiva/sources/models.py` — `DataFeed`, `DataFeedCollectionLink`
- `georiva/src/georiva/sources/collection_definitions.py` — `CollectionDefinition`, `parse_collection_defs`
- `georiva/src/georiva/sources/fetch/base.py` — `FileRequest`, `FetchResult`, `BaseFetchStrategy`
- `georiva/src/georiva/sources/loader.py` — the run loop
- `source-plugin-boilerplate/` — cookiecutter template
- `dev-plugins/georiva-source-chirps/` — the worked reference (HTTP, sync)
- `dev-plugins/georiva-source-cds/` — async / queued-API reference
