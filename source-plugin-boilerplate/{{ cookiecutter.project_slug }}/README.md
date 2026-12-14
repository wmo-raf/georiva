# {{ cookiecutter.project_name }}

{{ cookiecutter.project_description }}

This is a **GeoRiva source plugin** — a standalone Python package (a Django/Wagtail
app) that plugs a remote data provider into a
[GeoRiva](https://github.com/wmo-raf/georiva) instance. It is **not a service you
run on its own**: it is installed into a running GeoRiva stack, which provides the
database, Redis, MinIO, Titiler, and the workers.

## What's in this plugin

| File | Purpose |
| --- | --- |
| `src/{{ cookiecutter.project_module }}/models.py` | The `DataFeed` subclass — operator config + the `COLLECTIONS` spec (what collections/variables it creates) |
| `src/{{ cookiecutter.project_module }}/source.py` | The `BaseDataSource` subclass — what files to fetch and how to build each `FileRequest` |
| `src/{{ cookiecutter.project_module }}/events.py` | A working example of recording your own Domain events (optional — delete it if unused); see `docs/plugins/domain-events.md` |
| `src/{{ cookiecutter.project_module }}/apps.py` | Plain `AppConfig` — **no registration code needed** |
| `src/{{ cookiecutter.project_module }}/wagtail_hooks.py` | Optional Wagtail admin customisation |
| `src/{{ cookiecutter.project_module }}/views.py` | Optional views of your own |
| `georiva_plugin_info.json` | Plugin metadata (name, version, declared `requires_env`) |
| `build.sh`, `runtime_setup.sh`, `uninstall.sh` | Install hooks, run only when the plugin is baked into an image; servers on the published images do not run them, so leave them empty of commands |
| `Makefile` | Local lint and format shortcuts |

GeoRiva **auto-discovers** your `DataFeed` subclass and builds its admin form and
setup wizard. You do not register anything by hand — just define the `DataFeed`
and `BaseDataSource`.

## The plugin contract

1. **`DataFeed` subclass** (`models.py`) — a Wagtail snippet holding operator
   configuration. Implement:
   - `get_collection_definitions()` → built from the `COLLECTIONS` dict via
     `parse_collection_defs()`
   - `get_catalog_defaults()` → pre-fills the wizard's catalog step
   - `data_source_cls` → returns your `BaseDataSource` class
   - `get_loader_config()` → feed-wide settings passed to the data source
2. **`BaseDataSource` subclass** (`source.py`) — set `type` and `label`, implement
   the `name` and `source_type` properties, accept a
   `fetch_strategy` (e.g. the built-in `HTTPFetchStrategy`), and implement
   `generate_requests(start_time, end_time, variables=None)` to yield one
   `FileRequest` per file. Optionally override `get_latest_available()` and
   `post_process_fetched_file()`.

For full reference implementations, see the standalone
[`georiva-source-chirps`](https://github.com/wmo-raf/georiva-source-chirps) (GeoTIFF /
derived) and [`georiva-source-ecmwf`](https://github.com/wmo-raf/georiva-source-ecmwf)
(GRIB / forecast) plugins, and the
[Source Plugin Contract](https://github.com/wmo-raf/georiva/blob/main/docs/architecture/plugin-parameter-contract.md).

## Developing against the GeoRiva dev stack

A plugin is developed by **bind-mounting it into the core GeoRiva dev stack** —
that stack provides the database, Redis, MinIO and workers your plugin needs.
There is no plugin-only Docker image to build.

1. **Get the core dev stack running.** Clone
   [GeoRiva](https://github.com/wmo-raf/georiva) and build/run it per its README
   (`just build`).

2. **Clone this plugin into the core repo's `dev-plugins/` folder.** The dev stack
   bind-mounts that whole folder and installs every plugin inside it, so there is
   nothing to wire up per plugin:

   ```bash
   cd georiva/dev-plugins
   git clone https://github.com/wmo-raf/{{ cookiecutter.project_slug }}.git
   ```

   The checkout directory name does not matter — GeoRiva derives the import/app
   name from the package itself. It installs every folder under
   `/georiva/dev-plugins` as an editable package (`pip install -e`, pulling the
   dependencies declared in your `pyproject.toml`) and adds it to `INSTALLED_APPS`
   automatically — edits hot-reload.

   > For local (non-Docker) work — IDE autocomplete, linting, running tests — the
   > plugin is also picked up automatically as a
   > [uv workspace](https://docs.astral.sh/uv/concepts/projects/workspaces/) member
   > of the core repo: run `uv sync --all-packages` in `georiva/` and the plugin is
   > installed editable into the shared virtualenv alongside core.

3. **Start the stack with the override and run your migrations:**

   ```bash
   just up                          # picks up docker-compose.override.yml automatically
   just makemigrations              # generates this plugin's migrations
   just migrate
   ```

4. In the GeoRiva admin, open **Data → Add Data** (or **Feeds → Add feed**), pick
   the pull-feed card and choose your feed.

## Configuration

If your source needs credentials or other runtime settings, read them from the
process environment (`os.environ` / your data source's config) and **declare the
variable names** in `georiva_plugin_info.json`:

```json
"requires_env": [
  {"name": "EXAMPLE_API_KEY", "required": true,
   "description": "API key for the upstream provider (https://example.com/account)"},
  {"name": "EXAMPLE_API_URL", "required": false,
   "description": "Override the default endpoint"}
]
```

`requires_env` is **declaration only** — it lists the variable *names* a plugin
needs, never their values. Operators supply the actual values in the **GeoRiva
stack's `.env`** (or the service `environment`), so they are available to the
web and worker processes at runtime. Leave `requires_env` as `[]` if your plugin
needs none.

## Installing in production

Operators install this plugin by declaring it in a `plugins.toml`:

```toml
[[plugins]]
name = "{{ cookiecutter.project_name }}"
git  = "https://github.com/wmo-raf/{{ cookiecutter.project_slug }}.git"
tag  = "1.0.0"
```

Where that file lives depends on how the server runs GeoRiva:

- **On the published images** it is `deploy/plugins.toml`; `./deploy.sh <version>`
  (or `./deploy.sh plugins`) installs the plugin into a volume every service
  shares. Nothing is rebuilt, and migrations run on startup.
- **On an image they build themselves** it is the repo-root `plugins.toml`, baked
  in at build time, so they rebuild.

Either way they set any `requires_env` values for the stack's services. See the
[Plugin Installation Guide](https://github.com/wmo-raf/georiva/blob/main/docs/plugins/installation.md).
