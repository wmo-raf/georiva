# Plugin Installation Guide

This guide covers how to install and develop GeoRiva source plugins — on a server, in an image you build
yourself, and in local development against a running stack.

**Which section do I want?** A server runs the images CI publishes to `ghcr.io/wmo-raf/` ("published images")
and builds nothing — that is the normal way to run GeoRiva, and its plugins go in `deploy/plugins.toml`. Only
a site that builds its own image (a fork, or its own CI) bakes plugins in with the repo-root `plugins.toml`.

---

## Table of Contents

- [How the plugin system works](#how-the-plugin-system-works)
- [Servers (published images)](#servers-published-images)
- [Building your own image](#building-your-own-image)
- [Local development](#local-development)
- [Creating a new plugin](#creating-a-new-plugin)
- [Reference: environment variables](#reference-environment-variables)

---

## How the plugin system works

A GeoRiva plugin is a standard Python package that is also a Django/Wagtail app. The lifecycle has
two phases:

**Install phase** — the package is made importable. How depends on where you run:

- **Your own image** — `deploy/plugins/install_plugin.sh` copies the plugin to `/georiva/plugins` and
  `pip install`s it into the virtualenv at build time.
- **A server on the published images** — the `georiva-plugins` service installs into the shared
  `/georiva/site-plugins` volume, not into the virtualenv: plugin source goes to `/georiva/site-plugins/src`
  and the dependencies core does not already provide to `/georiva/site-plugins/lib`, as prebuilt wheels only
  (`--only-binary=:all:`) and pinned by core's constraints, so a plugin can never move a version core ships.
- **Local development** — `install_dev_plugins` in `deploy/plugins/utils.sh` installs each checkout under
  `dev-plugins/` as an editable package.

**Discovery phase** — Django needs to know the app label so it can load models, migrations, signals,
and admin hooks. `settings/base.py` scans the directories listed in `GEORIVA_PLUGIN_DIRS` (default:
`/georiva/plugins` and `/georiva/site-plugins/src`) and, for each plugin folder, derives the app's import name from the package it
contains (the package under `src/`) rather than from the folder name — so a plugin checkout can use
any directory name. The derived names are added to `INSTALLED_APPS`. The dev plugin directory
(`GEORIVA_DEV_PLUGIN_DIR`, default `/georiva/dev-plugins`) is also scanned automatically when it exists.

---

## Servers (published images)

A server running the published `ghcr.io/wmo-raf/georiva` images (see `deploy/README.md`) has no
`plugins.toml` baked in and builds nothing. It installs plugins once, into a volume every service shares ([ADR 0035](../adr/0035-source-plugins-install-once-into-a-shared-volume.md)):

```bash
cd deploy
cp plugins.toml.sample plugins.toml   # then list your plugins (git + tag, or url)
./deploy.sh v0.5.0                    # or: docker compose up -d
```

The one-shot `georiva-plugins` service installs the plugins and their dependencies, pinned to the versions core
ships, then exits; the other services wait for it. Re-running is instant while `plugins.toml` and the release are
unchanged; editing the manifest or upgrading reinstalls. On an upgrade `deploy.sh` installs them before it restarts
anything, so a plugin that cannot be installed leaves the server running as it was.

### Updating a plugin

Edit the plugin's `tag` in `plugins.toml` (or add or remove an entry), then:

```bash
./deploy.sh plugins            # --force reinstalls even when nothing changed
```

It reinstalls, prints one line per plugin, and restarts every running service that mounts the plugins volume:
`georiva` first, which runs any plugin migrations, then the rest once it is healthy. Unchanged, it restarts nothing.

```text
install-plugins:   ~ georiva_publisher_forti  0.2.0 → 0.2.1  (git 0.2.1 @ 5703bd8)
install-plugins:   = georiva_source_cds       1.4.0
install-plugins: installed
```

A bare `docker compose up -d` is **not** enough here. It reinstalls into the volume, but compose leaves running
containers alone when only the volume changed, so every service goes on running the plugin code it imported at startup
([ADR 0040](../adr/0040-plugin-updates-restart-what-loads-them.md)). A core upgrade with `./deploy.sh <version>` does not
have this problem: new images recreate every container.

A plugin pinned by branch rather than tag follows that branch, and a new commit does not change `plugins.toml`: use
`./deploy.sh plugins --force` to pick it up. What a server runs is recorded in `installed.json` in the plugins volume.

Removing every entry uninstalls every plugin; an empty or comments-only `plugins.toml` means exactly that. A file
with keys but no `[[plugins]]` entries — usually a misspelt `[[plugin]]` or a single `[plugins]` — is refused
instead, naming what it found, and nothing is installed, removed or restarted.

Limits: it needs internet at install time (no air-gapped mode yet); dependencies need a prebuilt linux/amd64
wheel (the image has no compilers); and `build.sh` / `runtime_setup.sh` must be empty of commands, as they are not
run. A plugin's `requires_env` variables must be passed to the services in `docker-compose.override.yml`; the
installer warns when one is unset in its own container.

## Building your own image

For sites that fork the repo or run their own CI. Plugins declared in the repo-root `plugins.toml` are baked
into the Docker image at build time, so the image is self-contained and starts fast. A server running the
published images does not do this — see [Servers](#servers-published-images).

**Step 1** — copy the sample manifest and edit it:

```bash
cp plugins.toml.sample plugins.toml
```

**Step 2** — declare your plugins. Supported source types:

```toml
# From a GitHub release tag (recommended: reproducible)
[[plugins]]
name = "GeoRiva CDS Plugin"
git  = "https://github.com/wmo-raf/georiva-source-cds.git"
tag  = "1.2.0"

# From a Git repository on another host: the tag, or a branch of that name
[[plugins]]
name = "My Plugin"
git  = "https://gitlab.example/org/my-plugin.git"
tag  = "1.0.0"

# From any Git repository (latest default branch)
[[plugins]]
name = "My Plugin"
git  = "https://github.com/org/my-plugin.git"

# From a direct tarball URL
[[plugins]]
name = "My Plugin"
url  = "https://example.com/my-plugin-1.0.tar.gz"
hash = "abc123def456"   # optional SHA-1 of the plugin contents (on a server, hash is the sha256 of the .tar.gz)

# Disabled — kept in file but skipped during install
[[plugins]]
name    = "Old Plugin"
git     = "https://github.com/org/old-plugin.git"
enabled = false
```

A `tag` the repository does not have fails the build. On GitHub it must be a tag, not a branch.

Each entry is a `[[plugins]]` table, plural and doubled. A misspelt `[[plugin]]` or a single `[plugins]` does not
fail the build: it prints a `WARNING` naming what it found and builds an image with no plugins.

**Step 3** — build and start:

```bash
docker compose build georiva
docker compose up -d
```

---

## Local development

The dev workflow lets you work on plugin source with hot-reload, without rebuilding the image. Your
plugin repos are checked out into `dev-plugins/`, the whole folder is bind-mounted into the stack, and
every plugin inside it is installed as an editable package at container startup.

**Step 1** — copy the dev override template (it already mounts the whole `dev-plugins/` folder):

```bash
cp docker-compose.override.sample.yml docker-compose.override.yml
```

The template bind-mounts `./dev-plugins:/georiva/dev-plugins` into the app, every Celery worker and beat —
there are no per-plugin mount lines to add. It does **not** cover the consumer (`georiva-minio-consumer`): it only queues
tasks, and its entry point does not install dev plugins.

**Step 2** — clone the plugin repos you want to work on into `dev-plugins/`:

```bash
mkdir -p dev-plugins
git clone https://github.com/wmo-raf/georiva-source-cds.git dev-plugins/georiva-source-cds
```

The checkout directory name does not matter — discovery derives the import/app name from the package
under `src/`. `dev-plugins/` is gitignored, so these checkouts stay out of the core repo. You do **not**
need to declare dev plugins in `plugins.toml`; every subdirectory of `dev-plugins/` is auto-discovered.

**Step 3** — start the stack with the override:

```bash
just up    # picks up docker-compose.override.yml automatically when it exists
# or: docker compose -f docker-compose.yml -f docker-compose.dev.yml -f docker-compose.override.yml up -d
```

At startup, `install_dev_plugins` runs `pip install -e` against each plugin in the live bind-mount.
This is a normal isolated build, so it needs network access for the build tools as well as for the
plugin's own dependencies (only the build-time `install_plugin.sh` uses `--no-build-isolation`).
Settings auto-discovers the plugins and adds them to `INSTALLED_APPS`, so edits to plugin source are
reflected immediately.

**Step 4** — run migrations for your plugin's models:

```bash
just makemigrations   # create migration files for new models
just migrate          # apply them
```

> **Local (non-Docker) tooling:** a plugin checked out under `dev-plugins/` is also a member of the
> repo's uv workspace overlay. Run `uv sync --all-packages` at the repo root to install core and every
> checked-out plugin editable into one shared virtualenv — handy for IDE autocomplete, type-checking,
> and running tests outside Docker.

---

## Creating a new plugin

Use the cookiecutter template in `source-plugin-boilerplate/` to scaffold a new plugin. It generates a
flat repo (`georiva-source-<provider>/` with `pyproject.toml` + `src/<module>/` at its root):

```bash
uvx cookiecutter source-plugin-boilerplate
```

The generated plugin is a standard Django/Wagtail app. The key files to implement:

| File | Purpose |
|------|---------|
| `models.py` | **Required.** Your `DataFeed` subclass — operator config + the `COLLECTIONS` spec (collections/variables it creates, via `parse_collection_defs`) |
| `source.py` | **Required.** Your `BaseDataSource` subclass — what files to fetch and how to build each `FileRequest` |
| `apps.py` | A plain `AppConfig`. **No registration code** — GeoRiva auto-discovers every `DataFeed` subclass and builds its admin form + setup wizard |
| `migrations/` | Django migrations for your `DataFeed` model (run `makemigrations`) |
| `wagtail_hooks.py` | Optional — extra Wagtail admin customisation only; feed registration is automatic |

See the [Source Plugin Contract](../architecture/plugin-parameter-contract.md) for the full component
specification. Reference implementations: the standalone
[`georiva-source-chirps`](https://github.com/wmo-raf/georiva-source-chirps) and
[`georiva-source-ecmwf`](https://github.com/wmo-raf/georiva-source-ecmwf) plugins.

### Plugin package layout

A plugin is a flat Python package: its repository root **is** the package project. `pyproject.toml`
(PEP 621) and `src/<module>/` live at the repo root — there is no nested `plugins/<module>` directory,
no `setup.py`, and no `requirements/` directory.

```
georiva-my-plugin/            ← git repo root = package project
├── pyproject.toml            ← [project] metadata + [project.dependencies]
├── georiva_plugin_info.json
└── src/
    └── georiva_my_plugin/    ← the Python package (the Django app)
        ├── __init__.py
        ├── apps.py
        ├── models.py
        └── ...
```

The import/app name is the package directory under `src/` (`georiva_my_plugin` above) — a valid Python
identifier (lowercase, underscores, no hyphens). The **checkout directory** name is free: discovery
reads the name from the package, not the folder, so cloning the repo under its natural
`georiva-my-plugin` name works fine.

A plugin declares only its own extra dependencies in `[project.dependencies]`; it does **not** depend on
`georiva` — the core package is provided by the runtime environment (the image, or the dev workspace).

### Contributing routes and a page

A plugin reaches the public surface through two discovery-only conventions — there is no registry to
register with and no settings list of what is routed, so a plugin cannot be installed and routed
separately.

**Routes under `/api/`** (ADR 0028): publish an `api_urls` module with a `urlpatterns` list.

```python
# src/georiva_my_plugin/api_urls.py
from django.urls import path

from .views import ThingListView, ThingView

app_name = "georiva_my_plugin"

urlpatterns = [
    path("things/", ThingListView.as_view(), name="things"),
    path("things/<slug:thing>/", ThingView.as_view(), name="thing"),
]
```

Core's own patterns are matched first, so a plugin declaring `stac/` gets a route that can never be
reached. Between plugins the first match wins, in discovery order.

**A plugin proves its own routes' tenancy.** `/api/` is one organisation's whole public service: the
host names the organisation, and a route must never answer one host with another organisation's
rows. Core checks only part of that for a plugin. Its public-API sweep reads every plugin route
without a parameter (`things/` above) on one organisation's host and fails if another
organisation's name appears. But core's test data has no rows of the plugin's, so this catches only
a listing that leaks core's data. A slug route (`things/<slug:thing>/`) core cannot drive at all: the
slug names the plugin's own rows, and only the plugin knows how to make them. So a plugin with
routes ships tests like the ones below, one for each listing and slug route:

- another organisation's row is not found on this host, and is not listed there;
- the same row is served on its own organisation's host, which proves the first test is not passing
  only because the route 404s everything;
- where two organisations use the same slug, each host serves its own row. Slugs are unique only
  within an organisation, so a lookup that ignores the host serves whichever row it finds first.

```python
# src/georiva_my_plugin/tests/test_api_tenancy.py
from django.test import TestCase
from django.urls import reverse

from georiva.organisations.testing import make_organisation, org_host

from ..models import Thing


class ThingTenancyTests(TestCase):
    def setUp(self):
        self.kenya = make_organisation("kenya")
        self.uganda = make_organisation("uganda")
        Thing.objects.create(organisation=self.uganda, slug="uganda-only", name="Uganda's thing")

    def get(self, host, *args):
        name = "georiva_my_plugin:thing" if args else "georiva_my_plugin:things"
        return self.client.get(reverse(name, args=args), HTTP_HOST=org_host(host))

    def test_another_organisation_s_thing_is_not_found_on_this_host(self):
        self.assertEqual(self.get("kenya", "uganda-only").status_code, 404)

    def test_the_same_thing_is_served_on_its_own_organisation_s_host(self):
        self.assertEqual(self.get("uganda", "uganda-only").status_code, 200)

    def test_another_organisation_s_thing_is_not_listed_on_this_host(self):
        self.assertNotContains(self.get("kenya"), "Uganda")

    def test_a_shared_slug_serves_this_organisation_s_own_thing(self):
        Thing.objects.create(organisation=self.kenya, slug="shared", name="Kenya's thing")
        Thing.objects.create(organisation=self.uganda, slug="shared", name="Uganda's thing")
        self.assertContains(self.get("kenya", "shared"), "Kenya's thing")
        self.assertNotContains(self.get("kenya", "shared"), "Uganda")
```

The tests are anonymous, so a row that should be served must be one an anonymous caller may see:
if your model has a visibility, make these rows public.

**A page for a built bundle** (ADR 0039): ship the bundle in the package's `static/` folder, where
`collectstatic` collects it, and publish a `web_app` module naming its entry document.

```python
# src/georiva_my_plugin/web_app.py
from georiva.core.web_apps import WebApp

app = WebApp(slug="my-app", index="my_app/index.html", name="My App")
```

`index` is a staticfiles path — the same path `{% static %}` would take. The page is then served at
`/app/my-app/`, and **every unknown sub-path under it serves the same document**, which is what
client-side routing and shareable URLs need. A sub-path whose last segment contains a dot is a 404
instead: a bundle's assets are served from `/static/`, and answering a script request with HTML hides
the real error. The document is sent `Cache-Control: no-cache`, so replacing a bundle takes effect at
once.

`slug` is only a default. Operators rename the mount with `GEORIVA_WEB_APP_MOUNTS`, and a plugin should
reverse its own page by `reverse("web_app_georiva_my_plugin")` rather than writing the path down.

`WebApp` takes three more optional fields:

- `icon` and `description` — how the public portal's Apps menu presents the app: a Bootstrap Icons name
  (`"cloud-sun"`, without the `bi-`) and a sentence saying what it is for. Both are defaults; each
  organisation's editors may restate them for their own site.
- `links_for(request, variables)` — returns `{variable_pk: [AppLink]}`: where the app shows each of those
  Variables ([ADR 0063](../adr/0063-an-app-says-which-variables-it-shows-and-where.md)). It is asked once for
  a whole page's Variables, so answer in one query. It may also accept `run` and `time` keywords, the run and
  valid time on screen. An app that declares none is never offered as a place to view a Variable.

```python
from georiva.core.web_apps import AppLink, WebApp


def links_for(request, variables, run=None, time=None):
    return {v.pk: [AppLink(label="Wind", query={"layer": v.slug})] for v in variables if v.slug == "wind-speed"}


app = WebApp(slug="my-app", index="my_app/index.html", name="My App", icon="cloud-sun", links_for=links_for)
```

For a link to the app in the admin, put `core.menus.open_web_app_item(__package__)` in your plugin's own
submenu under Apps; core never adds an app to the menu by itself.

Operators: `/app/` is reserved for plugin pages instance-wide, so a Wagtail page with the slug `app` at
the root of a page tree would not be reachable. Setting `GEORIVA_WEB_APP_PATH_PREFIX=` (empty) mounts
apps at the site root — `/my-app/` — which shares a space with your own page slugs. A label that would
take a path core answers on (`api`, `admin`, `static`, …) is refused and logged; so is a label two
plugins both want, where a name you set in `GEORIVA_WEB_APP_MOUNTS` wins over a plugin's default.

### Distributing your plugin

Once the plugin is ready for production use:

1. Push to a GitHub repository following the layout above
2. Create a release tag (e.g. `1.0.0`)
3. Operators declare it in their `plugins.toml`:

```toml
[[plugins]]
name = "My Plugin"
git  = "https://github.com/org/georiva-my-plugin.git"
tag  = "1.0.0"
```

---

## Reference: environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `GEORIVA_PLUGIN_DIR` | `/georiva/plugins` | Where plugins baked into your own image are copied at build time |
| `GEORIVA_PLUGIN_DIRS` | `/georiva/plugins,/georiva/site-plugins/src` | Comma-separated list of dirs settings scans for `INSTALLED_APPS` |
| `GEORIVA_DEV_PLUGIN_DIR` | `/georiva/dev-plugins` | Dir for bind-mounted dev plugins; auto-added to `GEORIVA_PLUGIN_DIRS` when it exists |
| `GEORIVA_STRICT_PLUGIN_ENV` | `false` | When `true`, a plugin's missing required `requires_env` variable is a `manage.py check` error instead of a warning |
| `GEORIVA_WEB_APP_PATH_PREFIX` | `app/` | Prefix reserved for plugin pages (ADR 0039). Empty mounts them at the site root |
| `GEORIVA_WEB_APP_MOUNTS` | _(empty)_ | Rename a plugin's page mount, e.g. `georiva_forecast_viewer=viewer` serves it at `/app/viewer/` |
