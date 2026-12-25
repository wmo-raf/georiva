# Contributing to GeoRiva

Thanks for your interest in contributing to GeoRiva. This guide covers how to set up a development environment, the
conventions we follow, and how to submit your work.

---

## Getting Oriented

Before diving into code, it's worth reading the [Architecture Design Document](architecture/README.md) to understand how
the system is structured. The [Open Questions](architecture/README.md#11-open-questions--discussion-points) section is a
good starting point if you're looking for areas where input is especially valuable.

---

## Development Setup

### Prerequisites

- Docker and Docker Compose (v2+)
- Python 3.12+ and [uv](https://docs.astral.sh/uv/) (core declares `requires-python = ">=3.12"`; the app runs
  inside Docker, and uv manages dependencies + the local dev virtualenv)
- [just](https://just.systems/man/en/packages.html) 1.58+, the task runner for dev recipes (`brew install just`,
  `cargo install just`, or your distro's package; `uv tool install rust-just` also works). Optional, since every recipe
  is a thin wrapper you can run by hand, but the docs use it throughout
- Node.js 20+ (for frontend tooling, if applicable)
- Git

### Running the Stack

The whole stack runs in Docker, driven by [just](https://just.systems) recipes (`just` lists them all). For development (hot-reload, source mounted):

```bash
just build           # build dev images
just up              # start the stack with auto-reload (`just up -d` to detach)
just logs            # tail all service logs
just logs app        # tail just the Django app
just down            # stop
```

Equivalently, without just:

```bash
cp .env.sample .env  # then edit required values
touch deploy/plugins.toml   # `just up` does this: the plugin installer bind-mounts it
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d
```

Either way, `.env` must name the Docker network the stack joins (`GEORIVA_NETWORK_NAME`). The network is external,
so create it once: `docker network create <name>`.

Once up, the app is at http://localhost and the STAC Browser at http://localhost/stac-browser/. See the project
[README](../README.md#development-setup) for the full quick-start.

### Managing Python dependencies (uv)

Dependencies are managed with [uv](https://docs.astral.sh/uv/). The core package is a standalone uv project: its
dependencies live in `georiva/pyproject.toml` (`[project.dependencies]`) and are pinned in `georiva/uv.lock` (both
committed — there is no `requirements.txt`). The Docker image installs from that lockfile.

Add or remove core dependencies with the `just` recipes — they edit `georiva/pyproject.toml` + `georiva/uv.lock`, then
refresh the local venv:

```bash
just uv-add "some-package>=1.2"    # add a runtime dependency
just uv-add-dev pytest             # add a dev-only dependency
just uv-remove some-package        # remove one
```

Commit `georiva/pyproject.toml` and `georiva/uv.lock` together, then rebuild the image (`just build`) so the
container picks up the change.

For local (non-Docker) work — IDE autocomplete, type-checking, running tests outside Docker — `uv sync --all-packages`
at the repo root creates one virtualenv with core and every plugin checked out under `dev-plugins/` installed editable.
See the [Plugin Installation Guide](plugins/installation.md#local-development) for the plugin dev workflow.

The tile server (`titiler-app/`) is a second, separate uv project with its own `titiler-app/pyproject.toml` and
`titiler-app/uv.lock`; its image installs exactly that lock. Change its dependencies from inside that directory
(`cd titiler-app && uv add "some-package==1.2"`), commit both files, and check tiles with `just titiler-test`.

#### Security advisories

Dependabot alerts on advisories GitHub has reviewed. Projects publish on their own repository first, and some of those
advisories never get that far, so a weekly workflow (`.github/workflows/upstream-advisories.yml`) reads each locked
package's repository and opens one issue per package for anything of medium severity or above that applies to a version
we lock. `just advisories` prints what it would report.

To close such an issue, upgrade the package, or add the advisory to `.github/upstream-advisories.toml` with the reason
it does not apply to us. Closing it without either only brings a new issue the next week. The same file says where to
look for a package whose PyPI page does not link its GitHub repository.

### Common management commands

`georiva` inside the container is an alias for `python manage.py`. Useful commands:

```bash
just shell                                       # shell into the app container
just migrate                                     # apply migrations
just makemigrations                              # create migrations
docker compose exec georiva python manage.py createsuperuser
docker compose exec georiva python manage.py setup_minio       # buckets, policies, Redis notifications
```

### Running Tests

Django tests run in the app container, through `just test`. Do not run `georiva test` from a shell in the container:
its database connection goes through PgBouncer, which cannot create the test database, and its Redis is the live
stack's. `just test` points the run at the database directly and at Redis databases of its own, keeps the test
database between runs, and runs in parallel.

```bash
just test georiva.ingestion.tests                # one app's tests, in parallel
just test --parallel 1 georiva.ingestion.tests   # serially, e.g. for pdb
just test-worktree 1 georiva.stac.tests          # from a git worktree (slot 1–9, one per worktree)
just titiler-test                                # the tile server's tests, on the host
just stac-browser-test                           # our STAC Browser config's tests, in a Node container
just admin-js-test                               # tests of the admin scripts, core's and the Download access page's (core/tests/js), in a Node container
just advisories-test                             # the upstream advisory check, on the host
```

`GEORIVA_TEST_WORKERS` in `.env` sets how many workers run (unset = half the cores).

### Before you push

```bash
just format    # sorts imports, applies ruff's safe fixes, formats
just lint      # what CI runs: the same checks, reporting only
```

CI runs `just lint` and fails the pull request on any difference. It also runs the Django, Titiler and
STAC Browser config tests and checks for missing migrations. Rules live in `ruff.toml` at the repo root.

The **Plugins** jobs run each known plugin's tests against your change. They do not block a merge; what to do when one is
red is in [What a plugin may rely on](plugins/what-a-plugin-may-rely-on.md#how-it-is-checked).

---

## Ways to Contribute

### Architecture Feedback

The system is still in its early stages. Opening an issue or discussion to challenge a design decision is just as
valuable as writing code.

### Source Plugins

If you work with a geospatial data provider (weather models, satellite products, reanalysis datasets), building a source
plugin is one of the most impactful contributions. A source plugin is a Wagtail app that implements the source plugin
contract — see the architecture doc's [Source Plugins section](architecture/README.md#31-path-a-source-plugins) for the
design. For reference implementations, look at the standalone example plugins
[`georiva-source-chirps`](https://github.com/wmo-raf/georiva-source-chirps) and
[`georiva-source-ecmwf`](https://github.com/wmo-raf/georiva-source-ecmwf) (and
[`georiva-source-cds`](https://github.com/wmo-raf/georiva-source-cds)), and use the cookiecutter template in
`source-plugin-boilerplate/` to scaffold a new one.

Key references for plugin authors:

- [Plugin Installation Guide](plugins/installation.md) — how to install plugins in production and how to set up the
  local dev bind-mount workflow for working on a plugin against a live GeoRiva stack
- [Parameter Contract & Setup Wizard](architecture/plugin-parameter-contract.md) — the full plugin component contract
  (`BaseDataSource`, `DataFeed`, `CollectionDefinition`) and implementation checklist
- [Download Deduplication](architecture/download-dedup.md) — how to avoid re-fetching data already ingested
- [Storage Architecture](plugins/storage.md) — how to read and write files using the multi-bucket storage system

### Processes and product templates

If you have domain expertise — climate indices, agricultural or hydrological products, forecast post-processing — a
**process** or a **product template** is the most useful thing you can contribute. A process is one operator a
workflow calls by id (`@process` in `processing/workflows/`); a product template is a ready-made workflow users
accept as a product of their own. The engine owns the run loop, so neither needs engine changes. See
[ADR 0066](adr/0066-products-are-workflows.md) and [Derived Products](plugins/derived-products.md).

Numerical operations belong in `geoprocessing/` — a pure, non-Django library shared by write-side derivation and
read-side analysis, so anything you add there is unit-testable without a database and reusable on both sides.

### Analysis Modules

Read-side analysis (compute on request, return, don't persist) is intended to be pluggable too, but that contract does
not exist yet — the two shipped modules are wired directly. If you want to help design it, see
the [Analysis Layer section](architecture/README.md#7-analysis-layer) and open questions
[§11.1](architecture/README.md#111-read-side-analysis-plugin-contract).

### Bug Fixes and Improvements

Check the issue tracker for bugs labeled `good first issue` or `help wanted`. These are scoped to be approachable
without deep knowledge of the full system.

### Documentation

Improvements to documentation are always welcome — whether that's fixing typos, clarifying explanations, or adding
examples.

---

## Workflow

### Branching

We use a simple branching model:

- `main` — stable, deployable state, and the base for all work
- Feature branches — branched from `main`, named `type/short-description`, merged back via pull request (a merge commit; the branch's commits are kept)

```
main
  └── feat/gfs-source-plugin
  └── fix/item-datetime-indexing
  └── docs/plugin-authoring-guide
```

### Submitting Changes

1. Fork the repository and create a branch from `main`
2. Make your changes, keeping commits focused and descriptive
3. Add or update tests for any new functionality
4. Run `just format`, and make sure `just lint` and the test suite pass
5. Open a pull request against `main` with a clear description of what the change does and why

### Pull Request Guidelines

- Keep PRs focused on a single concern. If you find something unrelated that needs fixing, open a separate PR.
- Include context in the PR description. Link to relevant issues or architecture doc sections.
- If the PR changes the architecture or introduces a new pattern, update the relevant documentation.
- For new plugins (source or analysis), include a brief README in the plugin directory explaining what it does and how
  to configure it.

---

## Code Conventions

### Commit Messages

Subjects follow `type(scope): summary` — `feat`, `fix`, `docs`, `chore`, `refactor` or `test`, then the app or area
touched, then what the change does in the imperative mood:

```
fix(harvest): refuse a statistic as a Fixed field, and say why its runs stick
feat(admin): a feed's runs or deliveries as a month calendar
```

For non-trivial changes, include a brief body explaining the reasoning:

```
refactor(core): add a primary key and real foreign keys to Item

Item was a hypertable, so it had no primary key and nothing could
reference it with a constraint; orphaned assets accumulated. Its reads
name a collection, not a time window, so a plain table loses nothing.
```

### Django / Wagtail

- Models go in the appropriate app's `models.py` (or `models/` package for larger apps).
- Keep business logic out of views — use service functions or model methods.
- Use Django's migration system. Don't modify migrations by hand unless you know what you're doing.
- Plugin apps should be self-contained and not import from other plugins.

---

## Getting Help

If you're unsure about anything — whether it's how something works, where to put your code, or whether an idea fits the
project — just open an issue or start a discussion. There are no bad questions when a project is this early.
