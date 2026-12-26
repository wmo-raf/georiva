# GeoRiva dev tasks. Dev only: production uses plain `docker compose`.
# Run `just` to list recipes. Needs just >= 1.58 (https://just.systems).

set dotenv-load
set shell := ["bash", "-euo", "pipefail", "-c"]

# docker-compose.override.yml is gitignored and per-developer (e.g. it mounts
# dev-plugins/); it joins the stack automatically when the file exists.
override := if path_exists(justfile_directory() / "docker-compose.override.yml") == "true" { " -f docker-compose.override.yml" } else { "" }
dc := "docker compose -f docker-compose.yml -f docker-compose.dev.yml" + override

# Short names for compose services. Anything not listed passes through as is,
# so `just logs georiva-db` works too.
svc_fn := '''
svc() {
  case "$1" in
    app) echo georiva ;;
    default) echo georiva-celery-default-worker ;;
    ingestion) echo georiva-celery-ingestion-worker ;;
    processing) echo georiva-celery-processing-worker ;;
    bookkeeping) echo georiva-celery-bookkeeping-worker ;;
    previews) echo georiva-celery-previews-worker ;;
    beat) echo georiva-celery-beat ;;
    titiler) echo georiva-titiler-app ;;
    *) echo "$1" ;;
  esac
}
'''

# Resolve the aliases in $@ into a `targets` array.
resolve := svc_fn + '''
targets=()
for s in "$@"; do targets+=("$(svc "$s")"); done
'''

_default:
    @just --list

# ======================
# Stack
# ======================

# Start the stack; extra args go to compose, e.g. `just up -d`
up *args:
    @touch deploy/plugins.toml  # bind-mounted by georiva-plugins; Docker would create a directory if absent
    {{ dc }} up {{ args }}

# Stop and remove the stack
down *args:
    {{ dc }} down {{ args }}

# Stop containers without removing them
stop *args:
    {{ dc }} stop {{ args }}

# Restart all services, or the named ones: `just restart ingestion beat`
[positional-arguments]
restart *services:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ resolve }}
    {{ dc }} restart ${targets[@]+"${targets[@]}"}

# Build images; extra args go to compose
build *args:
    {{ dc }} build {{ args }}

# List containers
ps:
    {{ dc }} ps

# Print the resolved compose config
config:
    {{ dc }} config

# Follow logs for all services, or the named ones: `just logs ingestion`
[positional-arguments]
logs *services:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ resolve }}
    {{ dc }} logs -f --tail 100 ${targets[@]+"${targets[@]}"}

# Shell into a service (default: app): `just shell ingestion`
[positional-arguments]
shell service="app":
    #!/usr/bin/env bash
    set -euo pipefail
    {{ svc_fn }}
    {{ dc }} exec "$(svc "$1")" bash

# ======================
# Django
# ======================

migrate:
    {{ dc }} exec georiva georiva migrate

makemigrations:
    {{ dc }} exec georiva georiva makemigrations

# How many parallel test workers `just test` and `just test-worktree` start:
# GEORIVA_TEST_WORKERS from .env, else half the cores Docker has, which leaves
# the machine usable. `--parallel N` in the args wins (the last one counts), so
# `just test --parallel 1 ...` is a serial run, for debugging or pdb.
test_workers := '''
workers="${GEORIVA_TEST_WORKERS:-}"
if [ -z "$workers" ]; then
  workers=$(( $(docker info --format '{{.NCPU}}') / 2 ))
  [ "$workers" -ge 1 ] || workers=1
  # A run's workers share one block of 16 Redis databases (REDIS_BLOCK_SIZE
  # in config/test_runner.py; the bases below are multiples of it).
  [ "$workers" -le 16 ] || workers=16
fi
'''

# Django tests bypass PgBouncer (it cannot CREATE DATABASE) and connect straight
# to georiva-db with the credentials from .env. They also keep off Redis
# database 0, where the stack's cache and broker live: a test run that shared it
# left `testserver` in Wagtail's cached site root URLs and could hand
# test-enqueued tasks to the live workers. REDIS_URL names the run's base
# database, 16; worker k uses 16 + k - 1 (dev Redis has 256 databases, see
# docker-compose.dev.yml), and each worker gets its own Postgres clone.
# e.g. `just test georiva.ingestion.tests -v 2`
test *args:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ test_workers }}
    {{ dc }} exec \
      -e "DATABASE_URL=timescalegis://${GEORIVA_DB_USER}:${GEORIVA_DB_PASSWORD}@georiva-db:5432/${GEORIVA_DB_NAME}" \
      -e "REDIS_URL=redis://georiva-redis:6379/16" \
      georiva georiva test --keepdb --parallel "$workers" {{ args }}

# Django tests for a git worktree, run from inside that worktree.
#
# `just test` execs into the running georiva container, which mounts the main
# checkout: from a worktree it would test the wrong code. This starts a one-off
# container from the main checkout's stack (the only place .env, dev-plugins/
# and the compose override exist) with THIS worktree's code mounted instead.
#
# The slot (1-9) keeps runs apart: slot N has its own test database
# (test_<db>_wtN, cloned per worker as test_<db>_wtN_k) and its own block of 16
# Redis databases from 16 * (N + 1), so it can run alongside `just test` and
# alongside other slots. Two worktrees must not share a slot. A slot's first
# run builds its database from migrations and is slow.
# e.g. `just test-worktree 1 georiva.stac.tests -v 2`
[no-cd]
test-worktree slot *args:
    #!/usr/bin/env bash
    set -euo pipefail
    [[ "{{ slot }}" =~ ^[1-9]$ ]] || { echo "slot must be 1-9, got '{{ slot }}'" >&2; exit 2; }
    worktree=$(git rev-parse --show-toplevel)
    main=$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")
    [ -f "$main/.env" ] || { echo "no .env in the main checkout at $main" >&2; exit 2; }
    cd "$main"
    eval "$(grep -E '^GEORIVA_(DB_(USER|PASSWORD|NAME)|TEST_WORKERS)=' .env)"
    {{ test_workers }}
    files=(-f docker-compose.yml -f docker-compose.dev.yml)
    [ -f docker-compose.override.yml ] && files+=(-f docker-compose.override.yml)
    docker compose "${files[@]}" run --rm --no-deps -T \
      -v "$worktree/georiva:/georiva/app" \
      -e "DATABASE_URL=timescalegis://${GEORIVA_DB_USER}:${GEORIVA_DB_PASSWORD}@georiva-db:5432/${GEORIVA_DB_NAME}_wt{{ slot }}" \
      -e "REDIS_URL=redis://georiva-redis:6379/$((16 * ({{ slot }} + 1)))" \
      georiva manage test --keepdb --noinput --parallel "$workers" {{ args }}

# Titiler tests run on the host (the image ships no tests): pytest at the HTTP
# boundary with Redis, Django and storage faked, see titiler-app/tests/.
# e.g. `just titiler-test tests/test_wmts_kvp_gettile.py -v`
titiler-test *args:
    cd titiler-app && uv run --frozen pytest {{ args }}

# Run the tests of our STAC Browser config, in a Node container (CI runs this too)
stac-browser-test:
    docker run --rm -v "{{ justfile_directory() }}/deploy/stac-browser":/t:ro -w /t node:22 node --test

# Run the tests of the admin scripts, core's and the Download access page's (core/tests/js), in a Node container (CI runs this too)
admin-js-test:
    docker run --rm -v "{{ justfile_directory() }}/georiva/src/georiva":/t:ro -w /t/core/tests/js node:22 node --test

# Run deploy.sh against throwaway releases and containers (CI runs this too)
deploy-test:
    .github/scripts/test-deploy.sh

# Run the build-time plugin installer against a local git repository (CI runs this too)
install-plugin-test:
    .github/scripts/test-install-plugin.sh

# Record a changed nginx.conf or martin/config.yaml in the compose files, so deploys apply it
deploy-config-hashes:
    .github/scripts/check-compose-drift.sh --write-hashes

# ======================
# Core dependencies (uv, on the host, not in Docker)
# ======================
# Core's deps live in georiva/pyproject.toml + georiva/uv.lock, a standalone uv
# project. These recipes edit them from the core dir, then refresh the
# integrated dev venv (core + any plugins under dev-plugins/). Commit
# georiva/pyproject.toml + georiva/uv.lock afterwards (the root uv.lock is
# gitignored). Quote the package when it has a version specifier or extras.

core_dir := "georiva"

# --no-sync updates pyproject.toml + uv.lock without creating a separate core
# venv; the overlay `uv sync --all-packages` is the env.

# Add a runtime package: `just uv-add "wagtail-foo>=1.2"`
uv-add pkg:
    cd {{ core_dir }} && uv add --no-sync "{{ pkg }}"
    uv sync --all-packages

# Add a dev-only package: `just uv-add-dev pytest`
uv-add-dev pkg:
    cd {{ core_dir }} && uv add --dev --no-sync "{{ pkg }}"
    uv sync --all-packages

# Remove a package: `just uv-remove wagtail-foo`
uv-remove pkg:
    cd {{ core_dir }} && uv remove --no-sync "{{ pkg }}"
    uv sync --all-packages

# Re-lock core (e.g. after hand-editing georiva/pyproject.toml), then refresh
uv-lock:
    cd {{ core_dir }} && uv lock
    uv sync --all-packages

# Refresh the integrated dev venv (core + all checked-out plugins)
uv-sync:
    uv sync --all-packages

# ======================
# Upstream security advisories (on the host, not in Docker)
# ======================
# Advisories that our locked packages' own projects list and Dependabot does not
# know of (#978). CI runs the check weekly and opens issues. Both recipes take
# their dependencies from the script's own header.

advisories_check := ".github/scripts/check_upstream_advisories.py"

# Print the upstream advisories that apply to our lockfiles; needs `gh` signed in
advisories:
    DRY_RUN=1 uv run --script {{ advisories_check }}

# Test the upstream advisory check
advisories-test:
    uv run --no-project --with-requirements {{ advisories_check }} python .github/scripts/test_check_upstream_advisories.py

# ======================
# Lint & format (ruff, on the host, not in Docker)
# ======================
# Rules live in ./ruff.toml and cover core and the Titiler app together. The
# version is pinned: unpinned, a ruff release changes CI's mind about code
# nobody touched. CI runs `just lint`, so this is the only place it is set.

ruff := "ruff@0.15.20"
# The server scripts in deploy/, pinned for the same reason; shellcheck-py
# ships the shellcheck binary as a wheel, so uvx runs it like ruff.
shellcheck := "shellcheck-py==0.10.0.1"

# What CI runs. Reports, changes nothing.
lint:
    uvx {{ ruff }} check .
    uvx {{ ruff }} format --check .
    bash -n deploy/*.sh
    uvx --from {{ shellcheck }} shellcheck deploy/*.sh

# What to run before committing: sorts imports, applies safe fixes, formats.
format:
    uvx {{ ruff }} check --fix .
    uvx {{ ruff }} format .
