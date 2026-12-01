# syntax=docker/dockerfile:1
#
# Layer order follows how often each input changes, so a small edit rebuilds
# little:
#
#   OS packages  →  UID/GID user  →  core's locked deps + plugins  →  core source
#
# Nothing in the `deps` stage reads core's source. The dev image is built from
# `deps` alone (it bind-mounts the source), so a code edit does not rebuild it;
# prod adds the source and installs core on top as a thin layer of its own, so a
# code-only release ships megabytes, not the whole venv.
ARG UID=9999
ARG GID=9999

# uv — pinned. Copied into `deps` and bind-mounted into `prod`, never shipped.
FROM ghcr.io/astral-sh/uv:0.11.25 AS uv

# =============================================================================
# deps — core's locked dependencies and any baked-in plugins, in one venv
# =============================================================================
FROM ghcr.io/osgeo/gdal:ubuntu-small-3.12.1 AS deps

# Install build-time dependencies. Above the UID/GID args, so builds for
# different users share this layer. The base image's docker-clean deletes every
# downloaded .deb after an install, which would leave the apt cache mount
# holding lists only; with it gone, a rebuild of this layer downloads nothing
# it already has. The .debs stay in the cache mount, never in a layer.
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean && \
    echo 'Binary::apt::APT::Keep-Downloaded-Packages "true";' > /etc/apt/apt.conf.d/keep-cache && \
    rm -f /etc/apt/sources.list.d/apache-arrow* && \
    apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    curl \
    git \
    gosu \
    libgeos-dev \
    libpq-dev \
    python3-dev \
    python3-pip \
    python3-venv

COPY --from=uv /uv /usr/local/bin/uv

ARG UID
ARG GID

# Create group and user
RUN if getent group $GID > /dev/null; then \
        existing_group=$(getent group $GID | cut -d: -f1); \
        if [ "$existing_group" != "georiva_docker_group" ]; then \
            groupmod -n georiva_docker_group "$existing_group"; \
        fi; \
    else \
        groupadd -g $GID georiva_docker_group; \
    fi && \
    useradd --shell /bin/bash -u $UID -g $GID -o -c "" -m georiva -l || exit 0

# Create /georiva owned by the build user before dropping privileges.
RUN mkdir -p /georiva/app && chown -R $UID:$GID /georiva

USER $UID:$GID
WORKDIR /georiva/app

# Seed the venv with pip/setuptools/wheel. uv installs into this venv via
# UV_PROJECT_ENVIRONMENT, and `uv sync --inexact` below preserves these tools —
# the plugin installer (deploy/plugins/install_plugin.sh) relies on venv/bin/pip.
RUN python3 -m venv /georiva/venv \
    && /georiva/venv/bin/pip install --upgrade pip setuptools wheel

ENV PIP_CACHE_DIR=/tmp/georiva_pip_cache \
    UV_CACHE_DIR=/tmp/georiva_uv_cache \
    UV_PROJECT_ENVIRONMENT=/georiva/venv \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0

# Install ONLY core's locked dependencies, reproducibly from georiva/uv.lock.
# Bind-mounting lock+pyproject keeps this expensive layer cached until
# dependencies actually change.
#
# Then what a server-installed plugin may add but never move: core's locked
# versions, as pip constraints (ADR 0035). The .pth puts the shared
# plugin-dependency directory on the path *after* the venv's site-packages, so
# core always wins.
RUN --mount=type=cache,mode=777,target=$UV_CACHE_DIR,uid=$UID,gid=$GID \
    --mount=type=bind,source=georiva/uv.lock,target=/georiva/app/uv.lock \
    --mount=type=bind,source=georiva/pyproject.toml,target=/georiva/app/pyproject.toml \
    uv sync --frozen --no-dev --no-install-project --inexact \
    && uv export --frozen --no-dev --no-hashes --no-emit-project --output-file /georiva/constraints.txt \
    && echo /georiva/site-plugins/lib > "$(/georiva/venv/bin/python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')/georiva-site-plugins.pth"

# Install plugins at build time
COPY --chown=$UID:$GID ./deploy/plugins/*.sh /georiva/plugins/
COPY --chown=$UID:$GID ./deploy/plugins/parse_plugins_toml.py /georiva/plugins/

# Optionally bake in a plugins.toml manifest. The `[l]` character class makes this
# a glob — it still matches plugins.toml, but an absent file is a no-op rather than
# a build error. Do NOT "correct" it to plugins.toml[l]; that matches nothing.
COPY --chown=$UID:$GID plugins.tom[l] /georiva/

# Drop back to root so install_plugin.sh can chown + gosu
USER root

# Install any plugins declared in plugins.toml. Plugins never declare core as a
# dependency, so they install here without core's source being present.
ARG GEORIVA_PLUGIN_LIST_FILE=""
RUN --mount=type=cache,mode=777,target=$PIP_CACHE_DIR,uid=$UID,gid=$GID \
    manifest="${GEORIVA_PLUGIN_LIST_FILE:-/georiva/plugins.toml}"; \
    if [ -f "$manifest" ]; then \
        echo "Installing plugins from manifest: $manifest"; \
        tmpfile=$(mktemp); \
        /georiva/venv/bin/python3 /georiva/plugins/parse_plugins_toml.py "$manifest" > "$tmpfile" || { rm -f "$tmpfile"; exit 1; }; \
        while IFS= read -r args_line; do \
            [ -z "$args_line" ] && continue; \
            echo "Processing: $args_line"; \
            echo "$args_line" | xargs /georiva/plugins/install_plugin.sh || { rm -f "$tmpfile"; exit 1; }; \
        done < "$tmpfile"; \
        rm -f "$tmpfile"; \
    else \
        echo "No plugins manifest found at $manifest, skipping."; \
    fi

# Restore non-root user for the remainder of the stage
USER $UID:$GID

# A plugin's pip install may have moved one of core's locked versions. Put the
# lock back, so core wins in dev and prod alike (ADR 0035). A no-op when no
# plugin touched a locked package.
RUN --mount=type=cache,mode=777,target=$UV_CACHE_DIR,uid=$UID,gid=$GID \
    --mount=type=bind,source=georiva/uv.lock,target=/georiva/app/uv.lock \
    --mount=type=bind,source=georiva/pyproject.toml,target=/georiva/app/pyproject.toml \
    uv sync --frozen --no-dev --no-install-project --inexact

# =============================================================================
# Runtime base — shared between prod and dev
# Sets up OS-level runtime dependencies, user, and tools.
# =============================================================================
FROM ghcr.io/osgeo/gdal:ubuntu-small-3.12.1 AS runtime-base

ENV POSTGRES_VERSION=18 \
    DOCKER_USER=georiva

# Install runtime dependencies (no compilers, no -dev headers)
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean && \
    echo 'Binary::apt::APT::Keep-Downloaded-Packages "true";' > /etc/apt/apt.conf.d/keep-cache && \
    rm -f /etc/apt/sources.list.d/apache-arrow* && \
    apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    lsb-release \
    libgeos-c1v5 \
    libpq5 \
    gosu \
    git \
    && install -d /usr/share/postgresql-common/pgdg \
    && curl -fsSL --retry 3 -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc \
        https://www.postgresql.org/media/keys/ACCC4CF8.asc \
    && echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] http://apt.postgresql.org/pub/repos/apt/ $(lsb_release -cs)-pgdg main" \
        > /etc/apt/sources.list.d/pgdg.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends postgresql-client-$POSTGRES_VERSION

ARG UID
ARG GID

# Create matching group and user
RUN if getent group $GID > /dev/null; then \
        existing_group=$(getent group $GID | cut -d: -f1); \
        if [ "$existing_group" != "georiva_docker_group" ]; then \
            groupmod -n georiva_docker_group "$existing_group"; \
        fi; \
    else \
        groupadd -g $GID georiva_docker_group; \
    fi && \
    useradd --shell /bin/bash -u $UID -g $GID -o -c "" -m georiva -l || exit 0

# /var/tmp/georiva is scratch space. /georiva/site-plugins is the mount point of
# the georiva-plugins volume, owned by the app user so a fresh named volume
# inherits it and the one-shot installer can write to it. /georiva/app is where
# prod copies the source and dev bind-mounts it.
RUN mkdir -p /var/tmp/georiva /georiva/site-plugins /georiva/app \
    && chown $UID:$GID /var/tmp/georiva /georiva/site-plugins /georiva/app

ENV PATH="/georiva/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1


# =============================================================================
# Production target
# =============================================================================
FROM runtime-base AS prod

ARG UID
ARG GID

USER $UID:$GID

# The venv with core's deps and plugins, and the plugin scripts. These change
# only with uv.lock or plugins.toml.
COPY --from=deps --chown=$UID:$GID /georiva/venv /georiva/venv
COPY --from=deps --chown=$UID:$GID /georiva/plugins /georiva/plugins
COPY --from=deps --chown=$UID:$GID /georiva/constraints.txt /georiva/constraints.txt

# Core itself, installed non-editable on top of the deps already in the venv.
# This layer holds only what the install adds (the package, its dist-info and
# the `georiva` script). Bytecode is compiled for core alone: compiling the
# whole site-packages, as UV_COMPILE_BYTECODE does, would rewrite files the
# layer below already holds.
COPY --chown=$UID:$GID ./georiva /georiva/app
WORKDIR /georiva/app
RUN --mount=type=bind,from=uv,source=/uv,target=/usr/local/bin/uv \
    --mount=type=cache,mode=777,target=/tmp/georiva_uv_cache,uid=$UID,gid=$GID \
    UV_CACHE_DIR=/tmp/georiva_uv_cache \
    UV_PROJECT_ENVIRONMENT=/georiva/venv \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0 \
    uv sync --frozen --no-dev --inexact --no-editable \
    && python -m compileall -q "$(python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')/georiva"

# After core, so an entrypoint edit re-copies one small file and nothing else.
COPY --chown=$UID:$GID ./docker-entrypoint.sh /georiva/docker-entrypoint.sh

WORKDIR /georiva/app/src/georiva

ENV DJANGO_SETTINGS_MODULE='georiva.config.settings.production'

ENTRYPOINT ["/georiva/docker-entrypoint.sh"]
CMD ["gunicorn-wsgi"]


# =============================================================================
# Development target
# Expects source code to be bind-mounted at /georiva/app.
# Includes dev tools and auto-reload support. Built from `deps` alone, so
# editing the source never rebuilds it.
# =============================================================================
FROM runtime-base AS dev

ARG UID
ARG GID

USER $UID:$GID

COPY --from=deps --chown=$UID:$GID /georiva/venv /georiva/venv
COPY --from=deps --chown=$UID:$GID /georiva/plugins /georiva/plugins
COPY --from=deps --chown=$UID:$GID /georiva/constraints.txt /georiva/constraints.txt

# Tools only this image needs. `watchfiles` drives the auto-reloaders; `lxml`
# is what the XSD-validating tests need to run rather than skip — the WMTS
# capabilities document is held to OGC's own schema, and a skipped schema test
# reads exactly like a passing one. Installed here rather than declared as a
# dependency group because the builder syncs `--no-dev` and prod copies that
# same venv: a group would install nowhere, and the runtime image must not
# carry test-only packages.
ENV PIP_CACHE_DIR=/tmp/georiva_pip_cache
RUN --mount=type=cache,mode=777,target=$PIP_CACHE_DIR,uid=$UID,gid=$GID \
    /georiva/venv/bin/pip install watchfiles lxml

# Core is not installed here — the bind-mounted source is on PYTHONPATH. This
# stands in for the `georiva` console script prod gets from [project.scripts].
COPY --chown=$UID:$GID --chmod=0755 <<'EOF' /georiva/venv/bin/georiva
#!/bin/sh
exec /georiva/venv/bin/python /georiva/app/src/georiva/manage.py "$@"
EOF

# Source is bind-mounted — add it to PYTHONPATH directly
ENV PYTHONPATH="/georiva/app/src:$PYTHONPATH"

WORKDIR /georiva/app/src/georiva

COPY --chown=$UID:$GID ./docker-entrypoint.sh /georiva/docker-entrypoint.sh

ENV DJANGO_SETTINGS_MODULE='georiva.config.settings.dev'

ENTRYPOINT ["/georiva/docker-entrypoint.sh"]
CMD ["django-dev"]
