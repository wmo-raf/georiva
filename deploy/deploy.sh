#!/usr/bin/env bash
# Install or upgrade this server to a GeoRiva release.
#
#   ./deploy.sh v0.5.0        a release tag (what production should run)
#   ./deploy.sh main          the tip of main — a moving target, for staging
#   ./deploy.sh sha-abc1234   one commit of main, as CI tagged its images
#   ./deploy.sh plugins       apply an edited plugins.toml (--force: reinstall)
#
# Checks out that version of deploy/, writes GEORIVA_TAG into .env, pulls the
# images, installs that version's plugins beside the live ones and restarts the
# stack. Until the restart nothing running has changed, so a failure before it
# puts the checkout and tag back as they were. Rollback is the same command with
# the older version. See README.md.
#
# Everything runs from main(), called on the last line: the checkout below can
# replace this very file, and bash reads a script as it goes, so it must have
# read all of it before anything changes.

set -euo pipefail

# The published georiva image's user, and the timescaledb-ha image's.
readonly APP_UID=9999
readonly DB_UID=1000
readonly IMAGE_PREFIX=ghcr.io/wmo-raf/georiva

die() { echo "deploy: $*" >&2; exit 1; }
warn() { echo "deploy: warning: $*" >&2; }
info() { echo "deploy: $*"; }

usage() {
    sed -n '2,7p' "$0" | sed 's/^# \{0,1\}//'
    exit "${1:-0}"
}

# The value of KEY in .env, or empty. Last assignment wins, as in compose.
env_value() {
    sed -n "s/^$1=//p" .env | tail -n 1
}

# Set KEY=VALUE in .env in place, appending the key if it is absent.
set_env_value() {
    local key="$1" value="$2" tmp
    tmp="$(mktemp)"
    if grep -q "^$key=" .env; then
        awk -v k="$key" -v v="$value" 'index($0, k "=") == 1 { print k "=" v; next } { print }' .env >"$tmp"
    else
        cat .env >"$tmp"
        printf '%s=%s\n' "$key" "$value" >>"$tmp"
    fi
    # cat, not mv: keeps .env's own owner and mode.
    cat "$tmp" >.env
    rm -f "$tmp"
}

owner_uid() {
    stat -c %u "$1" 2>/dev/null || stat -f %u "$1"
}

# A bind-mounted data directory must exist and belong to the container user,
# or Docker creates it as root and the container cannot write to it. A value
# with no slash is a named volume, which Docker owns, so it is not checked.
check_data_dir() {
    local var="$1" default="$2" uid="$3" dir
    dir="$(env_value "$var")"
    dir="${dir:-$default}"
    [[ "$dir" == */* ]] || return 0
    [[ "$dir" == /* ]] || dir="$PWD/${dir#./}"
    if [[ ! -d "$dir" ]] || [[ "$(owner_uid "$dir")" != "$uid" ]]; then
        bad_dirs+=("$dir")
        bad_owners+=("$uid")
    fi
}

check_data_dirs() {
    bad_dirs=()
    bad_owners=()
    check_data_dir GEORIVA_STATIC_VOLUME ./docker/static "$APP_UID"
    check_data_dir GEORIVA_MEDIA_VOLUME ./docker/media "$APP_UID"
    check_data_dir GEORIVA_BACKUP_VOLUME ./docker/backup "$APP_UID"
    check_data_dir GEORIVA_DB_VOLUME ./docker/db_data "$DB_UID"

    if ((${#bad_dirs[@]})); then
        echo "deploy: these data directories are missing or have the wrong owner:" >&2
        local i
        for i in "${!bad_dirs[@]}"; do
            echo "  ${bad_dirs[$i]}  (needs uid ${bad_owners[$i]})" >&2
        done
        echo "deploy: create them with:" >&2
        for i in "${!bad_dirs[@]}"; do
            echo "  sudo mkdir -p ${bad_dirs[$i]} && sudo chown ${bad_owners[$i]}:${bad_owners[$i]} ${bad_dirs[$i]}" >&2
        done
        exit 1
    fi
}

# Keys the sample lists that this .env does not: new settings a release added.
# Only a warning — a blank falls back to compose's default, and the ones with
# no default stop `docker compose` with their own message.
warn_missing_keys() {
    local sample=../.env.sample missing
    [[ -f "$sample" ]] || { warn "$sample not found; skipping the .env key check"; return 0; }
    missing="$(comm -23 \
        <(sed -n 's/^\([A-Za-z_][A-Za-z0-9_]*\)=.*/\1/p' "$sample" | sort -u) \
        <(sed -n 's/^\([A-Za-z_][A-Za-z0-9_]*\)=.*/\1/p' .env | sort -u))"
    if [[ -n "$missing" ]]; then
        warn "keys in .env.sample that .env does not set (copy any you need from ../.env.sample):"
        while read -r key; do echo "  $key" >&2; done <<<"$missing"
    fi
}

# The value of KEY in the compose config read from stdin, as JSON writes it: a
# quote is \", the rest of what is looked for below is itself.
config_value() {
    sed -n "s/^ *\"$1\": \"\(.*\)\",\{0,1\}\$/\1/p" | head -n 1
}

# The database login is written as it is into the app's and Martin's connection
# strings and into PgBouncer's files, and some characters mean something there.
# Refuses only what never works, so a running server always passes (#1085); each
# was tried with the images this release names. An override that writes
# DATABASE_URL itself is on its own. The values are compose's, not .env's lines:
# compose strips comments and quotes, and fills in $NAME.
check_db_login() {
    local config user password name bad=()
    config="$(docker compose config --format json)"
    user="$(config_value POSTGRES_USER <<<"$config")"
    password="$(config_value POSTGRES_PASSWORD <<<"$config")"
    name="$(config_value POSTGRES_DB <<<"$config")"
    # Eight spaces: a service's, not the x-backend-variables it is written in.
    grep -qF "        \"DATABASE_URL\": \"timescalegis://$user:$password@" <<<"$config" || return 0

    local encoded='%[0-9A-Fa-f][0-9A-Fa-f]'
    [[ "$password" == *[]\"/?\#[]* || "$password" == *$encoded* ]] &&
        bad+=("GEORIVA_DB_PASSWORD has one of / ? # [ ] \" in it, or a % with two hex digits after it")
    [[ "$user" == *[]\"/?\#[:\ ]* || "$user" == *$encoded* ]] &&
        bad+=("GEORIVA_DB_USER has a space or one of / ? # [ ] : \" in it, or a % with two hex digits after it")
    [[ "$name" == *[^A-Za-z0-9_.-]* ]] &&
        bad+=("GEORIVA_DB_NAME has something other than letters, digits, _ . and - in it")
    if ((${#bad[@]})); then
        echo "deploy: the app cannot connect to the database with this .env:" >&2
        printf '  %s\n' "${bad[@]}" >&2
        echo "  A password that works: openssl rand -hex 24" >&2
        echo "  .env does not change a database that already exists: see README.md, \"The database password\"" >&2
        return 1
    fi

    [[ "$user$password" != *@* ]] ||
        warn "GEORIVA_DB_$([[ "$user" == *@* ]] && echo USER || echo PASSWORD) contains @, which Martin cannot read: the maps of area statistics will not draw. See README.md, \"The database password\""
}

# The database image the compose files here name, overrides included, or empty
# if compose cannot read them.
db_image() {
    docker compose config --images georiva-db 2>/dev/null || true
}

# A different database image recreates the database container on it: a newer
# Postgres or TimescaleDB going up, possibly an older one coming back on a
# rollback. Only a warning — the pin changes on purpose, in a release.
warn_db_image_change() {
    local old="$1" new="$2"
    [[ -n "$old" && -n "$new" && "$old" != "$new" ]] || return 0
    warn "the database image changes: $old -> $new"
    echo "  the database container is recreated on it. What to do after, and before a rollback" >&2
    echo "  across it: README.md, \"Upgrading the database image\"" >&2
}

# The commit a version names, after fetching it.
resolve_commit() {
    local version="$1"
    case "$version" in
        main)
            git fetch --quiet origin main
            git rev-parse --verify --quiet "origin/main^{commit}"
            ;;
        sha-*)
            git fetch --quiet origin main
            git rev-parse --verify --quiet "${version#sha-}^{commit}"
            ;;
        *)
            git fetch --quiet --force origin "refs/tags/$version:refs/tags/$version"
            git rev-parse --verify --quiet "refs/tags/$version^{commit}"
            ;;
    esac
}

# Remove GeoRiva images other than the version now running and the one it
# replaced, so a one-step rollback needs no download. A re-run of the version
# already running replaced none, so it removes none (#1085). Third-party images
# are compose's business and are left alone.
prune_images() {
    local keep_new="$1" keep_old="$2" image tag
    while [[ "$keep_new" != "$keep_old" ]] && read -r image; do
        tag="${image##*:}"
        [[ "$tag" == "$keep_new" || "$tag" == "$keep_old" ]] && continue
        docker image rm "$image" >/dev/null 2>&1 || true
    done < <(docker image ls --format '{{.Repository}}:{{.Tag}}' |
        grep -E "^${IMAGE_PREFIX}(-titiler-app|-stac-browser)?:" || true)
    docker image prune -f >/dev/null
}

# Install this version's plugins beside the live ones, in the plugins volume. It
# is the step that needs GitHub and PyPI, and `up` replaces the app's containers
# before it runs the installer: failing there takes the site down (#1085).
#
# The installer that `up` runs then swaps .prepared in. A release older than
# that ignores it and installs again. The live stamp goes along so that plugins
# which are up to date need no network.
#
# .prepared and the two files are named in georiva/site_plugins/installer.py too
# (PREPARED, STAMP, INSTALLED): change both.
prepare_plugins() {
    # shellcheck disable=SC2016 # expanded in the container
    docker compose run --rm --no-deps -T --entrypoint sh georiva-plugins -c '
        set -e
        cd /georiva/site-plugins
        rm -rf .prepared
        mkdir .prepared
        for file in stamp installed.json; do
            [ ! -f "$file" ] || cp "$file" .prepared/
        done
        exec /georiva/docker-entrypoint.sh install-plugins --site /georiva/site-plugins/.prepared'
}

containers() { docker compose ps --all --quiet | sort; }

# After a failed `up`: what is wrong, and the last lines of its log.
report_failed_services() {
    local service state health code waiting=()
    while IFS='|' read -r service state health code; do
        [[ "$state" == created ]] && waiting+=("$service")
        [[ "$state" == restarting || "$health" == unhealthy ]] ||
            [[ "$state" == exited && "$code" != 0 ]] || continue
        [[ "$state" == exited ]] && state="exited with code $code"
        echo "deploy: $service is $state${health:+, $health}. Its last lines:" >&2
        docker compose logs --no-log-prefix --tail 20 "$service" 2>&1 | sed 's/^/    /' >&2
    done < <(docker compose ps --all --format '{{.Service}}|{{.State}}|{{.Health}}|{{.ExitCode}}')
    ((${#waiting[@]} == 0)) || echo "deploy: not started: ${waiting[*]}" >&2
}

# How long the georiva container gets to report healthy after a plugin update,
# in seconds. Longer than its healthcheck's 15 min start period, which is what
# migrations are allowed.
readonly HEALTH_TIMEOUT=1200

# The installer's last line when it reinstalled. Pinned on the Python side by
# georiva/site_plugins/tests/test_installer.py (INSTALLED_LINE): change both.
readonly INSTALLED_LINE="install-plugins: installed"

# The running services that mount the georiva-plugins volume, and so hold
# plugin code in memory. Read from Docker rather than listed here, so a service
# an override or a plugin overlay adds is restarted too (ADR 0040).
plugin_services() {
    local project volume
    project="$(docker compose config --format json | sed -n 's/^  "name": "\(.*\)",$/\1/p' | head -n 1)"
    volume="$(docker volume ls -q \
        --filter "label=com.docker.compose.project=$project" \
        --filter label=com.docker.compose.volume=georiva-plugins)"
    [[ -n "$volume" ]] || return 0
    docker ps --filter "volume=$volume" --filter "label=com.docker.compose.project=$project" \
        --format '{{.Label "com.docker.compose.service"}}' |
        { grep -v '^georiva-plugins$' || true; } | sort -u
}

wait_healthy() {
    local service="$1" container status waited=0
    container="$(docker compose ps -q "$service")"
    [[ -n "$container" ]] || return 1
    while ((waited < HEALTH_TIMEOUT)); do
        status="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container")"
        case "$status" in
            healthy | none) return 0 ;;
            # Not the end: it turns healthy when slow migrations finish.
            *) ;;
        esac
        sleep 5
        waited=$((waited + 5))
    done
    return 1
}

# ./deploy.sh plugins [--force]: apply an edited plugins.toml to a running
# server. The installer swaps the shared volume, but a running service keeps
# the plugin code it imported, so whatever mounts the volume is restarted:
# georiva first, which runs any plugin migrations, then the rest once it is
# healthy. No image is pulled and no checkout changes.
update_plugins() {
    local force="" output services rest=()
    case "${1:-}" in
        "") ;;
        --force) force="--force" ;;
        *) usage 1 ;;
    esac

    cd "$(dirname "$0")"
    [[ -f .env ]] || die "no .env here: this server has not been deployed yet (README.md)"
    command -v docker >/dev/null || die "docker is not installed"
    docker compose version >/dev/null 2>&1 || die "the docker compose plugin is not installed"
    [[ -f plugins.toml ]] || die "no plugins.toml here, or it is a directory: cp plugins.toml.sample plugins.toml"

    local config_error
    config_error="$(docker compose config --quiet 2>&1)" || die "docker-compose.yml does not accept this .env: ${config_error}"

    services="$(plugin_services)"

    info "installing plugins from plugins.toml"
    # shellcheck disable=SC2086 # $force is empty or one word
    output="$(docker compose run --rm --no-deps georiva-plugins install-plugins $force 2>&1 | tee /dev/stderr)" ||
        die "the plugin install failed; the previous install is still in place and nothing was restarted"

    if ! grep -qx "$INSTALLED_LINE" <<<"$output"; then
        info "plugins are up to date; nothing to restart"
        return 0
    fi
    if [[ -z "$services" ]]; then
        info "installed. No running service mounts the plugins volume; they load it when they start"
        return 0
    fi

    if grep -qx georiva <<<"$services"; then
        info "restarting georiva (runs any plugin migrations) and waiting for it, at most $((HEALTH_TIMEOUT / 60)) minutes. To follow: docker compose logs -f georiva"
        docker compose restart georiva
        if ! wait_healthy georiva; then
            warn "georiva did not become healthy. The other services were not restarted and still run the previous plugin code."
            echo "  see why:   docker compose logs --tail 200 georiva" >&2
            echo "  roll back: set the previous tag in plugins.toml, then ./deploy.sh plugins" >&2
            exit 1
        fi
    fi

    while read -r service; do
        [[ "$service" == georiva ]] || rest+=("$service")
    done <<<"$services"
    if ((${#rest[@]})); then
        info "restarting ${rest[*]}. The workers first finish what they are doing, for at most 5 minutes"
        docker compose restart "${rest[@]}"
    fi
    info "plugins updated; every service that loads them has restarted"
}

main() {
    [[ $# -ge 1 ]] || usage 1
    case "$1" in
        -h | --help) usage ;;
        plugins)
            shift
            update_plugins "$@"
            return
            ;;
    esac
    [[ $# -eq 1 ]] || usage 1
    local version="$1"

    [[ "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ||
        "$version" == main ||
        "$version" =~ ^sha-[0-9a-f]{7,40}$ ]] ||
        die "'$version' is not a version: use a release tag (v0.5.0), main, or sha-<short>"

    cd "$(dirname "$0")"
    [[ -f .env ]] || die "no .env here. First install: cp ../.env.sample .env, fill it in, then re-run (README.md)"

    command -v docker >/dev/null || die "docker is not installed"
    docker compose version >/dev/null 2>&1 || die "the docker compose plugin is not installed"

    check_data_dirs

    # Bind-mounted by georiva-plugins; if absent Docker creates a directory there.
    [[ -e plugins.toml ]] || : >plugins.toml

    if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
        git status --short --untracked-files=no >&2
        die "tracked files under this checkout are modified. Site changes go in docker-compose.override.yml and .env; restore the rest with: git checkout -- ."
    fi

    [[ "$version" == main ]] && warn "main moves with every merge: re-running this pulls whatever main is now. Use a release tag in production."

    local commit
    commit="$(resolve_commit "$version")" || die "no such version: $version"

    local old_commit old_tag old_db_image
    old_commit="$(git rev-parse HEAD)"
    old_tag="$(env_value GEORIVA_TAG)"
    old_db_image="$(db_image)"

    # Nothing restarts before `up`, so any failure from here to there can put
    # the server back exactly as it was. A second Ctrl-C does not stop that, and
    # it says so last: after a dropped connection there is nobody to say it to.
    restore() {
        trap '' "${signals[@]}"
        git -c advice.detachedHead=false checkout --quiet "$old_commit"
        set_env_value GEORIVA_TAG "$old_tag"
        warn "nothing was restarted. The checkout and GEORIVA_TAG are back as they were."
    }

    # Left on the new version, a killed deploy would have the next one restore
    # to that instead of what runs (#1085). PIPE: a dropped connection without a
    # terminal sends no HUP, and the next message fails.
    local signals=(HUP INT TERM PIPE)
    trap 'restore; die "interrupted"' "${signals[@]}"

    info "checking out $version (${commit:0:12})"
    # Not to be cut short: a signal waits until both are done.
    (
        trap '' "${signals[@]}"
        git -c advice.detachedHead=false checkout --quiet "$commit"
        set_env_value GEORIVA_TAG "$version"
    )

    # Against the sample this version ships, not the one it replaced.
    warn_missing_keys

    # A release can add a value with no default; compose refuses the file
    # without it. Ask before pulling, so that reads as what it is.
    local config_error
    if ! config_error="$(docker compose config --quiet 2>&1)"; then
        restore
        die "$version's docker-compose.yml does not accept this .env: ${config_error}"
    fi

    if ! check_db_login; then
        restore
        exit 1
    fi

    warn_db_image_change "$old_db_image" "$(db_image)"

    info "pulling images for $version"
    if ! docker compose pull; then
        restore
        die "could not pull $version. If it was just released, CI may still be publishing it: check the repo's Actions tab, then re-run."
    fi

    info "preparing the plugins for $version"
    if ! prepare_plugins; then
        restore
        die "the plugins in plugins.toml could not be installed for $version (the error is above). Fix them, or wait for the network, then re-run."
    fi

    info "starting $version"
    local before
    before="$(containers)"
    [[ -z "$before" ]] || info "the workers first finish what they are doing, for at most 5 minutes"
    trap - "${signals[@]}"
    if ! docker compose up -d --remove-orphans; then
        report_failed_services
        if [[ "$(containers)" == "$before" ]]; then
            restore
            die "docker compose up failed before it replaced anything (the error is above)"
        fi
        # The containers are this version's now, so .env and the checkout stay on it.
        local previous="$old_tag"
        if [[ "$previous" == "$version" ]]; then
            previous="<the version before>"
            [[ "$old_commit" == "$commit" ]] || previous="sha-${old_commit:0:7}"
        fi
        warn "$version did not start. .env and the checkout stay on it, as its containers have replaced the old ones."
        echo "  fix the cause, then: ./deploy.sh $version" >&2
        [[ -z "$previous" ]] || echo "  or roll back:        ./deploy.sh $previous   (README.md, \"Rollback\", if migrations ran)" >&2
        exit 1
    fi

    prune_images "$version" "$old_tag"

    info "now running $version. Migrations run as the georiva container starts: docker compose logs -f georiva"
}

main "$@"
