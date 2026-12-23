#!/usr/bin/env bash
# Runs deploy/deploy.sh for real, against throwaway releases and containers.
#
#   .github/scripts/test-deploy.sh        or: just deploy-test
#
# What it holds: whichever way a server moves between releases, its web proxy
# and Martin end up on the config files of the release it moved to. The files
# are bind-mounted, and git replaces a file rather than writing into it, so a
# container that is left running keeps the old one.
#
# The compose file, nginx.conf and deploy.sh are this checkout's own. Every
# service but the proxy is a stub that sleeps, so nothing is built and only
# the nginx image is needed. Safe beside a running stack: the project name is
# this run's own, and `docker image ...` (deploy.sh prunes) is not passed on.

set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"
work="$(mktemp -d)"
nginx_image="$(sed -n 's/^ *image: \(nginx:.*\)$/\1/p' "$repo/deploy/docker-compose.yml")"

# Outranks the compose file's own `name: georiva`.
export COMPOSE_PROJECT_NAME="georiva-deploy-test-$$"

server="$work/server/deploy"
origin="$work/origin"

cleanup() {
    if [[ -f "$server/.env" ]]; then
        (cd "$server" && docker compose down --volumes --remove-orphans --timeout 1) >/dev/null 2>&1 || true
    fi
    rm -rf "$work"
}
trap cleanup EXIT

failures=0
check() {
    local what="$1" expected="$2" actual="$3"
    if [[ "$expected" == "$actual" ]]; then
        echo "ok    $what"
    else
        echo "FAIL  $what: expected '$expected', got '$actual'"
        failures=$((failures + 1))
    fi
}

# --- releases ----------------------------------------------------------------

git_origin() { git -C "$origin" -c user.name=test -c user.email=test@example.org -c commit.gpgsign=false -c tag.gpgsign=false "$@"; }

# Each release's configs say which release they are from: the proxy answers it
# at /release, Martin's stub has it in its file.
set_config() {
    local name="$1"
    # shellcheck disable=SC2016  # nginx's braces, not the shell's
    sed "0,/^ *listen 80;/s||        listen 80;\n        location = /release { return 200 \"$name\"; }|" \
        "$repo/deploy/nginx/nginx.conf" >"$origin/deploy/nginx/nginx.conf"
    { cat "$repo/deploy/martin/config.yaml"; printf '\n# release %s\n' "$name"; } >"$origin/deploy/martin/config.yaml"
    "$origin/.github/scripts/check-compose-drift.sh" --write-hashes >/dev/null
}

commit() { git_origin add -A && git_origin commit --quiet --allow-empty -m "$1"; }
release() { commit "$1" && git_origin tag "$1"; }

mkdir -p "$origin/.github/scripts" "$work/bin"
# Tracked files only: a developer's deploy/ also holds data, plugins.toml, .env.
(cd "$repo" && git ls-files -z deploy docker-compose.yml .env.sample .gitignore | xargs -0 cp --parents -t "$origin")
cp "$repo/.github/scripts/check-compose-drift.sh" "$origin/.github/scripts/"
git init --quiet --initial-branch=main "$origin"
git_origin add -A # the hashes cover tracked files

# As released before the compose file carried the hashes.
set_config one
sed -i '/^ *labels:$/d; /org\.georiva\.config-sha256/d' "$origin/deploy/docker-compose.yml"
release v0.1.0
cp "$repo/deploy/docker-compose.yml" "$origin/deploy/docker-compose.yml"
set_config two
release v0.2.0
set_config three
release v0.3.0
echo "# nothing the proxy or Martin reads" >>"$origin/.env.sample"
release v0.4.0

# --- server ------------------------------------------------------------------

real_docker="$(command -v docker)"
cat >"$work/bin/docker" <<EOF
#!/usr/bin/env bash
[[ "\${1:-}" == image ]] && exit 0
exec "$real_docker" "\$@"
EOF
chmod +x "$work/bin/docker"
export PATH="$work/bin:$PATH"

git clone --quiet "$origin" "$work/server"
git -C "$work/server" checkout --quiet v0.1.0
: >"$server/plugins.toml"
cp "$work/server/.env.sample" "$server/.env"
cat >>"$server/.env" <<'EOF'
GEORIVA_TAG=none
SECRET_KEY=test
GEORIVA_DB_USER=georiva
GEORIVA_DB_PASSWORD=test
GEORIVA_DB_NAME=georiva
MINIO_ROOT_USER=georiva
MINIO_ROOT_PASSWORD=test
GEORIVA_BASE_DOMAIN=example.org
MINIO_PUBLIC_ENDPOINT=s3.example.org
GEORIVA_WEB_PROXY_PORT=127.0.0.1:0
GEORIVA_STATIC_VOLUME=stub-static
GEORIVA_MEDIA_VOLUME=stub-media
GEORIVA_BACKUP_VOLUME=stub-backup
GEORIVA_DB_VOLUME=stub-db
GEORIVA_TILE_CACHE_VOLUME=stub-tiles
MINIO_VOLUME=stub-minio
EOF

# The stub volumes are declared by the override, which is not there yet.
sed -n 's/^\([A-Z_]*_VOLUME\)=stub-.*/\1=/p' "$server/.env" >"$work/no-volumes"

# Site overrides survive every checkout, which is what makes them the place
# for the stubs. APP_HEALTH is the app's health check, from the environment.
{
    echo "volumes: {stub-static: , stub-media: , stub-backup: , stub-db: , stub-tiles: , stub-minio: }"
    echo "services:"
    (cd "$server" && docker compose --env-file .env --env-file "$work/no-volumes" config --services) | while read -r service; do
        echo "  $service:"
        echo "    pull_policy: never"
        case "$service" in
            georiva-web-proxy) continue ;;
            georiva-plugins) run='["true"]' ;;
            *) run='["sleep", "infinity"]' ;;
        esac
        health=true
        # shellcheck disable=SC2016  # compose's variable
        [[ "$service" == georiva ]] && health='${APP_HEALTH:-true}'
        cat <<EOF
    image: $nginx_image
    init: true
    entrypoint: $run
    command: []
    healthcheck: {test: ["CMD-SHELL", "$health"], interval: 1s, timeout: 1s, retries: 2, start_period: 0s}
EOF
    done
} >"$work/override.yml"
mv "$work/override.yml" "$server/docker-compose.override.yml"

compose() { (cd "$server" && docker compose "$@"); }
deploy() {
    "$server/deploy.sh" "$1" >"$work/deploy.log" 2>&1 && return
    [[ "${2:-}" == may-fail ]] || { cat "$work/deploy.log"; echo "deploy.sh $1 failed" >&2; exit 1; }
}

container() { compose ps --all --quiet "$1"; }

proxy_serves() {
    local port
    port="$(compose port georiva-web-proxy 80 2>/dev/null)" || { echo "not running"; return; }
    curl --silent --max-time 5 --retry 10 --retry-connrefused --retry-delay 1 "http://$port/release" || echo "no answer"
}

martin_has() { compose exec -T georiva-martin sed -n 's/^# release //p' /config/config.yaml 2>&1; }

check_both() {
    check "$1: the proxy" "$2" "$(proxy_serves)"
    check "$1: Martin" "$2" "$(martin_has)"
}

# --- what a server does --------------------------------------------------------

"$real_docker" image inspect "$nginx_image" >/dev/null 2>&1 || "$real_docker" pull --quiet "$nginx_image"

deploy v0.1.0
check_both "first install" one

deploy v0.2.0
check_both "upgrade from a release without the hashes" two

deploy v0.3.0
check_both "upgrade" three

before="$(container georiva-web-proxy) $(container georiva-martin)"
deploy v0.4.0
deploy v0.4.0
check "a release that changes neither file, and a re-run, leave both running" \
    "$before" "$(container georiva-web-proxy) $(container georiva-martin)"

deploy v0.2.0
check_both "rollback" two

deploy v0.1.0
check_both "rollback to a release without the hashes" one

deploy main
set_config main-moved
commit "main moves"
deploy main
check_both "re-running main after it moved" main-moved

git -C "$work/server" checkout --quiet v0.2.0
compose up -d >/dev/null 2>&1
check_both "docker compose up -d after a checkout by hand" two

# Migrations can outlast the app's health check; the script then stops, and the
# proxy must not be the thing that is down when the app comes up.
APP_HEALTH=false deploy v0.3.0 may-fail
check "the app is not healthy yet: the proxy" three "$(proxy_serves)"
deploy v0.3.0
check_both "re-run once the app is healthy" three

if ((failures)); then
    echo "$failures failed" >&2
    exit 1
fi
echo "deploys apply each release's proxy and Martin config"
