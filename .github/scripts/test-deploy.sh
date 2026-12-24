#!/usr/bin/env bash
# Runs deploy/deploy.sh for real, against throwaway releases and containers.
#
#   .github/scripts/test-deploy.sh        or: just deploy-test
#
# What it holds: whichever way a server moves between releases, its web proxy
# and Martin end up on the config files of the release it moved to. The files
# are bind-mounted, and git replaces a file rather than writing into it, so a
# container that is left running keeps the old one. And, since #1085:
#
#   - a deploy that fails, or is killed, changes nothing or says how to go back
#   - upgrading from v0.6.0 works, with README.md's own commands
#   - `deploy.sh plugins` waits for a slow app, and installs on a stopped stack
#   - a database login that cannot work is refused, and any that can is not
#   - queued work outlives `docker compose down`, an upgrade and a rollback
#   - the images a rollback needs are kept
#   - PgBouncer and gunicorn get the timeouts the settings say
#
# The compose file, nginx.conf and deploy.sh are this checkout's own, except in
# v0.6.0, which is the real release. Every service but the proxy is a stub that
# sleeps, so nothing is built; Redis and PgBouncer are the real images where
# they are what is tested. Safe beside a
# running stack: the project name is this run's own, and `docker image ...`
# (deploy.sh prunes) is answered from a file.

set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"
# Compose takes the shell's variables before .env's, and `just` exports a developer's .env.
while read -r key; do unset "$key"; done < <(sed -nE 's/^#? ?([A-Z][A-Z0-9_]*)=.*/\1/p' "$repo/.env.sample")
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
    docker rm --force "$COMPOSE_PROJECT_NAME-pooler" >/dev/null 2>&1 || true
    xargs --no-run-if-empty docker volume rm <"$work/unnamed-volumes" >/dev/null 2>&1 || true
    rm -rf "$work"
}
trap cleanup EXIT
: >"$work/unnamed-volumes"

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

mkdir -p "$origin/.github/scripts" "$work/bin" "$work/stub"
git init --quiet --initial-branch=main "$origin"

# The last release before #1085, as it shipped: an upgrade from it is run by its
# own deploy.sh. A shallow clone, as in CI, does not have the tag.
git -C "$repo" rev-parse --verify --quiet 'v0.6.0^{commit}' >/dev/null ||
    git -C "$repo" fetch --quiet --depth 1 origin refs/tags/v0.6.0:refs/tags/v0.6.0
git -C "$repo" archive v0.6.0 deploy docker-compose.yml .env.sample .gitignore | tar -x -C "$origin"
release v0.6.0

# Tracked files only: a developer's deploy/ also holds data, plugins.toml, .env.
(cd "$repo" && git ls-files -z deploy docker-compose.yml .env.sample .gitignore | xargs -0 cp --parents -t "$origin")
cp "$repo/.github/scripts/check-compose-drift.sh" "$origin/.github/scripts/"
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

# A release that `docker compose up` refuses before it touches a container.
git_origin checkout --quiet -b refused
cat >>"$origin/deploy/docker-compose.yml" <<EOF

networks:
  absent:
    external: true
    name: $COMPOSE_PROJECT_NAME-absent
EOF
sed -i "s|^volumes:\$|  needs-a-network: {image: '$nginx_image', pull_policy: never, networks: [absent]}\n\nvolumes:|" \
    "$origin/deploy/docker-compose.yml"
release v0.5.0
git_origin checkout --quiet main

# --- server ------------------------------------------------------------------

real_docker="$(command -v docker)"
cat >"$work/bin/docker" <<EOF
#!/usr/bin/env bash
case "\${1:-} \${2:-}" in
    "image ls") cat "$work/images" ;;
    "image rm") sed -i "\\|^\$3\$|d" "$work/images" ;;
    "image "*) ;;
    "compose pull")
        [[ ! -e "$work/slow-pull" ]] || { touch "$work/pulling"; sleep 60; }
        exec "$real_docker" "\$@"
        ;;
    *) exec "$real_docker" "\$@" ;;
esac
EOF
chmod +x "$work/bin/docker"
: >"$work/images"
export PATH="$work/bin:$PATH"

# Stands in for the image's entrypoint running `install-plugins`, with what the
# installer of every release has in common: a matching stamp needs no network,
# anything else does. What an install leaves is the name of its release.
cat >"$work/stub/entrypoint" <<'EOF'
#!/bin/sh
set -eu
shift
site=/georiva/site-plugins force=
while [ $# -gt 0 ]; do
    case "$1" in
        --site) site="$2"; shift ;;
        --force) force=1 ;;
        *) echo "install-plugins: unrecognized arguments: $1" >&2; exit 2 ;;
    esac
    shift
done
stamp="$({ cat /georiva/plugins.toml; echo "$GEORIVA_TAG"; } | sha256sum)"
if [ -z "$force" ] && [ "$(cat "$site/stamp" 2>/dev/null)" = "$stamp" ]; then
    echo "install-plugins: up to date"
    exit 0
fi
if [ -e /stub/network-down ] && [ -s /georiva/plugins.toml ]; then
    echo "install-plugins: cloning https://example.org/plugin.git failed" >&2
    exit 1
fi
mkdir -p "$site/src"
echo "$GEORIVA_TAG" >"$site/src/release"
echo "$stamp" >"$site/stamp"
echo "install-plugins: installed"
EOF
chmod +x "$work/stub/entrypoint"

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
            georiva-plugins)
                cat <<EOF
    image: $nginx_image
    entrypoint: ["/georiva/docker-entrypoint.sh"]
    volumes:
      - $work/stub:/stub:ro
      - $work/stub/entrypoint:/georiva/docker-entrypoint.sh:ro
EOF
                continue
                ;;
            # Every stub has the same image, so a label is what recreates the
            # services a new release's image would.
            georiva | georiva-celery-* | georiva-minio-consumer)
                # shellcheck disable=SC2016  # compose's variable
                echo '    labels: {release: "${GEORIVA_TAG}"}'
                ;;
        esac
        health=true
        # /tmp/slow, when a test writes it, is how many seconds the app takes to start.
        # shellcheck disable=SC2016  # compose's variables
        [[ "$service" == georiva ]] &&
            health='${APP_HEALTH:-true} && [ $$(($$(date +%s) - $$(cat /tmp/started))) -ge $$(cat /tmp/slow || echo 0) ]'
        cat <<EOF
    image: $nginx_image
    init: true
    entrypoint: ["sh", "-c", "date +%s >/tmp/started; exec sleep infinity"]
    command: []
    healthcheck: {test: ["CMD-SHELL", "$health"], interval: 1s, timeout: 1s, retries: 2, start_period: 0s}
EOF
    done
} >"$work/override.yml"
mv "$work/override.yml" "$server/docker-compose.override.yml"

compose() { (cd "$server" && docker compose "$@"); }

# Logged through a pipe: deploy.sh reopens /dev/stderr, which would empty a file.
run_deploy() { "$server/deploy.sh" "$@" 2>&1 | cat >"$work/deploy.log"; }
deploy() { run_deploy "$@" || { cat "$work/deploy.log"; echo "deploy.sh $* failed" >&2; exit 1; }; }
# deploy_fails <what> <version>: it must exit with an error.
deploy_fails() {
    local what="$1" result=fails
    shift
    run_deploy "$@" && result=succeeds
    check "$what: deploy.sh" fails "$result"
}
# deploy_said <what> <text>: the last deploy printed it.
deploy_said() {
    if grep -qF -- "$2" "$work/deploy.log"; then
        echo "ok    $1: it says '$2'"
    else
        check "$1: it says" "$2" "$(tail -n 12 "$work/deploy.log")"
    fi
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

app_services=(georiva georiva-celery-default-worker georiva-celery-beat georiva-minio-consumer)
app_containers() { for service in "${app_services[@]}"; do container "$service"; done | paste -sd' '; }
# The release the app's containers are from, and their state.
runs() {
    for service in "${app_services[@]}"; do
        docker inspect --format '{{index .Config.Labels "release"}} {{.State.Status}}' "$(container "$service")"
    done | sort -u | paste -sd,
}
# The release .env names, and the one checked out.
says() { echo "$(sed -n 's/^GEORIVA_TAG=//p' "$server/.env" | tail -n 1) $(git -C "$work/server" describe --tags --exact-match)"; }
# The release the live plugins were installed for, or those in a directory beside them.
plugins_from() { compose run --rm --no-deps -T --entrypoint cat georiva-plugins "/georiva/site-plugins/${1:-.}/src/release" 2>/dev/null; }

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
APP_HEALTH=false deploy_fails "the app is not healthy yet" v0.3.0
check "the app is not healthy yet: the proxy" three "$(proxy_serves)"
deploy v0.3.0
check_both "re-run once the app is healthy" three

# --- upgrading from v0.6.0, with a plugin ----------------------------------------

echo "[[plugins]]" >"$server/plugins.toml"
deploy v0.6.0
check "v0.6.0" "v0.6.0 running" "$(runs)"
deploy v0.3.0
check "upgrade from v0.6.0, by its own deploy.sh" "v0.3.0 running" "$(runs)"
check_both "upgrade from v0.6.0" three
check "upgrade from v0.6.0: the plugins" v0.3.0 "$(plugins_from)"

# --- the plugins cannot be installed ----------------------------------------------

what="the plugins cannot be installed"
before="$(app_containers)"
touch "$work/stub/network-down"
deploy_fails "$what" v0.4.0
deploy_said "$what" "cloning https://example.org/plugin.git failed"
check "$what: the app" "v0.3.0 running" "$(runs)"
check "$what: the app's containers" "$before" "$(app_containers)"
check "$what: .env and the checkout" "v0.3.0 v0.3.0" "$(says)"
check "$what: the live plugins" v0.3.0 "$(plugins_from)"

deploy v0.3.0
check "a re-run without a network, the plugins up to date" "v0.3.0 running" "$(runs)"
mv "$work/stub/network-down" "$work/stub/network-up"

# --- upgrading from v0.6.0 when they cannot be installed ---------------------------

# The commands README.md gives in "From v0.6.0 or older": its nth block, without the
# deploy.sh, for this run's project instead of georiva and v0.3.0.
readme_commands() {
    awk -v n="$1" '/^### From v0.6.0 or older$/ { on = 1; next } /^#/ { on = 0 }
        /^ *```/ { inside = !inside; blocks += on && inside; next } on && inside && blocks == n' "$repo/deploy/README.md" |
        sed "/^ *\.\/deploy\.sh/d; s/<new version>/v0.3.0/; s/=georiva /=$COMPOSE_PROJECT_NAME /; s/georiva_georiva-redis/${COMPOSE_PROJECT_NAME}_georiva-redis/g; s/^\( *GEORIVA_TAG=[^ ]*\) docker compose pull/true/"
}

# Its deploy.sh does not install them first, so README.md has the operator do it.
prepare_by_hand() {
    readme_commands 1 >"$work/prepare"
    (cd "$server" && bash -euo pipefail "$work/prepare") >"$work/prepare.log" 2>&1 || { echo refused; return; }
    tail -n 1 "$work/prepare.log"
}

what="upgrade from v0.6.0"
deploy v0.6.0
mv "$work/stub/network-up" "$work/stub/network-down"
check "$what, without a network: the check by hand" refused "$(prepare_by_hand)"
check "$what, without a network: after the check" "v0.6.0 running" "$(runs)"
deploy_fails "$what, without a network and without the check" v0.3.0
deploy v0.6.0
check "$what, without a network: rolled back, still without" "v0.6.0 running" "$(runs)"
mv "$work/stub/network-down" "$work/stub/network-up"
check "$what: the check by hand" "install-plugins: installed" "$(prepare_by_hand)"
check "$what: the live plugins after the check" v0.6.0 "$(plugins_from)"
check "$what: the ones the check installed" v0.3.0 "$(plugins_from .prepared)"
deploy v0.3.0
check "$what after the check" "v0.3.0 running" "$(runs)"

# --- `docker compose up` fails for another reason -----------------------------------

what="a first start that fails"
compose down --timeout 1 >/dev/null 2>&1
APP_HEALTH=false deploy_fails "$what" v0.3.0
deploy_said "$what" "not started: georiva-martin"
deploy v0.3.0
check_both "$what, re-run once the cause is fixed" three

what="the app does not start"
APP_HEALTH=false deploy_fails "$what" v0.4.0
deploy_said "$what" "georiva is running, unhealthy"
deploy_said "$what" "./deploy.sh v0.3.0 "
check "$what: .env and the checkout say what the containers are" "v0.4.0 v0.4.0 v0.4.0 running" "$(says) $(runs)"
deploy v0.6.0
check "$what: rolled back to v0.6.0" "v0.6.0 running" "$(runs)"
deploy v0.3.0

what="nothing could be replaced"
before="$(app_containers)"
deploy_fails "$what" v0.5.0
deploy_said "$what" "$COMPOSE_PROJECT_NAME-absent"
deploy_said "$what" "nothing was restarted"
check "$what: .env and the checkout" "v0.3.0 v0.3.0" "$(says)"
check "$what: the app" "$before v0.3.0 running" "$(app_containers) $(runs)"

# --- the deploy is killed ------------------------------------------------------------------

# As a terminal does it: the signal reaches deploy.sh and what it runs.
# killed <signal> <output>: "gone" closes what reads deploy.sh's output first, as a dropped SSH does.
killed() {
    local signal="$1" output="$2" pid result=0
    rm -f "$work/pulling" "$work/output"
    touch "$work/slow-pull"
    mkfifo "$work/output"
    cat "$work/output" >"$work/deploy.log" &
    local reader=$!
    set -m # a process group of its own, and SIGINT not ignored
    "$server/deploy.sh" v0.4.0 >"$work/output" 2>&1 &
    pid=$!
    set +m
    for _ in {1..150}; do
        [[ ! -e "$work/pulling" ]] || break
        sleep 0.2
    done
    [[ "$output" == read ]] || kill "$reader"
    kill -s "$signal" -- "-$pid"
    wait "$pid" 2>/dev/null || result=$?
    wait "$reader" 2>/dev/null || true
    rm "$work/slow-pull"
    ((result)) && echo fails || echo succeeds
}

before="$(app_containers)"
for signal in INT TERM HUP; do
    what="a deploy killed by SIG$signal before the restart"
    check "$what: deploy.sh" fails "$(killed "$signal" read)"
    deploy_said "$what" "nothing was restarted"
    check "$what: .env and the checkout" "v0.3.0 v0.3.0" "$(says)"
    check "$what: it restores once" 1 "$(grep -c "nothing was restarted" "$work/deploy.log")"
done
what="a deploy whose SSH connection drops"
check "$what: deploy.sh" fails "$(killed HUP gone)"
check "$what: .env and the checkout" "v0.3.0 v0.3.0" "$(says)"
what="a deploy whose output nobody reads any more"
check "$what: deploy.sh" fails "$(killed PIPE gone)"
check "$what: .env and the checkout" "v0.3.0 v0.3.0" "$(says)"
check "a killed deploy leaves the app alone" "$before v0.3.0 running" "$(app_containers) $(runs)"

# --- deploy.sh plugins ----------------------------------------------------------------

what="an app slower than its health check, after a plugin update"
echo "# edited" >>"$server/plugins.toml"
compose exec -T georiva sh -c 'echo 12 >/tmp/slow'
run_deploy plugins || true
deploy_said "$what" "every service that loads them has restarted"

waits_for="$(sed -n 's/^readonly HEALTH_TIMEOUT=//p' "$repo/deploy/deploy.sh")"
start_period="$(cd "$server" && docker compose -f docker-compose.yml --env-file .env --env-file "$work/no-volumes" config --format json |
    jq -r '.services.georiva.healthcheck.start_period' | awk -F'[ms]' '{ print NF == 3 ? $1 * 60 + $2 : $1 }')"
check "the app gets at least 15 minutes to start" yes "$( ((start_period >= 900)) && echo yes || echo "$start_period s")"
check "a plugin update waits longer than that" yes "$( ((waits_for > start_period)) && echo yes || echo "$waits_for s")"

what="a plugin update while the stack is stopped"
compose stop --timeout 1 >/dev/null 2>&1
echo "# edited again" >>"$server/plugins.toml"
run_deploy plugins || true
deploy_said "$what" "install-plugins: installed"
deploy_said "$what" "No running service mounts the plugins volume"

# --- a database login that cannot work -------------------------------------------------

set_login() { sed -i "/^GEORIVA_DB_\(USER\|PASSWORD\|NAME\)=/d" "$server/.env"; printf '%s\n' "$@" >>"$server/.env"; }
login() { set_login "GEORIVA_DB_USER=${1}" "GEORIVA_DB_PASSWORD=${2}" "GEORIVA_DB_NAME=${3}"; }

before="$(app_containers) $(says)"
for password in ab/cd 'ab?cd' 'ab#cd' 'ab[cd' 'ab]cd' 'ab"cd' ab%2fcd; do
    what="the database password $password"
    login georiva "$password" georiva
    deploy_fails "$what" v0.4.0
    deploy_said "$what" "GEORIVA_DB_PASSWORD"
    deploy_said "$what" "openssl rand -hex 24"
    check "$what: nothing changed" "$before" "$(app_containers) $(says)"
done
login geo:riva test georiva
deploy_fails "the database user geo:riva" v0.4.0
deploy_said "the database user geo:riva" "GEORIVA_DB_USER"
login georiva test 'geo riva'
deploy_fails "the database name 'geo riva'" v0.4.0
deploy_said "the database name 'geo riva'" "GEORIVA_DB_NAME"

# These work: the app, PgBouncer and Postgres all take them.
what="odd passwords that work"
login geo.riva-1 "a'b\\c:d&e+f=g;h%zz!(i)" geo-riva.1
deploy v0.3.0
check "$what" "v0.3.0 running" "$(runs)"
what="a password Martin cannot read"
login georiva 'ab@cd' georiva
deploy v0.3.0
deploy_said "$what" "GEORIVA_DB_PASSWORD contains @"

# An override that writes the connection strings itself, percent-encoded, worked in v0.6.0.
what="a password an override encodes"
cp "$server/docker-compose.override.yml" "$work/override.yml"
awk '{ print } /^  georiva[a-z-]*:$/ { print "    environment: {DATABASE_URL: \"timescalegis://georiva:ab%2Fcd@georiva-pgbouncer:5432/georiva\"}" }' \
    "$work/override.yml" >"$server/docker-compose.override.yml"
login georiva ab/cd georiva
deploy v0.3.0
check "$what" "v0.3.0 running" "$(runs)"
mv "$work/override.yml" "$server/docker-compose.override.yml"
login georiva test georiva
deploy v0.3.0

# --- queued work --------------------------------------------------------------------------

# On the real Redis, for this part only: its image declares the volume /data is in.
cp "$server/docker-compose.override.yml" "$work/override.yml"
awk '/^  [a-z]/ { stub = $1 == "georiva-redis:" } !stub { print }
    END { print "  georiva-redis: {healthcheck: {interval: 1s}}" }' \
    "$work/override.yml" >"$server/docker-compose.override.yml"

queue_task() { compose exec -T georiva-redis redis-cli rpush georiva-default "$1" >/dev/null; }
queued() { compose exec -T georiva-redis redis-cli lrange georiva-default 0 -1 2>/dev/null | paste -sd' '; }
empty_queue() { compose exec -T georiva-redis redis-cli flushall >/dev/null; }
compose_quietly() { compose "$@" >"$work/compose.log" 2>&1 || { cat "$work/compose.log"; exit 1; }; }
# v0.6.0 names no volume for Redis: `down --volumes` finds only the one its last container has.
remember_volume() { docker inspect --format '{{range .Mounts}}{{.Name}}{{println}}{{end}}' "$(container georiva-redis)" | sed '/^$/d' >>"$work/unnamed-volumes"; }

deploy v0.3.0
empty_queue
queue_task one
compose_quietly down --timeout 10
compose_quietly up -d
check "queued work after docker compose down and up" "one" "$(queued)"
queue_task two
compose_quietly up -d --force-recreate --no-deps --wait georiva-redis
check "queued work after Redis is recreated" "one two" "$(queued)"

readme_commands 2 >"$work/carry-over"
carry_over() { (cd "$server" && bash -euo pipefail "$work/carry-over") >"$work/carry-over.log" 2>&1 || { cat "$work/carry-over.log"; exit 1; }; }

# From scratch: a server that has never run a release with the volume.
from_v0_6_0() {
    compose_quietly down --timeout 10
    docker volume rm "${COMPOSE_PROJECT_NAME}_georiva-redis" >/dev/null 2>&1 || true
    deploy v0.6.0
    remember_volume
}

what="queued work, upgrading from v0.6.0"
from_v0_6_0
queue_task one
deploy v0.3.0
check "$what without carrying it over" "" "$(queued)"

# Both of README.md's steps in one upgrade.
from_v0_6_0
queue_task one
check "$what: the plugins first" "install-plugins: installed" "$(prepare_by_hand)"
carry_over
deploy v0.3.0
check "$what" "one" "$(queued)"
check "$what: the plugins" "v0.3.0 v0.3.0 running" "$(plugins_from) $(runs)"

what="queued work, rolling back to v0.6.0"
queue_task two
deploy v0.6.0
check "$what" "one two" "$(queued)"
compose_quietly down --timeout 10
compose_quietly up -d
remember_volume
queue_task three
carry_over
deploy v0.3.0
check "$what and upgrading again: what was queued last, not what the volume had" "three" "$(queued)"

# The dev stack's has more databases, and one with 16 does not start on its data.
redis_volume() {
    GEORIVA_NETWORK_NAME=none docker compose --env-file "$server/.env" --env-file "$work/no-volumes" "$@" config --format json |
        jq -r '.services["georiva-redis"].volumes[] | select(.target == "/data") | .source'
}
check "Redis's volume, and the dev stack's" "georiva-redis georiva-redis-dev" \
    "$(redis_volume -f "$repo/docker-compose.yml") $(redis_volume -f "$repo/docker-compose.yml" -f "$repo/docker-compose.dev.yml")"

mv "$work/override.yml" "$server/docker-compose.override.yml"
deploy v0.3.0

# --- the images a rollback needs -------------------------------------------------------

printf 'ghcr.io/wmo-raf/georiva:%s\n' v0.2.0 v0.3.0 v0.4.0 >"$work/images"
deploy v0.4.0
check "an upgrade keeps the version it replaced" "v0.3.0 v0.4.0" "$(sed 's/.*://' "$work/images" | paste -sd' ')"
deploy v0.4.0
check "a re-run keeps it too" "v0.3.0 v0.4.0" "$(sed 's/.*://' "$work/images" | paste -sd' ')"

# --- PgBouncer --------------------------------------------------------------------------

# In a project of its own: the stack's PgBouncer is a stub.
pooler="$COMPOSE_PROJECT_NAME-pooler"
(cd "$server" && "$real_docker" compose -f docker-compose.yml --env-file .env --env-file "$work/no-volumes" config --format json) |
    jq -r '.services["georiva-pgbouncer"] | .image, (.environment | to_entries[] | "\(.key)=\(.value)")' >"$work/pooler"
docker run --detach --rm --name "$pooler" --env-file <(tail -n +2 "$work/pooler"; echo ADMIN_USERS=georiva) \
    "$(head -n 1 "$work/pooler")" >/dev/null
for _ in 1 2 3 4 5 6 7 8 9 10; do
    wait_limit="$(docker exec --env PGPASSWORD=test "$pooler" psql -h 127.0.0.1 -U georiva -d pgbouncer -tAc 'show config' 2>/dev/null |
        sed -n 's/^query_wait_timeout|\([0-9]*\)|.*/\1/p')"
    [[ -z "$wait_limit" ]] || break
    sleep 1
done
docker rm --force "$pooler" >/dev/null
check "a query waits at most 60 seconds for a connection" 60 "$wait_limit"

# --- the entrypoint -----------------------------------------------------------------------

# The image's own needs its paths: here they are a directory, and gunicorn prints its arguments.
image="$work/image/georiva"
mkdir -p "$image/venv/bin" "$image/plugins" "$image/app/src/georiva"
echo "PATH=$image/venv/bin:\$PATH" >"$image/venv/bin/activate"
echo 'install_dev_plugins() { :; }' >"$image/plugins/utils.sh"
printf '#!/bin/sh\n' >"$image/app/src/georiva/manage.py"
printf '#!/bin/sh\necho "$@"\n' >"$image/venv/bin/gunicorn"
chmod +x "$image/app/src/georiva/manage.py" "$image/venv/bin/gunicorn"
sed "s|\([^a-z]\)/georiva/|\1$image/|g" "$repo/docker-entrypoint.sh" >"$image/entrypoint"
gunicorn_timeout() { GEORIVA_GUNICORN_TIMEOUT="$1" GEORIVA_GUNICORN_NUM_OF_WORKERS=1 bash "$image/entrypoint" gunicorn 2>/dev/null | sed -n 's/.*--timeout=\([^ ]*\).*/\1/p'; }
check "gunicorn gets GEORIVA_GUNICORN_TIMEOUT" 120 "$(gunicorn_timeout 120)"
check "a blank one is the default" 300 "$(gunicorn_timeout "")"
check "one gunicorn would refuse is the default" 300 "$(gunicorn_timeout 5m)"

if ((failures)); then
    echo "$failures failed" >&2
    exit 1
fi
echo "deploys apply each release's proxy and Martin config, and fail safely"
