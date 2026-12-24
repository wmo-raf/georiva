#!/usr/bin/env bash
# Hold deploy/docker-compose.yml to the root docker-compose.yml.
#
# The root file is the dev/build setup; deploy/ is the image-only copy servers
# run. Both are rendered by compose itself against one throwaway .env, the
# differences deploy/ is meant to have are normalised away, and whatever is
# left is drift: a change made to one file and not the other. Those intended
# differences, and nothing else:
#
#   - deploy/ builds nothing, and pulls ghcr.io/wmo-raf/<image>:${GEORIVA_TAG}
#   - deploy/ publishes no host port but the web proxy's
#   - deploy/ uses compose's own network and names its project explicitly
#   - deploy/'s paths are relative to deploy/
#   - deploy/ requires the site values the root file defaults for dev — the
#     throwaway .env sets them, so both render the same
#
# It also holds `org.georiva.config-sha256` to the files it names: a service
# that bind-mounts a file of this repo carries that file's hash in the label,
# because compose recreates a container for a changed label and never for a
# changed file.
#
# And it follows each setting from .env.sample to the code that reads it (#1085):
# a key the sample offers must be used by a compose file, and a variable compose
# gives the app or the tile server must be read there.
#
# And it holds the workers' stop_grace_period to the time they take to hand
# unfinished tasks back (GEORIVA_CELERY_WORKER_STOP_SECONDS, ADR 0071).
#
# Run from anywhere:
#   .github/scripts/check-compose-drift.sh
#   .github/scripts/check-compose-drift.sh --write-hashes   after editing such a file

set -euo pipefail

write_hashes=false
case "${1:-}" in
    "") ;;
    --write-hashes) write_hashes=true ;;
    *) sed -n '/^# Run from/,/^$/s/^# \{0,1\}//p' "$0" >&2; exit 1 ;;
esac

repo="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$repo"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# The sample, with every blank that compose refuses filled in.
cp .env.sample "$work/env"
cat >>"$work/env" <<'EOF'
GEORIVA_TAG=drift-check
SECRET_KEY=drift-check
GEORIVA_DB_USER=georiva
GEORIVA_DB_PASSWORD=drift-check
GEORIVA_DB_NAME=georiva
MINIO_ROOT_USER=georiva
MINIO_ROOT_PASSWORD=drift-check
GEORIVA_BASE_DOMAIN=example.org
MINIO_PUBLIC_ENDPOINT=s3.example.org
GEORIVA_NETWORK_NAME=drift-check
UID=1000
GID=1000
EOF

# Nothing from the caller's shell may leak into the interpolation. The project
# name is fixed because the root file takes it from the folder, a worktree's too.
render() {
    env -i PATH="$PATH" HOME="$HOME" COMPOSE_PROJECT_NAME=georiva docker compose -f "$1" --env-file "$work/env" config --format json
}

# A service, the hash its label holds ("none" without one) and the hash of the
# repo files it bind-mounts, per line. Files git does not track are the
# server's own (plugins.toml), not a release's.
config_hashes() {
    local service label sources source files
    while IFS=$'\t' read -r service label sources; do
        files=()
        while read -r source; do
            [[ -f "$source" ]] && git ls-files --error-unmatch "$source" >/dev/null 2>&1 && files+=("$source")
        done < <(jq -r '.[]' <<<"$sources")
        ((${#files[@]})) || continue
        echo "$service $label $(cat "${files[@]}" | sha256sum | cut -d' ' -f1)"
    done < <(jq -r '.services | to_entries[] | [
        .key,
        (.value.labels["org.georiva.config-sha256"] // "none"),
        ([.value.volumes[]? | select(.type == "bind") | .source] | tojson)
      ] | join("\t")' "$1")
}

check_config_hashes() {
    local file="$1" service label hash stale=0
    while read -r service label hash; do
        [[ "$label" == "$hash" ]] && continue
        if $write_hashes && [[ "$label" != none ]]; then
            sed -i "s/org\.georiva\.config-sha256: $label\$/org.georiva.config-sha256: $hash/" "$file"
            echo "$file: $service updated"
            continue
        fi
        echo "$file: $service needs the label org.georiva.config-sha256: $hash (it has: $label)" >&2
        stale=1
    done < <(config_hashes "$2")
    return "$stale"
}

render docker-compose.yml >"$work/root.json"
render deploy/docker-compose.yml >"$work/deploy.json"

hashes_ok=true
check_config_hashes docker-compose.yml "$work/root.json" || hashes_ok=false
check_config_hashes deploy/docker-compose.yml "$work/deploy.json" || hashes_ok=false
if ! $hashes_ok; then
    cat >&2 <<'EOF'

A config file these services bind-mount has changed, and running servers would
keep the old one. Record the change with: just deploy-config-hashes
EOF
    exit 1
fi
if $write_hashes; then exit 0; fi

# Keys of .env.sample that no compose file uses, and what does.
not_for_compose=(
    GEORIVA_TEST_WORKERS # the justfile
)
# What GDAL reads for itself, in both images.
read_by_libraries='^(GDAL|CPL)_'

settings_ok=true
grep -hv '^ *#' docker-compose.yml deploy/docker-compose.yml >"$work/composes"
while read -r key; do
    [[ " ${not_for_compose[*]} " == *" $key "* ]] && continue
    grep -qE '\$\{'"$key"'[}:?+-]' "$work/composes" && continue
    echo ".env.sample offers $key, which neither compose file uses: setting it does nothing" >&2
    settings_ok=false
done < <(sed -nE 's/^#? ?([A-Z][A-Z0-9_]*)=.*/\1/p' .env.sample | sort -u)

# is_read <service> <path...>: every variable the service gets is named in the
# Python there, in quotes, or expanded by a shell script. A path is a file or a folder.
is_read() {
    local service="$1" key
    shift
    while read -r key; do
        [[ "$key" =~ $read_by_libraries ]] && continue
        grep -rqE --include='*.py' "\"$key\"" "$@" && continue
        grep -rqE --include='*.sh' '\$\{?'"$key"'\b' "$@" && continue
        echo "compose gives $service $key, which nothing there reads" >&2
        settings_ok=false
    done < <(jq -r --arg service "$service" '.services[$service].environment | keys[]' "$work/root.json")
}
is_read georiva georiva/src/georiva/config/settings docker-entrypoint.sh deploy/plugins/utils.sh
is_read georiva-titiler-app titiler-app/app titiler-app/docker-entrypoint.sh
$settings_ok || exit 1

# Docker kills a worker once its grace period is over, and what it held is then lost to the
# broker for hours, so it must have handed its tasks back well before.
stop_seconds="$(sed -nE 's/.*"GEORIVA_CELERY_WORKER_STOP_SECONDS", default=([0-9]+).*/\1/p' georiva/src/georiva/config/settings/base.py)"
[[ -n "$stop_seconds" ]] || { echo "GEORIVA_CELERY_WORKER_STOP_SECONDS has no default in settings/base.py" >&2; exit 1; }
# shellcheck disable=SC2016 # a jq program
too_short='
  def seconds: capture("^((?<h>[0-9]+)h)?((?<m>[0-9]+)m)?((?<s>[0-9]+)s)?$")
    | (.h // "0" | tonumber) * 3600 + (.m // "0" | tonumber) * 60 + (.s // "0" | tonumber);
  .services | to_entries[]
  | select((.value.command // [])[0] // "" | test("^celery-.*-worker$"))
  | select((.value.stop_grace_period // "10s" | seconds) < $stop + 30) | .key'
short="$(jq -r --argjson stop "$stop_seconds" "$too_short" "$work/root.json")"
if [[ -n "$short" ]]; then
    echo "these workers need a stop_grace_period of at least $((stop_seconds + 30))s, 30s more than GEORIVA_CELERY_WORKER_STOP_SECONDS:" >&2
    echo "$short" >&2
    exit 1
fi

if jq -e '[.services[] | select(has("build"))] | length > 0' "$work/deploy.json" >/dev/null; then
    echo "deploy/docker-compose.yml must build nothing; these services have build:" >&2
    jq -r '.services | to_entries[] | select(.value | has("build")) | "  " + .key' "$work/deploy.json" >&2
    exit 1
fi

# Both files' paths, rooted at the repo — the root file names deploy/nginx/...
# where deploy/ says ./nginx/..., and deploy/'s ./docker/ is deploy/docker/.
# shellcheck disable=SC2016  # a jq program: $repo and $root are jq's
normalise='
  def published($svc):
    {"georiva": "georiva", "georiva-titiler-app": "georiva-titiler-app",
     "georiva-stac-browser": "georiva-stac-browser"}[$svc] as $name
    | if $name then "ghcr.io/wmo-raf/\($name):drift-check" else null end;
  del(.name, .networks)
  | with_entries(select(.key | startswith("x-") | not))
  | walk(if type == "string" then gsub("^" + $repo + "/deploy/"; $repo + "/") else . end)
  | .services |= with_entries(
      .key as $svc
      | .value |= (
          del(.build)
          # Every service sharing the georiva image is published as georiva.
          | if $root and (.image == "georiva") then .image = published("georiva")
            elif $root and published($svc) then .image = published($svc)
            else . end
          | if $root and $svc != "georiva-web-proxy" then del(.ports) else . end
        )
    )
'

jq -S --arg repo "$repo" --argjson root true "$normalise" "$work/root.json" >"$work/root.norm.json"
jq -S --arg repo "$repo" --argjson root false "$normalise" "$work/deploy.json" >"$work/deploy.norm.json"

if ! diff -u --label docker-compose.yml --label deploy/docker-compose.yml \
    "$work/root.norm.json" "$work/deploy.norm.json"; then
    cat >&2 <<'EOF'

deploy/docker-compose.yml has drifted from docker-compose.yml (rendered and
normalised; - is the root file, + is deploy/). Make the same change in both,
or, if the difference is one deploy/ is meant to have, teach this script it
(.github/scripts/check-compose-drift.sh).
EOF
    exit 1
fi

echo "deploy/docker-compose.yml matches docker-compose.yml, and every setting is read"
