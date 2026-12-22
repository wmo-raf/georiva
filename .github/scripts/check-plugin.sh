#!/usr/bin/env bash
# Checks one plugin against this checkout of core (#934, ADR 0069).
#
#   check-plugin.sh georiva-source-chirps
#
# Installs the plugin the way a server does — core's own `install-plugins`, into
# a site-plugins directory mounted read-only afterwards — then runs its tests,
# with the guards core holds a plugin to. Once installed, every step runs even when
# one fails, so one run says everything that is wrong.
#
# Needs a dev image built from this checkout (GEORIVA_IMAGE), and an env file
# (GEORIVA_ENV_FILE) naming a Postgres that may CREATE DATABASE, a Redis, and the
# settings compose always gives a plugin (AWS_S3_ENDPOINT_URL).
set -euo pipefail

repo=${1:?usage: check-plugin.sh <repository>}
image=${GEORIVA_IMAGE:-georiva:dev}
env_file=${GEORIVA_ENV_FILE:?set GEORIVA_ENV_FILE}
root=$(cd "$(dirname "$0")/../.." && pwd)

# Guards that walk what is registered or imported, so they judge a plugin only
# when one is installed: core's own CI runs them with none.
guards=(
  georiva.core.tests.test_plugin_core_imports
  georiva.core.tests.test_no_default_forms
  georiva.core.tests.test_admin_copy_disabled
  georiva.organisations.tests.test_fail_closed
)

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/site"
{
  echo "[[plugins]]"
  echo "name = \"$repo\""
  echo "git = \"https://github.com/wmo-raf/$repo.git\""
} > "$work/plugins.toml"

in_core() {
  docker run --rm --network host --env-file "$env_file" -v "$root/georiva:/georiva/app" "$@"
}

echo "::group::Install $repo"
in_core -v "$work/plugins.toml:/georiva/plugins.toml:ro" -v "$work/site:/georiva/site-plugins" \
  "$image" install-plugins || { echo "::error title=$repo::Could not install the plugin"; exit 1; }
echo "::endgroup::"

# The package under src/, which is the app's label; the folder is named after it.
app=$(ls "$work/site/src")

# A site install leaves a plugin without package metadata; the dev stack's editable
# install has it, and a plugin's tests may read their own version from it. Written
# beside the package, where importlib.metadata finds it.
echo "::group::Write package metadata"
in_core -v "$work/site:/georiva/site-plugins" -w "/georiva/site-plugins/src/$app" \
  --entrypoint /georiva/venv/bin/python "$image" -c "import setuptools; setuptools.setup()" --quiet egg_info
echo "::endgroup::"

failed=()
step() {
  local name=$1
  shift
  echo "::group::$name"
  in_core -v "$work/site:/georiva/site-plugins:ro" "$image" manage "$@" || failed+=("$name")
  echo "::endgroup::"
}

step "Missing migrations" makemigrations --check --dry-run "$app"
step "Plugin tests" test --noinput --parallel 4 "$app"
step "Core's guards" test --noinput --parallel 4 "${guards[@]}"

if [ ${#failed[@]} -gt 0 ]; then
  for name in "${failed[@]}"; do
    echo "::error title=$repo::$name failed against this version of core"
  done
  exit 1
fi
echo "$repo passes every check against this version of core"
