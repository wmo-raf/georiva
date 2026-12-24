#!/usr/bin/env bash
# Runs deploy/plugins/install_plugin.sh for real, against a local git repository.
#
#   .github/scripts/test-install-plugin.sh        or: just install-plugin-test
#
# What it holds: a plugin from a git repository that is not on GitHub installs at
# the tag its manifest entry pins (#1085). The script expects the image's paths,
# so it runs in a throwaway container with git in it; only pip is a stub.

set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"

docker run --rm -i -v "$repo/deploy/plugins:/scripts:ro" buildpack-deps:trixie-scm bash -s <<'EOF'
set -euo pipefail

mkdir -p /georiva/plugins /georiva/venv/bin
cp /scripts/utils.sh /georiva/plugins/
printf '#!/bin/sh\n' >/georiva/venv/bin/pip
chmod +x /georiva/venv/bin/pip
export DOCKER_USER=root NO_COLOR=1

# A plugin whose tag 1.0.0, branch `next` and default branch differ.
plugin=/tmp/georiva-source-demo
export GIT_AUTHOR_NAME=test GIT_AUTHOR_EMAIL=test@example.org GIT_COMMITTER_NAME=test GIT_COMMITTER_EMAIL=test@example.org
commit() {
    echo "$1" >"$plugin/src/georiva_source_demo/version"
    git -C "$plugin" add -A
    git -C "$plugin" commit --quiet -m "$1"
}
git init --quiet --initial-branch=main "$plugin"
mkdir -p "$plugin/src/georiva_source_demo"
touch "$plugin/pyproject.toml" "$plugin/src/georiva_source_demo/__init__.py"
commit "tag 1.0.0"
git -C "$plugin" tag 1.0.0
git -C "$plugin" checkout --quiet -b next
commit "branch next"
git -C "$plugin" checkout --quiet main
commit "default branch"

failures=0
# installs <what> <expected> <git source>
installs() {
    local actual
    if bash /scripts/install_plugin.sh --overwrite --git "$3" >/tmp/log 2>&1; then
        actual="$(cat /georiva/plugins/georiva_source_demo/src/georiva_source_demo/version)"
    else
        actual=fails
    fi
    if [[ "$actual" == "$2" ]]; then
        echo "ok    $1"
    else
        echo "FAIL  $1: expected '$2', got '$actual'"
        sed 's/^/        /' /tmp/log
        failures=$((failures + 1))
    fi
}

installs "a tag" "tag 1.0.0" "file://$plugin#1.0.0"
installs "a branch" "branch next" "file://$plugin#next"
installs "no tag: the default branch" "default branch" "file://$plugin"
installs "a tag the repository does not have" fails "file://$plugin#9.9.9"

((failures == 0)) || { echo "$failures failed" >&2; exit 1; }
echo "install_plugin.sh installs the version a git source pins"
EOF
