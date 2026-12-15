#!/usr/bin/env bash
# Open an issue when STAC Browser has a newer release than the one we build (#1002).
#
# Dependabot cannot: our version is a git tag in a build ARG, not a base image.
# This upgrades nothing. Our Dockerfile follows upstream's step by step, so
# moving the version needs someone to compare the two.
#
# Needs GH_TOKEN, and GH_REPO or a checkout. DRY_RUN=1 prints the issue instead.
set -euo pipefail

upstream=radiantearth/stac-browser
dockerfile="$(dirname "$0")/../../deploy/stac-browser/Dockerfile"

# A version that cannot be read stops the run: passing quietly would look like
# being up to date.
require_version() {
    if [[ ! $2 =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        echo "Cannot read $1: got '$2'" >&2
        exit 1
    fi
}

ours="$(sed -n 's/^ARG STAC_BROWSER_VERSION=//p' "$dockerfile")"
require_version "our version from $dockerfile" "$ours"

# GitHub's "latest" leaves out drafts and pre-releases.
latest="$(gh api "repos/$upstream/releases/latest" --jq .tag_name)"
require_version "the latest release of $upstream" "$latest"

if [[ "$(printf '%s\n' "$ours" "$latest" | sort -V | tail -n 1)" == "$ours" ]]; then
    echo "Up to date: we build $ours, the latest release is $latest."
    exit 0
fi

# One issue per upstream version, open or closed: closing it means "not this one".
title="STAC Browser $latest is out"
existing="$(TITLE="$title" gh issue list --state all --limit 100 --search "in:title \"$title\"" \
    --json number,title --jq '[.[] | select(.title == env.TITLE) | .number] | first // empty')"
if [[ -n "$existing" ]]; then
    echo "$latest is newer than $ours, and #$existing already says so."
    exit 0
fi

body="We build STAC Browser $ours; $latest is out.

- Release notes, for every version in between: https://github.com/$upstream/releases
- What changed: https://github.com/$upstream/compare/$ours...$latest

To move to it, change \`STAC_BROWSER_VERSION\` in \`deploy/stac-browser/Dockerfile\`, and bring the rest of that file in line with upstream's at that version.

Opened by \`.github/workflows/stac-browser-release.yml\`. Close this to skip $latest; the next release gets its own issue."

if [[ -n "${DRY_RUN:-}" ]]; then
    printf '%s\n\n%s\n' "$title" "$body"
    exit 0
fi
gh issue create --title "$title" --label needs-triage --body "$body"
