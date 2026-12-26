#!/usr/bin/env bash
# Fails when a release tag and georiva/src/georiva/version.py name different
# versions: the admin shows the second, and v0.6.0 went out calling itself v0.5.0.
#
#   check-release-version.sh v0.7.0
set -euo pipefail

tag="${1:?usage: check-release-version.sh <tag>}"
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

version="v$(python3 -I -c 'import runpy; print(runpy.run_path("georiva/src/georiva/version.py")["__version__"])')"

if [ "$tag" != "$version" ]; then
    echo "The tag is $tag, but georiva/src/georiva/version.py says $version." >&2
    echo "Set VERSION there, merge it, and tag that commit." >&2
    exit 1
fi
echo "$tag matches version.py"
