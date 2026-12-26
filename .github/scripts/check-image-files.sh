#!/usr/bin/env bash
# Fails when a file of core's source is not in the production image.
#
#   check-image-files.sh georiva:prod
#
# The image installs core as a package, which holds only what georiva/MANIFEST.in
# names. Dev and the tests run from the source, where every file is there: v0.6.0
# went out without the products' workflow files, and its Derived products page
# was a 500.
set -euo pipefail

image=${1:?usage: check-image-files.sh <image>}
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Left out on purpose: tests with their fixtures, and what the datetime
# selector's bundle is built from (the bundle itself is under static/).
git ls-files georiva/src/georiva |
    sed 's|^georiva/src/||' |
    grep -vE '/tests/|^georiva/config/(datetime-selector/|test_shards\.json$)' |
    LC_ALL=C sort > "$work/source"

docker run --rm --entrypoint sh "$image" -c \
    'cd /georiva/venv/lib/python3*/site-packages && find georiva -type f' |
    LC_ALL=C sort > "$work/image"

if [ ! -s "$work/source" ] || [ ! -s "$work/image" ]; then
    echo "No files to compare" >&2
    exit 1
fi

missing=$(LC_ALL=C comm -23 "$work/source" "$work/image")
if [ -n "$missing" ]; then
    echo "In the source, but not in $image:" >&2
    echo "$missing" >&2
    echo "Name them in georiva/MANIFEST.in, or leave them out here if nothing needs them at run time." >&2
    exit 1
fi
echo "All $(wc -l < "$work/source") files are in $image"
