#!/usr/bin/env bash
# Run in a clean disposable checkout. Output belongs to the invoking CI job.
set -euo pipefail
out=$(realpath -m "${1:?output directory outside the checkout}")
cd "$(dirname "$0")/.."
case "$out/" in "$(pwd -P)/"*) echo 'Choose an output outside the checkout' >&2; exit 2 ;; esac
mkdir -p "$out"
test -z "$(ls -A "$out")"
python3 -m venv .venv
.venv/bin/python -m pip install --disable-pip-version-check -q -r bridge/requirements.txt
npm ci --ignore-scripts --no-audit --no-fund
npm test
SKYPILOT_DISABLE_USAGE_COLLECTION=1 SKYPILOT_DISABLE_UPDATE_CHECK=1 \
  .venv/bin/python -B -m unittest discover -s test -p 'test_*.py' -v
npm pack --ignore-scripts --pack-destination "$out"
(
  cd "$out"
  sha256sum ./*.tgz > SHA256SUMS
  sha256sum -c SHA256SUMS
)
