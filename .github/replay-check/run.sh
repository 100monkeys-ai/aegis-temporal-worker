#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright 2026 100monkeys.ai
#
# Do runs that the old worker began go on when the new worker takes them over?
# Run before a worker release, with the image that is live and the new one:
#
#   .github/replay-check/run.sh <old image> <new image>
#
# Needs docker, or podman with ENGINE=podman, curl and sha256sum. Everything
# runs in containers on a network of this run's own; no port is opened. The
# server is the Temporal version production runs (CLI 0.12.0, Server 1.23.0),
# as CI's Image job pins it. What each step does is in check.mjs.
#
# Every line must read GREEN. RED in `record` means the check itself proves
# nothing. RED in `replay` or `finish` means such runs would stand still.
set -euo pipefail

old="$1"
new="$2"
engine="${ENGINE:-docker}"
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
net="replay-check-$$"

cleanup() {
  "$engine" rm -f "$net-temporal" >/dev/null 2>&1 || true
  "$engine" network rm "$net" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

mkdir "$work/bin" "$work/histories"
chmod 755 "$work"
chmod 777 "$work/histories"
curl -fsSL -o "$work/cli.tar.gz" \
  https://github.com/temporalio/cli/releases/download/v0.12.0/temporal_cli_0.12.0_linux_amd64.tar.gz
echo "5c4ac5de2b1aad12488501fbab75719e1f2ee1397b580dd862781a43f84f9b1f  $work/cli.tar.gz" | sha256sum -c - >/dev/null
tar -xzf "$work/cli.tar.gz" -C "$work/bin" temporal

"$engine" network create "$net" >/dev/null
"$engine" run -d --name "$net-temporal" --network "$net" -v "$work/bin:/cli:ro" \
  --entrypoint /cli/temporal "$new" \
  server start-dev --ip 0.0.0.0 --headless --log-level error >/dev/null

step() { # step MODE IMAGE
  "$engine" run --rm --network "$net" \
    -v "$here:/app/replay-check:ro" -v "$work/histories:/histories" \
    -e TEMPORAL_ADDRESS="$net-temporal:7233" -e WORK_DIR=/histories \
    --entrypoint node "$2" /app/replay-check/check.mjs "$1"
}

echo "old: $old"
echo "new: $new"
step record "$old"
status=0
step replay "$new" || status=1
step finish "$new" || status=1
exit "$status"
