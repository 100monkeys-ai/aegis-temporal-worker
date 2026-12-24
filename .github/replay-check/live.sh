#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright 2026 100monkeys.ai
#
# Which worker image is live, read from the public registry, which anyone may
# read without signing in.
#
#   live.sh list        the images a run in progress may have begun on, one a
#                       line, by digest: `live` and `live-before`
#   live.sh mark <tag>  makes the image of <tag> `live`, and the one that was
#                       live `live-before`; needs a login that may push
#
# Docker Publish marks an image once its deploy has ended well, so an image
# that was published and never deployed is not taken for the live one. An
# image brought back by hand is `live-before`, and is checked too. Until the
# first mark, `latest` stands in. A registry that does not answer is an
# error, never an empty list.
set -euo pipefail

image=100monkeys-ai/aegis-temporal-worker

# The digest a tag points to; nothing when the registry says there is no tag.
digest_of() {
  local token answer status
  token="$(curl -fsS --retry 3 "https://ghcr.io/token?scope=repository:${image}:pull" |
    sed -n 's/.*"token":"\([^"]*\)".*/\1/p')"
  answer="$(curl -sSI --retry 3 -H "Authorization: Bearer ${token}" \
    -H 'Accept: application/vnd.oci.image.index.v1+json' \
    -H 'Accept: application/vnd.oci.image.manifest.v1+json' \
    -H 'Accept: application/vnd.docker.distribution.manifest.list.v2+json' \
    -H 'Accept: application/vnd.docker.distribution.manifest.v2+json' \
    "https://ghcr.io/v2/${image}/manifests/$1" | tr -d '\r')"
  status="$(sed -n 's/^HTTP[^ ]* \([0-9]*\).*/\1/p' <<<"$answer" | tail -n 1)"
  case "$status" in
    200) sed -n 's/^docker-content-digest: *//Ip' <<<"$answer" | tail -n 1 ;;
    404) ;;
    *)
      echo "live.sh: the registry answered '${status}' for the tag $1" >&2
      return 1
      ;;
  esac
}

case "${1:-}" in
  list)
    live="$(digest_of live)"
    before="$(digest_of live-before)"
    [ -n "$live" ] || live="$(digest_of latest)"
    [ -n "$live" ] || {
      echo "live.sh: no image is live and none is latest" >&2
      exit 1
    }
    echo "ghcr.io/${image}@${live}"
    if [ -n "$before" ] && [ "$before" != "$live" ]; then
      echo "ghcr.io/${image}@${before}"
    fi
    ;;
  mark)
    new="$(digest_of "$2")"
    [ -n "$new" ] || {
      echo "live.sh: no image has the tag $2" >&2
      exit 1
    }
    live="$(digest_of live)"
    [ "$new" != "$live" ] || exit 0
    if [ -n "$live" ]; then
      docker buildx imagetools create -t "ghcr.io/${image}:live-before" "ghcr.io/${image}@${live}"
    fi
    docker buildx imagetools create -t "ghcr.io/${image}:live" "ghcr.io/${image}@${new}"
    ;;
  *)
    echo "usage: live.sh list | mark <tag>" >&2
    exit 2
    ;;
esac
