#!/usr/bin/env bash
# Locate a local broker or build a pinned release into the disposable test directory.
set -euo pipefail
if [[ -n "${LYUNE_NATS_SERVER:-}" ]]; then
    command -v "$LYUNE_NATS_SERVER"
elif command -v nats-server >/dev/null; then
    command -v nats-server
else
    destination="$(cd "$1" && pwd)/nats-bin"
    mkdir -p "$destination"
    echo "Building nats-server v2.15.4 in $destination" >&2
    module=github.com/nats-io/nats-server/v2@v2.15.4
    cached="$(go env GOMODCACHE)/$module"
    # With a warm module cache this also works offline, without go install's
    # extra version/deprecation lookup or changes to the user's GOBIN.
    build_from_cache() {
        [[ -f "$cached/go.mod" ]] && GOWORK=off GOTOOLCHAIN=local GOPROXY=off \
            go build -C "$cached" -mod=readonly -o "$destination/nats-server" .
    }
    build_from_cache || GOWORK=off GOBIN="$destination" go install "$module"
    printf '%s\n' "$destination/nats-server"
fi
