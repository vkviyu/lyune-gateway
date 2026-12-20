#!/usr/bin/env bash
# Real Core NATS, mTLS, QUIC and mixed-backend tests on ephemeral loopback ports.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -z "${LYUNE_GATEWAY_BIN:-}" ]]; then
    zig build -Doptimize=ReleaseSafe
    export LYUNE_GATEWAY_BIN="$PWD/zig-out/bin/lyune_gateway"
fi
work=$(mktemp -d "${TMPDIR:-/tmp}/lyune-nats.XXXXXX")
trap 'rm -rf "$work"' EXIT
broker=$(bash validation/nats-server.sh "$work")
./validation/test-certs.sh "$work" nats
export LYUNE_NATS_CERT_DIR="$work"
export LYUNE_NATS_SERVER="$broker"
go -C validation/sdk test -race -tags=natsintegration -count=1 -v ./backend/nats "$@"
