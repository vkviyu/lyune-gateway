#!/usr/bin/env bash
# Dedicated loopback gate, independent of the demo database and listeners.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -z "${LYUNE_GATEWAY_BIN:-}" ]]; then
    zig build -Doptimize=ReleaseSafe
    export LYUNE_GATEWAY_BIN="$PWD/zig-out/bin/lyune_gateway"
fi
if [[ "$LYUNE_GATEWAY_BIN" != /* || ! -x "$LYUNE_GATEWAY_BIN" ]]; then
    echo 'LYUNE_GATEWAY_BIN must be an absolute path to an executable' >&2
    exit 2
fi
work=$(mktemp -d "${TMPDIR:-/tmp}/lyune-game.XXXXXX")
trap 'rm -rf "$work"' EXIT
go -C validation/client-agent test -tags=game -c -o "$work/game" ./game
# Keep client concurrency comparable across machines. This affects only
# the generator and its Go backend. Timed rooms use one gateway worker.
# The separate multi-worker admission test starts four.
export GOMAXPROCS=${GOMAXPROCS:-2}
echo "Game validation with $LYUNE_GATEWAY_BIN and GOMAXPROCS=$GOMAXPROCS"
"$work/game" -test.v -test.timeout=30m "$@"
