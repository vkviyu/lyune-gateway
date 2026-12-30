#!/usr/bin/env bash
# Isolated Zig, C and Go integration tests against the local sources.
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${1:-Debug}
if (( $# > 1 )) || [[ "$mode" != Debug && "$mode" != ReleaseSafe ]]; then
    echo "Usage: $0 [Debug|ReleaseSafe]" >&2
    exit 2
fi

node validation/check-architecture.mjs
node --test tools/gateway-health.test.mjs
# A workspace can hide missing per-module go.sum entries from downstream builds.
for module in sdk reactor reactor/examples/im-sqlite client-agent; do
    GOWORK=off go -C "validation/$module" list -mod=readonly -deps -test ./... >/dev/null
done
work=$(mktemp -d "${TMPDIR:-/tmp}/lyune-core.XXXXXX")
reactor_pid=
stop_reactor() {
    if [[ -n "$reactor_pid" ]]; then
        kill -TERM "$reactor_pid" 2>/dev/null || true
        wait "$reactor_pid" || true
        reactor_pid=
    fi
}
cleanup() {
    local result=$?
    trap - EXIT INT TERM
    stop_reactor
    if (( result == 0 )); then
        rm -rf "$work"
    else
        echo "Core test files retained in $work" >&2
    fi
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Do not reuse the demo's fixed ports or the developer's SQLite file.
go -C validation/reactor/examples/im-sqlite build -o "$work/reactor" .
node - "$work" <<'JS'
const fs = require('node:fs')
const path = require('node:path')
const work = process.argv[2]
const config = require('./validation/reactor/examples/im-sqlite/config/reactor.json')
fs.writeFileSync(path.join(work, 'reactor.json'), JSON.stringify({
  ...config, listen: '127.0.0.1:0', database_path: path.join(work, 'im.sqlite'),
  certificate_file: path.resolve('server.crt'), private_key_file: path.resolve('server.key'),
}))
JS
"$work/reactor" --config "$work/reactor.json" > "$work/reactor.log" 2>&1 &
reactor_pid=$!
port=
for ((i=0; i<150; i++)); do
    if ! kill -0 "$reactor_pid" 2>/dev/null; then break; fi
    port=$(sed -nE 's/^.*QUIC server listening on 127\.0\.0\.1:([0-9]+)$/\1/p' "$work/reactor.log")
    if [[ "$port" =~ ^[0-9]+$ ]]; then break; fi
    sleep 0.1
done
if [[ ! "$port" =~ ^[0-9]+$ ]]; then
    tail -n 30 "$work/reactor.log" >&2
    echo "Local Reactor failed to start" >&2
    exit 1
fi
echo "Testing $mode with Go Reactor on 127.0.0.1:$port"
./validation/test-certs.sh "$work" peer
LYUNE_PEER_TEST_CERT="$work/leaf.pem" LYUNE_PEER_TEST_KEY="$work/leaf.key" LYUNE_PEER_TEST_CA="$work/ca.pem" \
LYUNE_REACTOR_TEST_PORT="$port" zig build install test client-sdk \
    -Doptimize="$mode" -Denable-integration-tests=true --summary all
stop_reactor
./validation/check-client-abi.sh
# Exercise the installed header and library as a C host on the native target.
zig cc -std=c11 -Wall -Wextra -Werror -Izig-out/include validation/client-sdk-abi.c \
    -Lzig-out/lib -llyune_client -Wl,-rpath,"$PWD/zig-out/lib" -o "$work/client-sdk-abi"
"$work/client-sdk-abi"

# Each Go test starts its own gateway and loopback peers on ephemeral ports.
packages=(./sdk/... ./reactor/... ./reactor/examples/im-sqlite/... ./client-agent/...)
go -C validation vet -tags=integration,game,sdkinterop,natsintegration,resources "${packages[@]}"
LYUNE_GATEWAY_BIN="$PWD/zig-out/bin/lyune_gateway" go -C validation test \
    -tags=integration -race -count=1 "${packages[@]}"
