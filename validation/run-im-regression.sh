#!/usr/bin/env bash
# Run from any directory. A new SQLite file keeps disposable users out of the demo.
set -euo pipefail
cd "$(dirname "$0")/.."

full=false
mode=direct
for flag in "$@"; do
    case "$flag" in
        --full) full=true ;;
        --nats) mode=nats ;;
        *) echo "Usage: $0 [--full] [--nats]" >&2; exit 2 ;;
    esac
done

work=$(mktemp -d "${TMPDIR:-/tmp}/lyune-im-regression.XXXXXX")
demo_pid=
stop_demo() {
    if [[ -n "$demo_pid" ]]; then
        kill -TERM "$demo_pid" 2>/dev/null || true
        wait "$demo_pid" || true
        demo_pid=
    fi
}
cleanup() {
    local result=$?
    trap - EXIT INT TERM
    stop_demo
    if (( result == 0 )); then
        rm -rf "$work"
    else
        echo "Validation logs and temporary database retained in $work" >&2
    fi
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ "$mode" == nats ]]; then
    LYUNE_NATS_SERVER="$(bash validation/nats-server.sh "$work")"
    export LYUNE_NATS_SERVER
fi

start_demo() {
    local workers=$1
    local log="$work/demo-$workers.log"
    local -a args=(--no-open --workers "$workers")
    if [[ "$mode" == nats ]]; then args+=(--nats); fi
    echo "Starting local IM on $workers worker(s) with logs in $work"
    LYUNE_IM_RUN_DIR="$work/run-$workers" LYUNE_IM_DATABASE="$work/im-$workers.sqlite" \
        ./run-im-demo.sh "${args[@]}" > "$log" 2>&1 &
    demo_pid=$!
    # First-time native dependency builds can take several minutes.
    for ((i=0; i<1800; i++)); do
        if ! kill -0 "$demo_pid" 2>/dev/null; then break; fi
        if grep -Fq '真实 IM 已就绪' "$log"; then return; fi
        sleep 0.5
    done
    tail -n 50 "$log" >&2
    echo "The local demo did not become ready" >&2
    return 1
}

probe() {
    local name
    for name in "$@"; do
        echo "Running WSS $name"
        if [[ "$name" == mixed-im && "$full" == true ]]; then
            node validation/wss-mixed-im.mjs --latency
        else
            node "validation/wss-$name.mjs"
        fi
    done
}

node --test validation/wss-cancellation.test.mjs validation/web-client/im.test.mjs
start_demo 1
if [[ "$full" == true ]]; then
    # The capacity probe expects exactly one set of 64 WSS connection slots.
    probe capacity
fi
# Each probe registers disposable users. Reconnect also exercises password login.
probe protocol negative mixed-im reconnect-im
if [[ "$full" == true ]]; then
    probe slow-consumer long-stream
fi
stop_demo

start_demo 2
if [[ -n "${ELECTRON_BIN:-}" ]]; then
    echo "Running React IM in two Chromium renderers"
    "$ELECTRON_BIN" --user-data-dir="$work/web-profile" validation/web-client-im.cjs
else
    echo "Set ELECTRON_BIN to also run the React UI in Chromium"
fi
probe mixed-im presence
go -C validation/client-agent run ./cmd/im-mixed-load
stop_demo

if [[ "$full" == true ]]; then
    # The recovery probe owns separate Gateway and Reactor processes on the same ports.
    LYUNE_REACTOR_BINARY="$work/run-2/lyune-reactor" node validation/wss-fault-recovery.mjs "--$mode"
fi
# Inspect after shutdown so failures in final session_offline writes are visible.
if grep -F -e 'invalid state in submission queue' -e '[LIFECYCLE] cannot send event' \
    "$work/run-1/gateway.log" "$work/run-2/gateway.log" >&2; then
    exit 1
fi
echo "IM regression passed ($mode)"
