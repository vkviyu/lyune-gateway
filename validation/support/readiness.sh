# Sourced by the demo and isolated validation scripts. The caller owns cleanup.
# wait_for_service NAME PID LOG_FILE log|http MARKER_OR_URL [INTERVAL [ATTEMPTS]]
wait_for_service() {
    local name=$1 pid=$2 file=$3 probe=$4 target=$5
    local interval=${6:-0.2} attempts=${7:-150} step reason="等待就绪超时"
    for ((step = 0; step < attempts; step++)); do
        if ! kill -0 "$pid" 2>/dev/null; then
            reason="在就绪前退出"
            break
        fi
        case "$probe" in
            log)  if grep -Fq -- "$target" "$file" 2>/dev/null; then return 0; fi ;;
            http) if curl --fail --silent --max-time 1 "$target" >/dev/null 2>&1; then return 0; fi ;;
            *) echo "Unknown readiness probe $probe" >&2; return 2 ;;
        esac
        sleep "$interval"
    done
    printf '\n---- %s ----\n' "$file" >&2
    tail -n 60 "$file" >&2 || true
    printf '%s %s (%s %s)\n' "$name" "$reason" "$probe" "$target" >&2
    return 1
}
