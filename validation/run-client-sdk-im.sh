#!/usr/bin/env bash
# A separate gateway, Reactor and SQLite database for the native SDK acceptance run.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
work=$(mktemp -d "${TMPDIR:-/tmp}/lyune-sdk-im.XXXXXX")
pids=()
cleanup() {
  for pid in "${pids[@]:-}"; do [[ -z "$pid" ]] || kill "$pid" 2>/dev/null || true; done
  wait || true
  if [[ "$1" != 0 ]]; then
    echo "Test files and logs: $work" >&2
  else
    rm -rf "$work"
  fi
}
trap 'cleanup $?' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_for_log() {
  local pid=$1 file=$2 marker=$3
  for ((attempt=0; attempt<150; attempt++)); do
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    if grep -Fq "$marker" "$file"; then return 0; fi
    sleep 0.1
  done
  echo "Missing readiness marker '$marker' in $file" >&2
  tail -n 30 "$file" >&2
  return 1
}

export SDK_RAW_PORT=${SDK_RAW_PORT:-18443}
wss_port=${SDK_WSS_PORT:-18444}
backend_port=${SDK_REACTOR_PORT:-19443}
second_port=${SDK_SECOND_REACTOR_PORT:-19444}
export SDK_WSS_URL="wss://localhost:$wss_port/lyune/v2"
export SDK_CA="$work/ca.pem"
export NODE_EXTRA_CA_CERTS="$SDK_CA"
export SDK_UNTRUSTED_CA="$root/server.crt"
for spec in "-iUDP:$SDK_RAW_PORT" "-iTCP:$wss_port" "-iUDP:$backend_port" "-iUDP:$second_port"; do
  if lsof -nP "$spec"; then echo "Test port already in use: $spec" >&2; exit 1; fi
done

# An ECDSA trust anchor and separate localhost leaf exercise both chain and hostname checks.
openssl ecparam -name prime256v1 -genkey -noout -out "$work/ca.key"
cat > "$work/ca.cnf" <<'CONF'
[req]
distinguished_name = dn
[dn]
[ca]
basicConstraints = critical,CA:true
keyUsage = critical,keyCertSign,cRLSign
CONF
openssl req -new -x509 -sha256 -days 2 -key "$work/ca.key" -subj '/CN=Lyune SDK validation' \
  -config "$work/ca.cnf" -extensions ca -out "$SDK_CA"
openssl ecparam -name prime256v1 -genkey -noout -out "$work/leaf.key"
openssl req -new -key "$work/leaf.key" -subj '/CN=localhost' -out "$work/leaf.csr"
cat > "$work/leaf.cnf" <<'CONF'
basicConstraints = critical,CA:false
keyUsage = critical,digitalSignature
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost,DNS:b.test,DNS:alias.test,DNS:guest.test,DNS:unknown.test,IP:127.0.0.1
CONF
openssl x509 -req -sha256 -days 2 -in "$work/leaf.csr" -CA "$SDK_CA" -CAkey "$work/ca.key" \
  -set_serial 2 -extfile "$work/leaf.cnf" -out "$work/leaf.pem"

node - "$work" "$wss_port" "$backend_port" "$second_port" <<'JS'
const fs = require('node:fs')
const path = require('node:path')
const [work, wssPort, backendPort, secondPort] = process.argv.slice(2)
const g = JSON.parse(fs.readFileSync('config/validation-im-macos.json'))
const tls = { certificate_file: path.join(work, 'leaf.pem'), private_key_file: path.join(work, 'leaf.key') }
g.listeners.tls = tls
g.listeners.quic.port = Number(process.env.SDK_RAW_PORT)
g.listeners.wss.port = Number(wssPort)
g.backends.reactor.endpoints[0].port = Number(backendPort)
fs.writeFileSync(path.join(work, 'gateway.json'), JSON.stringify(g))
for (const [name, port] of [['im', backendPort], ['second', secondPort]]) {
  fs.writeFileSync(path.join(work, name + '-reactor.json'), JSON.stringify({
    ...tls, listen: '127.0.0.1:' + port, database_path: path.join(work, name + '.sqlite'),
    echo_delay: '0s', presence_lease: '45s',
  }))
}
g.realms[0].id = 7
delete g.realms[0].default
g.realms[0].server_names = ['localhost']
fs.writeFileSync(path.join(work, 'named.json'), JSON.stringify(g))
JS

reactor=${SDK_REACTOR_BIN:-"$work/reactor"}
if [[ -z "${SDK_REACTOR_BIN:-}" ]]; then
  go -C "${REACTOR_DIR:-$root/validation/reactor/examples/im-sqlite}" build -o "$reactor" .
fi
if [[ -z "${SDK_GATEWAY_BIN:-}" ]]; then zig build -Doptimize=ReleaseSafe; fi
gateway=${SDK_GATEWAY_BIN:-"$root/zig-out/bin/lyune_gateway"}
node bindings/node/build.mjs
"$reactor" --config "$work/im-reactor.json" > "$work/reactor.log" 2>&1 &
pids+=("$!")
wait_for_log "$!" "$work/reactor.log" "QUIC server listening"
"$gateway" server --config "$work/gateway.json" > "$work/gateway.log" 2>&1 &
default_gateway_pid=$!
pids+=("$default_gateway_pid")
wait_for_log "$default_gateway_pid" "$work/gateway.log" "[WSS] listener started"
wait_for_log "$default_gateway_pid" "$work/gateway.log" "[BACKEND] transport ready"

node validation/client-sdk-im.cjs
if [[ -n "${ELECTRON_BIN:-}" ]]; then
  "$ELECTRON_BIN" --user-data-dir="$work/electron-profile" validation/client-sdk-im.cjs
fi

# Repeat on the same listener ports with named realms and two independent Reactor databases.
kill "$default_gateway_pid"
wait "$default_gateway_pid"
pids=("${pids[0]}")
"$reactor" --config "$work/second-reactor.json" > "$work/second-reactor.log" 2>&1 &
pids+=("$!")
wait_for_log "$!" "$work/second-reactor.log" "QUIC server listening"
"$gateway" server --config "$work/named.json" > "$work/named.log" 2>&1 &
named_pid=$!
pids+=("$named_pid")
node validation/multi-realm-auth.mjs "$work" "$named_pid" "$second_port"
