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

export SDK_RAW_PORT=${SDK_RAW_PORT:-18443}
wss_port=${SDK_WSS_PORT:-18444}
backend_port=${SDK_REACTOR_PORT:-19443}
export SDK_WSS_URL="wss://localhost:$wss_port/lyune/v2"
export SDK_CA="$work/ca.pem"
export NODE_EXTRA_CA_CERTS="$SDK_CA"
export SDK_UNTRUSTED_CA="$root/server.crt"
for spec in "-iUDP:$SDK_RAW_PORT" "-iTCP:$wss_port" "-iUDP:$backend_port"; do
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
subjectAltName = DNS:localhost,IP:127.0.0.1
CONF
openssl x509 -req -sha256 -days 2 -in "$work/leaf.csr" -CA "$SDK_CA" -CAkey "$work/ca.key" \
  -set_serial 2 -extfile "$work/leaf.cnf" -out "$work/leaf.pem"

node - "$work" "$wss_port" "$backend_port" <<'JS'
const fs = require('node:fs')
const path = require('node:path')
const [work, wssPort, backendPort] = process.argv.slice(2)
const g = JSON.parse(fs.readFileSync('config/validation-im-macos.json'))
const tls = { certificate_file: path.join(work, 'leaf.pem'), private_key_file: path.join(work, 'leaf.key') }
Object.assign(g.server, tls, { listen_port: Number(process.env.SDK_RAW_PORT) })
g.server.wss.listen_port = Number(wssPort)
for (const route of g.backend.direct.routes) route.endpoints[0].port = Number(backendPort)
fs.writeFileSync(path.join(work, 'gateway.json'), JSON.stringify(g))
fs.writeFileSync(path.join(work, 'reactor.json'), JSON.stringify({
  ...tls, listen: '127.0.0.1:' + backendPort, database_path: path.join(work, 'im.sqlite'),
  echo_delay: '0s', presence_lease: '45s',
}))
JS

reactor=${SDK_REACTOR_BIN:-"$work/reactor"}
if [[ -z "${SDK_REACTOR_BIN:-}" ]]; then
  go -C "${REACTOR_DIR:-$root/../lyune-reactor/reactor}" build -o "$reactor" .
fi
if [[ -z "${SDK_GATEWAY_BIN:-}" ]]; then zig build -Doptimize=ReleaseSafe; fi
gateway=${SDK_GATEWAY_BIN:-"$root/zig-out/bin/lyune_gateway"}
node bindings/node/build.mjs
"$reactor" --config "$work/reactor.json" > "$work/reactor.log" 2>&1 &
pids+=("$!")
"$gateway" server --config "$work/gateway.json" > "$work/gateway.log" 2>&1 &
pids+=("$!")
for ((attempt=0; attempt<100; attempt++)); do
  for pid in "${pids[@]}"; do kill -0 "$pid"; done
  if nc -z 127.0.0.1 "$wss_port" 2>/dev/null; then break; fi
  sleep 0.1
done

node validation/client-sdk-im.cjs
if [[ -n "${ELECTRON_BIN:-}" ]]; then
  "$ELECTRON_BIN" --user-data-dir="$work/electron-profile" validation/client-sdk-im.cjs
fi
