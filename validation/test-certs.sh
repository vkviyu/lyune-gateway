#!/usr/bin/env bash
# Ephemeral CA and leaf certificates for the SDK, NATS and peer loopback tests.
set -euo pipefail
work=$1
case "$2" in
  peer)
    name=lyune-cluster
    usage=serverAuth,clientAuth
    names=DNS:lyune-cluster
    ;;
  sdk|nats)
    name=localhost
    usage=serverAuth
    if [[ "$2" == nats ]]; then usage=serverAuth,clientAuth; fi
    names=DNS:localhost,DNS:b.test,DNS:alias.test,DNS:guest.test,DNS:unknown.test,IP:127.0.0.1
    ;;
  *) echo "expected peer, sdk or nats" >&2; exit 2 ;;
esac
umask 077
openssl ecparam -name prime256v1 -genkey -noout -out "$work/ca.key"
cat > "$work/ca.cnf" <<'CONF'
[req]
distinguished_name = dn
[dn]
[ca]
basicConstraints = critical,CA:true
keyUsage = critical,keyCertSign,cRLSign
CONF
openssl req -new -x509 -sha256 -days 2 -key "$work/ca.key" -subj '/CN=Lyune validation' \
  -config "$work/ca.cnf" -extensions ca -out "$work/ca.pem"
openssl ecparam -name prime256v1 -genkey -noout -out "$work/leaf.key"
openssl req -new -key "$work/leaf.key" -subj "/CN=$name" -out "$work/leaf.csr"
cat > "$work/leaf.cnf" <<CONF
basicConstraints = critical,CA:false
keyUsage = critical,digitalSignature
extendedKeyUsage = $usage
subjectAltName = $names
CONF
openssl x509 -req -sha256 -days 2 -in "$work/leaf.csr" -CA "$work/ca.pem" -CAkey "$work/ca.key" \
  -set_serial 2 -extfile "$work/leaf.cnf" -out "$work/leaf.pem"

if [[ "$2" == nats ]]; then
    # Trusted issuer and key, but no SAN that matches the gateway's 127.0.0.1 endpoint.
    sed 's/^subjectAltName = .*/subjectAltName = DNS:other.invalid/' "$work/leaf.cnf" > "$work/wrong-host.cnf"
    openssl x509 -req -sha256 -days 2 -in "$work/leaf.csr" -CA "$work/ca.pem" -CAkey "$work/ca.key" \
      -set_serial 3 -extfile "$work/wrong-host.cnf" -out "$work/wrong-host.pem"
fi
