#!/usr/bin/env bash
# Ephemeral CA and leaf for the SDK and the peer-to-peer loopback tests.
set -euo pipefail
work=$1
case "$2" in
  peer)
    name=lyune-cluster
    usage=serverAuth,clientAuth
    names=DNS:lyune-cluster
    ;;
  sdk)
    name=localhost
    usage=serverAuth
    names=DNS:localhost,DNS:b.test,DNS:alias.test,DNS:guest.test,DNS:unknown.test,IP:127.0.0.1
    ;;
  *) echo "expected peer or sdk" >&2; exit 2 ;;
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
