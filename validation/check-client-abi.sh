#!/usr/bin/env bash
# Compare the exported client API to the installed header. Also usable with a
# Linux cross-build on macOS (Apple's objdump can read ELF dynamic symbols).
set -euo pipefail
cd "$(dirname "$0")/.."
prefix=${1:-zig-out}
work=$(mktemp -d "${TMPDIR:-/tmp}/lyune-abi.XXXXXX")
trap 'rm -rf "$work"' EXIT
export LC_ALL=C

sed -nE 's/.*(lyune_client_[a-z0-9_]+)\(.*/\1/p' "$prefix/include/lyune_client.h" | sort >"$work/expected"
test -s "$work/expected"
if [[ -f "$prefix/lib/liblyune_client.dylib" ]]; then
    lib="$prefix/lib/liblyune_client.dylib"
    nm -gjU "$lib" | sed 's/^_//' | sort >"$work/actual"
    otool -L "$lib" >"$work/dependencies"
else
    lib="$prefix/lib/liblyune_client.so"
    objdump -T "$lib" | awk '/^[0-9a-f]+ / && !/\*UND\*/ {print $NF}' | sort >"$work/actual"
    objdump -p "$lib" >"$work/dependencies"
fi
diff -u "$work/expected" "$work/actual"
if grep -E 'lib(ssl|crypto|boringssl)\.' "$work/dependencies" >&2; then
    echo "Unexpected dynamic TLS dependency in $lib" >&2
    exit 1
fi
echo "$lib exports exactly $(awk 'END {print NR}' "$work/expected") header functions and embeds its TLS libraries"
