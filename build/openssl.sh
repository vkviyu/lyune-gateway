#!/bin/sh
# OpenSSL generates platform-specific headers and assembly. Keep its entire
# build tree in Zig's cache and never modify the fetched source package.
set -eu
zig=$1
triple=$2
source_dir=$(cd "$3" && pwd)
output=$4

case "$triple" in
    aarch64-macos*) platform=darwin64-arm64-cc ;;
    x86_64-macos*)  platform=darwin64-x86_64-cc ;;
    aarch64-linux*) platform=linux-aarch64 ;;
    x86_64-linux*)  platform=linux-x86_64 ;;
    *) echo "Unsupported OpenSSL target: $triple" >&2; exit 1 ;;
esac

mkdir -p "$output"
cd "$output"
# Keep the compiler path out of make variables. Configure and make invoke
# these tools through sh even when Zig was installed in a path with spaces.
export PATH="$(dirname "$zig"):$PATH"
export CC="zig cc -target $triple" AR="zig ar" RANLIB="zig ranlib"
# The release's generators write progress and Perl diagnostics to stderr.
# Capture them in the build cache and surface diagnostics on failure.
if ! (
    perl "$source_dir/Configure" "$platform" \
        no-shared no-module no-dso no-pinshared no-legacy no-autoload-config \
        no-tests no-docs -fPIC -fvisibility=hidden -O2 &&
    make -s -j4 build_libs
) >build.log 2>&1; then
    tail -n 100 build.log >&2
    exit 1
fi
