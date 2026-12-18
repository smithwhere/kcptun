#!/usr/bin/env bash
# Build a native pair. Cross builds require a matching CC and target libc.
set -euo pipefail
cd "$(dirname "$0")"
export CGO_ENABLED=1
goos=$(go env GOOS)
goarch=$(go env GOARCH)
suffix=""
if [[ "$goos" == windows ]]; then
    suffix=".exe"
fi
out="build/cgo/$goos-$goarch"
mkdir -p "$out"
ldflags="-X main.VERSION=$(sh ./build-version.sh) -s -w"
for role in client server; do
    go build -mod=vendor -trimpath -ldflags "$ldflags" -o "$out/$role$suffix" "./$role"
done
