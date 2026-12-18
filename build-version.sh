#!/bin/sh
# One version source for developer builds, source archives and containers.
set -eu
version=${KCPTUN_VERSION:-}
if [ -z "$version" ] && [ -e .git ]; then
    version=$(git describe --tags --exact-match --match 'v[0-9]*' HEAD 2>/dev/null || true)
    if [ -z "$version" ]; then
        revision=$(git rev-parse --short=12 HEAD 2>/dev/null || true)
        if [ -n "$revision" ]; then version="dev-$revision"; fi
    fi
fi
case "$version" in
    v[0-9]*) version=${version#v} ;;
    '') version=SELFBUILD ;;
esac
case "$version" in
    *[!A-Za-z0-9._-]*|[-.]*) echo 'Invalid KCPTUN_VERSION' >&2; exit 1 ;;
esac
printf '%s\n' "$version"
