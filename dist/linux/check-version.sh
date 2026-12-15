#!/usr/bin/env bash
# Require both package managers to identify the same upstream release.
set -euo pipefail
cd "$(dirname "$0")/../.."
if (( $# )); then
    tag=$1
else
    tag=$(printf '%s\n' docs/releases/v*.md | sort -V | tail -1)
    tag=$(basename "$tag" .md)
fi
[[ $tag =~ ^v[0-9]{8}([.-][0-9A-Za-z.-]+)?$ ]] && test -f "docs/releases/$tag.md" || {
    echo "Expected release notes for a versioned tag, got $tag" >&2
    exit 1
}
deb=$(sed -n '1s/^kcptun (\(.*\)) .*/\1/p' dist/linux/debian/changelog)
rpm=$(awk '$1 == "Version:" {print $2}' dist/linux/kcptun.spec.rpm)
if [[ ${deb%-*} != "${tag#v}" || $rpm != "${tag#v}" ]]; then
    echo "Expected $tag, got Debian $deb and RPM $rpm" >&2
    exit 1
fi
printf '%s\n' "${tag#v}"
