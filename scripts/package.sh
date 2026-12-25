#!/usr/bin/env bash
# Run from the checkout root on each native runner, including Git Bash on Windows.
set -euo pipefail
profile=${1:?expected debug or release}
version=$(sed -n 's/^version = "\([0-9.]*\)"$/\1/p' Cargo.toml)
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
if [[ ${GITHUB_REF_TYPE:-} == tag && $GITHUB_REF_NAME != "v$version" ]]; then
    echo "Expected tag v$version for Cargo.toml" >&2
    exit 1
fi
case "$RUNNER_OS" in
    Linux)   asset=dacq-linux-x86_64; ext=sh; exe=dacq ;;
    Windows) asset=dacq-windows-x86_64.exe; ext=ps1; exe=dacq.exe ;;
    *) exit 1 ;;
esac
mkdir -p dist
cp "target/$profile/$exe" "dist/$asset"
hash=$(sha256sum "dist/$asset" | cut -d ' ' -f1)
sed -e "s/@TAG@/v$version/g" -e "s/@SHA256@/$hash/g" "scripts/install.$ext" > "dist/install.$ext"
