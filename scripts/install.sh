#!/bin/sh
# GitHub Releases ships this script with the version and binary digest filled in.
set -eu

install_dacq() {
    tag='@TAG@'
    digest='@SHA256@'
    asset=dacq-linux-x86_64
    url="https://github.com/Danielw412/dacq/releases/download/$tag/$asset"
    dir="$HOME/.local/bin"
    service=no
    agents=no
    while [ "$#" -gt 0 ]; do
        case "$1" in
            --service) service=yes ;;
            --agents) agents=yes ;;
            --bin-dir) shift; dir=${1:?--bin-dir needs a directory} ;;
            *) echo 'Usage: sh install.sh [--service] [--agents] [--bin-dir DIR]' >&2; exit 2 ;;
        esac
        shift
    done
    if [ "$(uname -s)-$(uname -m)" != Linux-x86_64 ]; then
        echo 'This download requires x86-64 Linux. See docs/INSTALL.md for source builds.' >&2
        exit 1
    fi
    if [ "${DACQ_HOME:-}" ] && [ "$service" = yes ]; then
        echo 'Unset DACQ_HOME before installing the login service.' >&2
        exit 1
    fi

    mkdir -p -- "$dir"
    dir=$(cd -P -- "$dir" && pwd)
    exe="$dir/dacq"
    tmp=$(mktemp -d "$dir/.dacq.XXXXXXXX")
    trap 'rm -f -- "$tmp/dacq"; rmdir -- "$tmp"' EXIT
    curl --proto '=https' --proto-redir '=https' -fsSL "$url" -o "$tmp/dacq"
    if ! (cd "$tmp" && printf '%s  dacq\n' "$digest" | sha256sum -c -); then
        echo 'SHA-256 verification failed. The existing installation is unchanged.' >&2
        exit 1
    fi
    chmod 755 "$tmp/dacq"
    if [ "$("$tmp/dacq" --version)" != "dacq ${tag#v}" ]; then
        echo 'Cannot run this release. Check your system and glibc version.' >&2
        exit 1
    fi
    mv -fT -- "$tmp/dacq" "$exe"
    echo "Installed dacq $tag in $dir"
    if [ "$(command -v dacq || :)" != "$exe" ]; then
        echo "Put $dir first on PATH in your shell profile and reopen your terminal."
    fi
    if [ "$service" = yes ]; then
        "$exe" service install
        "$exe" doctor
    else
        echo "To start the queue now and at login, run: \"$exe\" service install"
    fi
    if [ "$agents" = yes ]; then
        "$exe" agents install
    fi
}

install_dacq "$@"
