#!/usr/bin/env bash
# Exercise the published script with a local stand-in for curl.
set -euo pipefail
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
export HOME="$root/test user" DACQ_HOME="$root/test user/home"
export fixture="$PWD/dist/dacq-linux-x86_64"
chmod +x "$fixture"
export version
version=$("$fixture" --version | cut -d ' ' -f2)
export PATH="$root:$PATH"
cat > "$root/curl" <<'EOF'
#!/bin/sh
set -eu
while [ "$#" -gt 3 ]; do shift; done
[ "$1" = "https://github.com/Danielw412/dacq/releases/download/v$version/dacq-linux-x86_64" ]
[ "$2" = -o ]
if [ "${corrupt:-}" ]; then echo bad > "$3"; else cp "$fixture" "$3"; fi
EOF
chmod +x "$root/curl"
mkdir -p "$DACQ_HOME/.codex"
exe="$HOME/.local/bin/dacq"
sh -c "$(cat dist/install.sh)" --
test ! -e "$DACQ_HOME/.codex/AGENTS.md"
echo old > "$exe"
if corrupt=1 sh dist/install.sh; then exit 1; fi
test "$(cat "$exe")" = old
sh dist/install.sh --agents
sh dist/install.sh --agents
"$exe" agents status | grep 'Codex .*has the rule'
test "$(ls -A "$HOME/.local/bin")" = dacq
