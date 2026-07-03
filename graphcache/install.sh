#!/usr/bin/env bash
# GraphCache — one-command local setup.
# Checks Go, builds the binary, runs the test suite, prints next steps.
set -euo pipefail

cd "$(dirname "$0")"

MIN_GO_MINOR=22
bold() { printf '\033[1m%s\033[0m\n' "$*"; }
fail() { printf '\033[31merror:\033[0m %s\n' "$*" >&2; exit 1; }

bold "GraphCache setup"

# ---------------------------------------------------------------- 1. Go
if ! command -v go >/dev/null 2>&1; then
  cat >&2 <<'EOF'
error: Go is not installed (it is the only prerequisite).

  Install it in one of these ways, then re-run ./install.sh:
    • https://go.dev/dl              (official installer, all platforms)
    • macOS:  brew install go
    • Ubuntu: sudo snap install go --classic
EOF
  exit 1
fi

GOVER="$(go env GOVERSION)"                    # e.g. go1.22.5
MINOR="$(echo "${GOVER#go}" | cut -d. -f2)"
if [ "${MINOR:-0}" -lt "$MIN_GO_MINOR" ]; then
  fail "Go >= 1.$MIN_GO_MINOR required, found $GOVER — update via https://go.dev/dl"
fi
echo "✓ $GOVER"

# ---------------------------------------------------------------- 2. build
mkdir -p bin
go build -o bin/graphcache ./cmd/graphcache
echo "✓ built bin/graphcache ($(du -h bin/graphcache | cut -f1 | tr -d ' '))"

# ---------------------------------------------------------------- 3. tests
echo "  running test suite..."
if go test ./... >/tmp/graphcache-test.log 2>&1; then
  echo "✓ all tests pass"
else
  cat /tmp/graphcache-test.log
  fail "tests failed (see output above)"
fi

# ---------------------------------------------------------------- done
cat <<'EOF'

Setup complete. Try:

  ./bin/graphcache demo     # 90-second guided tour (caching, replication, consistency)
  ./bin/graphcache bench    # benchmark: QPS, p99, cache hit-rate
                            #   add -users 30000 on machines with < 4 GB free RAM
  ./bin/graphcache serve    # HTTP API on :8080  (data persists in ./data)

Docs: README.md (setup, API, architecture) · OVERVIEW.md (plain-English tour)
EOF
