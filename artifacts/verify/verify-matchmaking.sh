#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

if [[ -z "${GO_BIN:-}" ]]; then
  for candidate in \
    /home/dev/toolchains/go127/bin/go \
    /home/dev/go1.27.4/go/bin/go \
    /home/dev/tools/go1.27.1/bin/go \
    /home/dev/tools/go/bin/go \
    "$(command -v go)"; do
    if [[ -x "$candidate" ]] && GOTOOLCHAIN=local "$candidate" version >/dev/null 2>&1; then
      GO_BIN="$candidate"
      break
    fi
  done
fi

if [[ -z "${GO_BIN:-}" || ! -x "$GO_BIN" ]]; then
  echo "error: no Go toolchain found" >&2
  exit 127
fi

GOFMT_BIN="$(dirname "$GO_BIN")/gofmt"
if [[ ! -x "$GOFMT_BIN" ]]; then
  GOFMT_BIN="$(command -v gofmt)"
fi

export GOTOOLCHAIN=local
export GOCACHE="${GOCACHE:-/home/dev/.cache/go-build}"

echo "ROOT=$ROOT"
echo "GO_BIN=$GO_BIN ($("$GO_BIN" version))"
echo "GOFMT_BIN=$GOFMT_BIN"

unformatted="$("$GOFMT_BIN" -l matchmaking examples/matchmaking)"
if [[ -n "$unformatted" ]]; then
  echo "gofmt reports unformatted files:"
  echo "$unformatted"
  exit 1
fi

"$GO_BIN" vet ./matchmaking
"$GO_BIN" test ./matchmaking -count=1 -v
"$GO_BIN" test -race ./matchmaking -count=1
"$GO_BIN" build ./matchmaking ./examples/matchmaking
"$GO_BIN" run ./examples/matchmaking
