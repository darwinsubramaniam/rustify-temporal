#!/usr/bin/env bash
# Run parity steps against the Go Temporal server and rustify-temporal and compare every outcome.
# Exits non-zero if any step differs.
#
#   scripts/namespace-parity.sh                  namespace steps (e2e/namespace_parity.py)
#   scripts/namespace-parity.sh e2e/wft_parity.py   any other parity script
#   TEMPORAL_SRC=/path/to/temporal picks the Go source.
#   PORT_PREFIX=2 moves every port from 1xxxx to 2xxxx, so several runs can share a machine.
#   GO_DYNAMIC_CONFIG=FILE overrides Go dynamic config keys (see scripts/go-server.sh). By default a
#   script's e2e/<name>.dynamicconfig.yaml is used if there is one; other scripts get no overrides.
set -euo pipefail
export PORT_PREFIX="${PORT_PREFIX:-1}"
GO_PORT="${PORT_PREFIX}7233" RS_PORT="${PORT_PREFIX}7333"
SCRIPT="${1:-e2e/namespace_parity.py}"
export PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$PATH"
cd "$(dirname "$0")/.."
ROOT="$PWD"
OUT="$(mktemp -d /tmp/rustify-nsparity.XXXXXX)"

if [ -z "${GO_DYNAMIC_CONFIG:-}" ] && [ -f "${SCRIPT%.py}.dynamicconfig.yaml" ]; then
  export GO_DYNAMIC_CONFIG="${SCRIPT%.py}.dynamicconfig.yaml"
fi
if [ -n "${GO_DYNAMIC_CONFIG:-}" ]; then
  GO_DYNAMIC_CONFIG="$(cd "$(dirname "$GO_DYNAMIC_CONFIG")" && pwd)/$(basename "$GO_DYNAMIC_CONFIG")"
  export GO_DYNAMIC_CONFIG
fi

cargo build -q
"$ROOT/scripts/go-server.sh" "$OUT" "${TEMPORAL_SRC:-}"

"$OUT/temporal-server" --config-file "$OUT/go-server.yaml" --allow-no-auth start >"$OUT/go.log" 2>&1 &
GO_PID=$!
"$ROOT/target/debug/rustify-temporal" --port "$RS_PORT" --db "$OUT/rustify.db" >"$OUT/rustify.log" 2>&1 &
RS_PID=$!
trap 'kill $GO_PID $RS_PID 2>/dev/null || true' EXIT
for p in $GO_PORT $RS_PORT; do
  for _ in $(seq 1 600); do nc -z 127.0.0.1 $p 2>/dev/null && break; sleep 0.1; done
done
sleep 2

uv run --project e2e python "$SCRIPT" 127.0.0.1:$GO_PORT >"$OUT/go.json" &
A=$!
uv run --project e2e python "$SCRIPT" 127.0.0.1:$RS_PORT >"$OUT/rustify.json"
wait $A

python3 - "$OUT/go.json" "$OUT/rustify.json" <<'EOF'
import json, sys
go, rs = (json.load(open(p)) for p in sys.argv[1:3])
same = 0
print(f"{'step':<60} {'Go server':<40} {'rustify':<40}")
for k in go:
    g, r = json.dumps(go[k]), json.dumps(rs.get(k))
    mark = "same" if g == r else "DIFFERENT"
    same += g == r
    print(f"{k[:59]:<60} {g[:39]:<40} {r[:39]:<40} {mark}")
print(f"\n{same}/{len(go)} steps behave the same")
for k in go:
    if json.dumps(go[k]) != json.dumps(rs.get(k)):
        print(f"\nDIFFERENT: {k}\n  Go server: {json.dumps(go[k])}\n  rustify:   {json.dumps(rs.get(k))}")
sys.exit(0 if same == len(go) else 1)
EOF
