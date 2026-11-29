#!/usr/bin/env bash
# Build the Go Temporal server and write a single-process SQLite config for it, on its own ports
# (frontend 17233) so it can run next to anything already using 7233.
#
#   scripts/go-server.sh OUT_DIR [TEMPORAL_SRC]
# Writes OUT_DIR/temporal-server and OUT_DIR/go-server.yaml (database: OUT_DIR/go/temporal.db).
# PORT_PREFIX (default 1) replaces the leading 1, so parallel runs can use 2xxxx, 3xxxx, ...
# Start it with: OUT_DIR/temporal-server --config-file OUT_DIR/go-server.yaml --allow-no-auth start
set -euo pipefail
OUT="$1"
# Default: ../temporal next to the main checkout (also from a git worktree, whose main checkout is
# the parent of the common .git directory), else ../temporal next to this checkout.
default_src() {
  local here common
  here="$(cd "$(dirname "$0")/.." && pwd)"
  common="$(git -C "$here" rev-parse --path-format=absolute --git-common-dir 2>/dev/null || true)"
  if [ -n "$common" ] && [ -d "$(dirname "$common")/../temporal" ]; then
    (cd "$(dirname "$common")/../temporal" && pwd)
  else
    (cd "$here/../temporal" && pwd)
  fi
}
TEMPORAL_SRC="${2:-$(default_src)}"
mkdir -p "$OUT/go"
(cd "$TEMPORAL_SRC" && go build -o "$OUT/temporal-server" ./cmd/server)
PORT_PREFIX="${PORT_PREFIX:-1}" OUT="$OUT" TEMPORAL_SRC="$TEMPORAL_SRC" perl -pe '
    s#databaseName: "default"#databaseName: "$ENV{OUT}/go/temporal.db"#;
    s/synchronous: 2/synchronous: 1/;
    s/\b(7233|7234|7235|7239|7243|6933|6934|6935|6939|7936)\b/$ENV{PORT_PREFIX}$1/g;
    s/127\.0\.0\.1:8000/127.0.0.1:$ENV{PORT_PREFIX}8000/;
    s#filepath: "config/dynamicconfig/development-sql.yaml"#filepath: "$ENV{TEMPORAL_SRC}/config/dynamicconfig/development-sql.yaml"#;
  ' "$TEMPORAL_SRC/config/development-sqlite-file.yaml" > "$OUT/go-server.yaml"
