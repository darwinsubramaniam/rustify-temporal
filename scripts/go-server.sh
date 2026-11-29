#!/usr/bin/env bash
# Build the Go Temporal server and write a single-process SQLite config for it, on its own ports
# (frontend 17233) so it can run next to anything already using 7233.
#
#   scripts/go-server.sh OUT_DIR [TEMPORAL_SRC]
# Writes OUT_DIR/temporal-server and OUT_DIR/go-server.yaml (database: OUT_DIR/go/temporal.db).
# PORT_PREFIX (default 1) replaces the leading 1, so parallel runs can use 2xxxx, 3xxxx, ...
# Start it with: OUT_DIR/temporal-server --config-file OUT_DIR/go-server.yaml --allow-no-auth start
#
# GO_DYNAMIC_CONFIG=FILE overrides dynamic config keys: the server then reads OUT_DIR/dynamicconfig.yaml,
# the Go repo's config/dynamicconfig/development-sql.yaml with every top-level key FILE sets replaced
# by FILE's value (scripts/go-dynamic-config.py). Unset, it reads development-sql.yaml unchanged.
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
DYNCFG="$TEMPORAL_SRC/config/dynamicconfig/development-sql.yaml"
if [ -n "${GO_DYNAMIC_CONFIG:-}" ]; then
  python3 "$(dirname "$0")/go-dynamic-config.py" "$DYNCFG" "$GO_DYNAMIC_CONFIG" "$OUT/dynamicconfig.yaml"
  DYNCFG="$OUT/dynamicconfig.yaml"
fi
(cd "$TEMPORAL_SRC" && go build -o "$OUT/temporal-server" ./cmd/server)
PORT_PREFIX="${PORT_PREFIX:-1}" OUT="$OUT" DYNCFG="$DYNCFG" perl -pe '
    s#databaseName: "default"#databaseName: "$ENV{OUT}/go/temporal.db"#;
    s/synchronous: 2/synchronous: 1/;
    s/\b(7233|7234|7235|7239|7243|6933|6934|6935|6939|7936)\b/$ENV{PORT_PREFIX}$1/g;
    s/127\.0\.0\.1:8000/127.0.0.1:$ENV{PORT_PREFIX}8000/;
    s#filepath: "config/dynamicconfig/development-sql.yaml"#filepath: "$ENV{DYNCFG}"#;
  ' "$TEMPORAL_SRC/config/development-sqlite-file.yaml" > "$OUT/go-server.yaml"
