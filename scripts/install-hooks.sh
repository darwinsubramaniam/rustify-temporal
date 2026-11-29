#!/usr/bin/env bash
# Use the repository's git hooks in .githooks/ (pre-push runs CI's format and lint checks).
# Run once per clone. core.hooksPath is relative and git config is shared by all worktrees of a
# clone, so every worktree, existing or new, runs the hooks of its own checkout.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
git config core.hooksPath .githooks
echo "git hooks: .githooks (pre-push: rustfmt, ruff format, gofmt, clippy)"
