# Developer tasks. `just` lists them.

default:
    @just --list

# Use the repository's git hooks (.githooks/); run once per clone, covers every worktree
setup:
    ./scripts/install-hooks.sh

# Format Rust, Python and Go the way CI checks them
fmt:
    cargo fmt
    uvx ruff format e2e bench scripts
    gofmt -w e2e-go bench

# Run CI's format and lint checks, as the pre-push hook does
check:
    ./.githooks/pre-push
