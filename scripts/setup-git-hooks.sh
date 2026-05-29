#!/bin/bash
# Setup git hooks for the project

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
HOOKS_DIR="$PROJECT_ROOT/.git-hooks"
GIT_HOOKS_DIR="$PROJECT_ROOT/.git/hooks"

echo "Setting up git hooks..."

# Create .git-hooks directory if it doesn't exist
if [ ! -d "$HOOKS_DIR" ]; then
    echo "Error: .git-hooks directory not found"
    exit 1
fi

# Configure git to use custom hooks directory
echo "Configuring git to use $HOOKS_DIR..."
cd "$PROJECT_ROOT"
git config core.hooksPath .git-hooks

# Make all hooks executable
echo "Making hooks executable..."
chmod +x "$HOOKS_DIR"/*

echo ""
echo "✅ Git hooks installed successfully!"
echo ""
echo "Installed hooks:"
ls -1 "$HOOKS_DIR"
echo ""
echo "These hooks will:"
echo "  - Prevent modification of existing migration files"
echo "  - Warn about migrations with old timestamps"
echo "  - Block commits when Rust formatting fails (cargo fmt --all -- --check)"
echo ""
echo "To bypass a hook (NOT recommended):"
echo "  git commit --no-verify"
