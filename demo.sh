#!/usr/bin/env bash
# Runs the full quorum verification: unit tests, then the scripted demo.
set -euo pipefail
cd "$(dirname "$0")"
echo "=== tests ==="
node --test tests/raft.test.mjs
echo ""
echo "=== demo ==="
node bin/demo.mjs
