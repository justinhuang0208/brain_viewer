#!/bin/bash
# Run from a new checkout. The only argument is a stopped, trusted v0.2 checkout.
set -euo pipefail
umask 077
fail() { printf '%s\n' "$1" >&2; exit 1; }
[[ $# == 1 ]] || fail 'Usage: bash scripts/upgrade_local.sh /path/to/old/brain_viewer'
old="$(cd "$1" && pwd -P)"
cd "$(dirname "$0")/.."
[[ -f "$old/brain_cli.py" && -f "$old/brain_mcp.py" && "$old" != "$(pwd -P)" ]] ||
  fail 'Select a separate old checkout with both launchers.'
[[ -d "$old/datasets" || -d "$old/operators" || -d "$old/.brain_cli" || -f "$old/credentials.json" ]] ||
  fail 'No legacy data found. Check the source folder before continuing.'
[[ -z "${BRAIN_VIEWER_HOME:-}" && -z "${BRAIN_ALPHA_REGISTRY_PATH:-}" && -z "${BRAIN_MCP_WORKSPACE:-}" ]] ||
  fail 'Custom storage is configured. Review Local storage and upgrades in README before migrating.'
export BRAIN_VIEWER_HOME="$HOME/.brain-viewer"
[[ ! -L "$BRAIN_VIEWER_HOME" ]] || fail 'Choose a data home without a symlink.'
[[ ! -e .venv && ! -L .venv ]] || fail 'Use a fresh checkout. An existing .venv will not be replaced.'
unset PYTHONPATH PYTHONHOME
if command -v uv >/dev/null; then
  uv venv --python 3.12 .venv
  uv pip install --python .venv/bin/python .
else
  python3 -c 'import sys; sys.exit(sys.version_info < (3, 11))' ||
    fail 'Install uv or Python 3.11+ before continuing.'
  python3 -m venv .venv
  .venv/bin/python -m pip install .
fi
.venv/bin/brain-viewer migrate --backup --from "$old"
.venv/bin/brain-viewer simulate validate-params --code 'rank(volume)' --json |
  .venv/bin/python -c 'import sys,json; sys.exit(0 if json.load(sys.stdin)["data"]["valid"] else 1)'
printf 'PASS | Offline validation complete. No workers started.\nMCP command: %s/.venv/bin/brain-viewer-mcp\n' "$(pwd -P)"
