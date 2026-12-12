#!/usr/bin/env bash
# macOS / Linux launcher for scripts/uninstall.py.
set -euo pipefail

REPO_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

find_python() {
    local candidate
    for candidate in python3 python; do
        if command -v "$candidate" >/dev/null 2>&1 \
            && "$candidate" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)' >/dev/null 2>&1; then
            command -v "$candidate"
            return 0
        fi
    done
    return 1
}

PYTHON="$(find_python || true)"
if [[ -z "$PYTHON" ]]; then
    install_requested=false
    for argument in "$@"; do
        if [[ "$argument" == "--install-prerequisites" ]]; then
            install_requested=true
            break
        fi
    done

    if [[ "$install_requested" == true ]]; then
        if ! command -v brew >/dev/null 2>&1; then
            printf '%s\n' 'error: Python 3.11+ is missing and Homebrew is unavailable. Install Python manually.' >&2
            exit 1
        fi
        brew install python@3.12
        PYTHON="$(brew --prefix python@3.12)/bin/python3.12"
    fi
fi

if [[ -z "$PYTHON" ]] || [[ ! -x "$PYTHON" ]] \
    || ! "$PYTHON" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)' >/dev/null 2>&1; then
    printf '%s\n' 'error: Python 3.11+ is required. Install it and rerun uninstall.' >&2
    exit 1
fi

exec "$PYTHON" "$REPO_ROOT/scripts/uninstall.py" "$@"
