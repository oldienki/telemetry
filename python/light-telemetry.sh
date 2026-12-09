#!/bin/sh
set -eu

self="$0"
case "$self" in
    */*) ;;
    *)
        resolved=$(command -v -- "$self" 2>/dev/null || true)
        if [ -n "$resolved" ]; then
            self="$resolved"
        fi
        ;;
esac

script_dir=$(CDPATH='' cd -- "$(dirname -- "$self")" && pwd)

if [ -n "${VIRTUAL_ENV:-}" ] && [ -x "$VIRTUAL_ENV/bin/python3" ]; then
    exec "$VIRTUAL_ENV/bin/python3" -m light_telemetry.server "$@"
fi

if [ -x "$script_dir/python3" ] && "$script_dir/python3" -c "import light_telemetry.server" >/dev/null 2>&1; then
    exec "$script_dir/python3" -m light_telemetry.server "$@"
fi

if [ -x "$script_dir/.venv/bin/python3" ]; then
    exec "$script_dir/.venv/bin/python3" -m light_telemetry.server "$@"
fi

if [ -f "$script_dir/pyproject.toml" ] && command -v uv >/dev/null 2>&1; then
    exec uv run --project "$script_dir" python -m light_telemetry.server "$@"
fi

if command -v python3 >/dev/null 2>&1; then
    exec python3 -m light_telemetry.server "$@"
fi

printf 'light-telemetry.sh: python3 interpreter not found\n' >&2
exit 1
