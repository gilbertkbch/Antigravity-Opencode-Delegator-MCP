"""Command-line control for the OpenCode delegation toggle and daemon."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections.abc import Sequence
from typing import Any

from .config import ServerConfig
from .state import (
    cleanup_dead_owner_daemons,
    cleanup_orphan_pid,
    is_opencode_pid_alive,
    list_owner_manifests,
    read_delegator_enabled,
    read_pid_file,
    write_delegator_enabled,
)

PLUGIN_NAME = "opencode-delegation"
ENABLE_MESSAGE = "Opencode delegate has been successfully turned on."
DISABLE_MESSAGE = "Opencode delegate has been successfully turned off."


def _run_agy_plugin(action: str, *, plugin_name: str = PLUGIN_NAME) -> dict[str, Any]:
    """Best-effort `agy plugin <action> opencode-delegation`, graceful when agy is missing."""
    command = ["agy", "plugin", action, plugin_name]
    try:
        completed = subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return {
            "command": command,
            "executed": False,
            "ok": False,
            "returncode": None,
            "detail": str(exc),
        }
    detail = (completed.stderr or completed.stdout or "").strip()
    return {
        "command": command,
        "executed": True,
        "ok": completed.returncode == 0,
        "returncode": completed.returncode,
        "detail": detail,
    }


def status(config: ServerConfig | None = None) -> dict[str, Any]:
    """Return the persisted delegator toggle state, legacy PID metadata, and owner manifests."""
    cfg = config or ServerConfig.from_env()
    state_file = cfg.state_file
    pid_file = cfg.pid_file
    pid = read_pid_file(pid_file)
    manifests = [
        {
            "path": str(path),
            "mcp_pid": manifest.mcp_pid,
            "started_at": manifest.started_at,
            "daemons": [entry.to_dict() for entry in manifest.daemons],
        }
        for path, manifest in list_owner_manifests(cfg.runtime_dir)
    ]
    return {
        "enabled": read_delegator_enabled(state_file),
        "state_file": str(state_file),
        "pid_file": str(pid_file),
        "pid": pid,
        "pid_alive": bool(pid is not None and is_opencode_pid_alive(pid)),
        "runtime_dir": str(cfg.runtime_dir),
        "manifests": manifests,
    }


def set_enabled(enabled: bool, config: ServerConfig | None = None) -> dict[str, Any]:
    """Persist the enabled flag, sync the companion plugin, and clean up daemon PIDs on disable."""
    cfg = config or ServerConfig.from_env()
    state_file = cfg.state_file
    reaped: list[int] = []
    if enabled:
        write_delegator_enabled(state_file, True)
        plugin = _run_agy_plugin("enable")
        message = ENABLE_MESSAGE
    else:
        write_delegator_enabled(state_file, False)
        reaped = cleanup_dead_owner_daemons(cfg.runtime_dir)
        cleanup_orphan_pid(cfg.pid_file)
        plugin = _run_agy_plugin("disable")
        message = DISABLE_MESSAGE
    payload: dict[str, Any] = {
        "enabled": enabled,
        "state_file": str(state_file),
        "message": message,
        "plugin": plugin,
    }
    if not enabled:
        payload["reaped_pids"] = reaped
    return payload


def enable(config: ServerConfig | None = None) -> dict[str, Any]:
    """Enable delegation and persist the global state file."""
    return set_enabled(True, config)


def disable(config: ServerConfig | None = None) -> dict[str, Any]:
    """Disable delegation, stop any recorded daemon PID, and persist the state file."""
    return set_enabled(False, config)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agy-opencode",
        description="Control the AGY OpenCode delegation toggle.",
    )
    parser.add_argument("--json", action="store_true", dest="json_output", default=False)
    subparsers = parser.add_subparsers(dest="command")
    for name, help_text in (
        ("status", "Show delegator state and daemon PID metadata"),
        ("enable", "Turn the OpenCode delegate on"),
        ("disable", "Turn the OpenCode delegate off"),
    ):
        sub = subparsers.add_parser(name, help=help_text)
        sub.add_argument(
            "--json",
            action="store_true",
            dest="json_output",
            default=argparse.SUPPRESS,
        )
    return parser


def _emit(payload: dict[str, Any], *, json_output: bool) -> None:
    if json_output:
        print(json.dumps(payload, indent=2, ensure_ascii=False))
        return
    command = payload.get("command")
    if command in {"enable", "disable"}:
        print(payload["message"])
        plugin = payload.get("plugin")
        if isinstance(plugin, dict) and not plugin.get("ok"):
            detail = plugin.get("detail") or "agy CLI unavailable"
            print(f"[agy-opencode] plugin {command} skipped/failed: {detail}", file=sys.stderr)
        return
    enabled = "on" if payload["enabled"] else "off"
    print(f"Delegator: {enabled}")
    print(f"State file: {payload['state_file']}")
    print(f"PID file: {payload['pid_file']}")
    print(f"PID: {payload['pid'] if payload['pid'] is not None else 'none'}")
    runtime_dir = payload.get("runtime_dir")
    if runtime_dir:
        print(f"Runtime dir: {runtime_dir}")
    manifests = payload.get("manifests") or []
    if not manifests:
        print("Owner manifests: none")
        return
    print(f"Owner manifests: {len(manifests)}")
    for manifest in manifests:
        started_at = manifest.get("started_at") or "unknown"
        print(f"  MCP PID {manifest.get('mcp_pid')} (started {started_at}):")
        daemons = manifest.get("daemons") or []
        if not daemons:
            print("    (no pooled daemons)")
            continue
        for daemon in daemons:
            port = daemon.get("port")
            port_text = port if port is not None else "none"
            print(
                f"    - opencode PID {daemon.get('opencode_pid')} "
                f"port {port_text} root {daemon.get('canonical_root')}"
            )


def main(argv: Sequence[str] | None = None) -> int:
    """Run the `agy-opencode` CLI."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.command == "status":
        payload = status()
        payload["command"] = "status"
    elif args.command == "enable":
        payload = enable()
        payload["command"] = "enable"
    elif args.command == "disable":
        payload = disable()
        payload["command"] = "disable"
    else:
        parser.print_help()
        return 2
    _emit(payload, json_output=bool(args.json_output))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
