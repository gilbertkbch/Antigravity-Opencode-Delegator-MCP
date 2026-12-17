#!/usr/bin/env python3
"""Uninstall and deregister the AGY OpenCode Delegation MCP server.

This script uses only the Python standard library. The uninstall.ps1 and
uninstall.sh launchers locate a compatible Python interpreter before invoking it.
It reverses the changes made by scripts/setup.py: MCP registration, the companion
plugin, optional target .gitignore entries, and the optional virtual environment.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from typing import Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
SERVER_NAME = "agy-opencode-delegation"
PLUGIN_NAME = "opencode-delegation"
IGNORE_ENTRIES = (
    ".opencode-serve.pid",
    ".agents/opencode/",
    ".agents/discovery/",
)
IGNORE_MARKER = "# OpenCode delegation MCP"
VENV_DIR = REPO_ROOT / ".venv"
EGG_INFO_DIR = REPO_ROOT / "src" / "agy_opencode_delegation_mcp.egg-info"


class UninstallError(RuntimeError):
    """An actionable uninstall failure."""


def _platform(system: str | None = None) -> str:
    return (system or sys.platform).lower()


def _backup_path(path: Path) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    candidate = path.with_name(f"{path.name}.backup-{stamp}")
    counter = 1
    while candidate.exists():
        candidate = path.with_name(f"{path.name}.backup-{stamp}-{counter}")
        counter += 1
    return candidate


def _atomic_write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            handle.write(content)
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()


def _remove_tree_with_retry(
    path: Path,
    *,
    delays: tuple[float, ...] = (0.05, 0.1, 0.2, 0.4),
) -> None:
    """Remove a directory tree, retrying transient PermissionError locks."""
    for delay in delays:
        try:
            shutil.rmtree(path)
            return
        except FileNotFoundError:
            return
        except PermissionError:
            time.sleep(delay)
    shutil.rmtree(path)


def uninstall_mcp_config(config_path: Path, *, dry_run: bool = False) -> str:
    """Remove only our MCP server entry, preserving everything else."""
    if not config_path.exists():
        return f"MCP registration is already absent: {config_path}"

    try:
        with config_path.open("r", encoding="utf-8-sig", newline="") as handle:
            raw_text = handle.read()
    except OSError as exc:
        raise UninstallError(f"Cannot read MCP configuration {config_path}: {exc}") from exc

    if not raw_text.strip():
        return f"MCP registration is already absent: {config_path}"

    try:
        loaded = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise UninstallError(
            f"Cannot read valid JSON from {config_path}: {exc}"
        ) from exc

    if not isinstance(loaded, dict):
        raise UninstallError(f"MCP configuration must be a JSON object: {config_path}")

    servers = loaded.get("mcpServers", {})
    if not isinstance(servers, dict):
        raise UninstallError(f"mcpServers must be a JSON object: {config_path}")

    if SERVER_NAME not in servers:
        return f"MCP registration is already absent: {config_path}"

    if dry_run:
        return f"Would remove MCP registration: {config_path}"

    backup = _backup_path(config_path)
    shutil.copy2(config_path, backup)
    print(f"Backed up MCP configuration: {backup}")

    del servers[SERVER_NAME]
    loaded["mcpServers"] = servers
    _atomic_write(config_path, json.dumps(loaded, indent=2, ensure_ascii=False) + "\n")
    return f"Removed MCP registration: {config_path}"


def _remove_managed_dir(destination: Path, label: str, *, dry_run: bool = False) -> str:
    """Remove a managed directory (or symlink) if present."""
    title = label[0].upper() + label[1:]
    if destination.is_symlink():
        if dry_run:
            return f"Would remove {label}: {destination}"
        destination.unlink()
        return f"Removed {label}: {destination}"

    if not destination.exists():
        return f"{title} is already absent: {destination}"

    if not destination.is_dir():
        raise UninstallError(f"{title} destination is not a directory: {destination}")

    if dry_run:
        return f"Would remove {label}: {destination}"

    try:
        _remove_tree_with_retry(destination)
    except OSError as exc:
        raise UninstallError(
            f"Could not remove {label} {destination} "
            f"(close any program using it and retry): {exc}"
        ) from exc
    return f"Removed {label}: {destination}"


def uninstall_plugin(destination: Path, *, dry_run: bool = False) -> str:
    """Remove the companion plugin directory if it is installed."""
    return _remove_managed_dir(destination, "companion plugin", dry_run=dry_run)


def uninstall_skill(destination: Path, *, dry_run: bool = False) -> str:
    """Remove the standalone opencode-delegation skill directory if it is installed."""
    return _remove_managed_dir(destination, "standalone skill", dry_run=dry_run)


def uninstall_state_file(state_file: Path, *, dry_run: bool = False) -> str:
    """Remove the persisted delegator toggle state file if it is present."""
    if state_file.is_dir() and not state_file.is_symlink():
        raise UninstallError(f"Delegator state file path is a directory: {state_file}")
    if not state_file.exists() and not state_file.is_symlink():
        return f"Delegator state file is already absent: {state_file}"
    if dry_run:
        return f"Would remove delegator state file: {state_file}"
    try:
        state_file.unlink()
    except FileNotFoundError:
        return f"Delegator state file is already absent: {state_file}"
    except OSError as exc:
        raise UninstallError(
            f"Could not remove delegator state file {state_file}: {exc}"
        ) from exc
    return f"Removed delegator state file: {state_file}"


def uninstall_mcp_cache(cache_dir: Path, *, dry_run: bool = False) -> str:
    """Remove Antigravity's cached MCP schema directory if present."""
    return _remove_managed_dir(cache_dir, "MCP schema cache", dry_run=dry_run)


def _git_root(target: Path) -> Path:
    if not target.is_dir():
        raise UninstallError(f"Target repository directory does not exist: {target}")
    result = subprocess.run(
        ["git", "-C", str(target), "rev-parse", "--show-toplevel"],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        detail = result.stderr.strip() or "not a Git work tree"
        raise UninstallError(f"Invalid target repository {target}: {detail}")
    return Path(result.stdout.strip()).resolve()


def clean_target_gitignore(target: Path, *, dry_run: bool = False) -> str:
    """Remove only the audit entries setup.py appended to a Git work tree."""
    root = _git_root(target.expanduser().resolve())
    ignore_path = root / ".gitignore"
    if not ignore_path.exists():
        return f"Target .gitignore is already clean: {ignore_path}"

    try:
        with ignore_path.open("r", encoding="utf-8", newline="") as handle:
            content = handle.read()
    except OSError as exc:
        raise UninstallError(f"Cannot read target .gitignore {ignore_path}: {exc}") from exc

    removable = set(IGNORE_ENTRIES) | {IGNORE_MARKER}
    kept: list[str] = []
    removed = False
    for line in content.splitlines(keepends=True):
        if line.rstrip("\r\n").strip() in removable:
            removed = True
            continue
        kept.append(line)

    if not removed:
        return f"Target .gitignore is already clean: {ignore_path}"

    if dry_run:
        return f"Would clean target .gitignore: {ignore_path}"

    _atomic_write(ignore_path, "".join(kept))
    return f"Cleaned target .gitignore: {ignore_path}"


def remove_venv(*, dry_run: bool = False) -> str:
    """Remove the repository .venv and editable-install metadata when requested."""
    targets = (VENV_DIR, EGG_INFO_DIR)
    messages: list[str] = []
    for target in targets:
        if target.is_symlink():
            if dry_run:
                messages.append(f"Would remove: {target}")
            else:
                target.unlink()
                messages.append(f"Removed: {target}")
            continue
        if not target.exists():
            messages.append(f"Already absent: {target}")
            continue
        if dry_run:
            messages.append(f"Would remove: {target}")
            continue
        try:
            if target.is_dir():
                _remove_tree_with_retry(target)
            else:
                target.unlink()
        except OSError as exc:
            raise UninstallError(f"Could not remove {target}: {exc}") from exc
        messages.append(f"Removed: {target}")
    return "\n".join(messages)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="Show changes without writing files")
    parser.add_argument(
        "--remove-venv",
        action="store_true",
        help="Also remove the repository .venv and editable-install metadata",
    )
    parser.add_argument(
        "--target-repo",
        action="append",
        default=[],
        type=Path,
        help="Remove recommended .gitignore entries from this Git work tree; repeatable",
    )
    parser.add_argument("--install-prerequisites", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--config-path", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--plugin-dir", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--skill-dir", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--state-file", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--mcp-cache-dir", type=Path, help=argparse.SUPPRESS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if sys.version_info < (3, 11):
        print("error: Python 3.11 or newer is required.", file=sys.stderr)
        return 1

    config_path = (
        args.config_path
        or Path.home() / ".gemini" / "config" / "mcp_config.json"
    ).expanduser()
    plugin_dir = (
        args.plugin_dir
        or Path.home() / ".gemini" / "config" / "plugins" / PLUGIN_NAME
    ).expanduser()
    skill_dir = (
        args.skill_dir
        or Path.home() / ".gemini" / "config" / "skills" / PLUGIN_NAME
    ).expanduser()
    state_file = (
        args.state_file
        or Path.home() / ".gemini" / "config" / "agy-opencode-state.json"
    ).expanduser()
    mcp_cache_dir = (
        args.mcp_cache_dir
        or Path.home() / ".gemini" / "antigravity" / "mcp" / SERVER_NAME
    ).expanduser()

    try:
        print(uninstall_mcp_config(config_path, dry_run=args.dry_run))
        print(uninstall_plugin(plugin_dir, dry_run=args.dry_run))
        print(uninstall_skill(skill_dir, dry_run=args.dry_run))
        print(uninstall_state_file(state_file, dry_run=args.dry_run))
        print(uninstall_mcp_cache(mcp_cache_dir, dry_run=args.dry_run))
        for target in args.target_repo:
            print(clean_target_gitignore(target, dry_run=args.dry_run))
        if args.remove_venv:
            print(remove_venv(dry_run=args.dry_run))
    except UninstallError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    print(
        "\nDry run complete; no uninstall files were changed."
        if args.dry_run
        else "\nUninstall complete."
    )
    print(f"MCP configuration: {config_path}")
    print(f"Companion plugin: {plugin_dir}")
    print(f"Standalone skill: {skill_dir}")
    print(f"Delegator state file: {state_file}")
    print(f"MCP schema cache: {mcp_cache_dir}")
    if not args.dry_run:
        print(
            "Restart Antigravity to apply removal of the MCP server, "
            "companion plugin, and standalone skill."
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
