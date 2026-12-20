#!/usr/bin/env python3
"""Install and register the AGY OpenCode Delegation MCP server.

This script uses only the Python standard library. The setup.ps1 and setup.sh
launchers locate a compatible Python interpreter before invoking it.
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
PLUGIN_SOURCE = REPO_ROOT / "plugins" / PLUGIN_NAME
SKILL_SOURCE = REPO_ROOT / "skills" / PLUGIN_NAME
DEFAULT_ENV = {
    "OPENCODE_PORT": "0",
    "OPENCODE_AUTO_SERVE": "true",
    "DELEGATION_MAX_OUTPUT_CHARS": "10000",
    "DELEGATION_WALL_CLOCK_S": "1200",
}
DEFAULT_TIMEOUT_SECONDS = 3600
IGNORE_ENTRIES = (
    ".agents/opencode/",
    ".agents/discovery/",
)
IGNORE_MARKER = "# OpenCode delegation MCP"


class SetupError(RuntimeError):
    """An actionable setup failure."""


def _platform(system: str | None = None) -> str:
    return (system or sys.platform).lower()


def venv_python_path(venv: Path, system: str | None = None) -> Path:
    if _platform(system).startswith("win"):
        return venv / "Scripts" / "python.exe"
    return venv / "bin" / "python"


def entrypoint_path(venv: Path, system: str | None = None) -> Path:
    if _platform(system).startswith("win"):
        return venv / "Scripts" / "agy-opencode-mcp.exe"
    return venv / "bin" / "agy-opencode-mcp"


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


def _validate_timeout_seconds(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or (value != -1 and value < 1):
        raise SetupError("--timeout-seconds must be a positive integer (seconds) or -1 for no timeout.")
    return value


def _parse_timeout_seconds(raw: str) -> int:
    try:
        parsed = int(raw.strip())
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "--timeout-seconds must be a positive integer (seconds) or -1 for no timeout"
        ) from exc
    if parsed != -1 and parsed < 1:
        raise argparse.ArgumentTypeError(
            "--timeout-seconds must be a positive integer (seconds) or -1 for no timeout"
        )
    return parsed


def install_mcp_config(
    config_path: Path,
    executable: Path,
    *,
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
    force: bool = False,
    dry_run: bool = False,
) -> str:
    """Merge the MCP server entry without disturbing other configured servers."""
    effective_timeout = _validate_timeout_seconds(timeout_seconds)
    config: dict[str, object] = {}
    if config_path.exists():
        try:
            raw_text = config_path.read_text(encoding="utf-8-sig")
            if raw_text.strip():
                loaded = json.loads(raw_text)
            else:
                loaded = {}
        except (OSError, json.JSONDecodeError) as exc:
            raise SetupError(f"Cannot read valid JSON from {config_path}: {exc}") from exc
        if not isinstance(loaded, dict):
            raise SetupError(f"MCP configuration must be a JSON object: {config_path}")
        config = loaded

    servers = config.get("mcpServers", {})
    if not isinstance(servers, dict):
        raise SetupError(f"mcpServers must be a JSON object: {config_path}")

    entry = {
        "command": str(executable.resolve()),
        "args": [],
        "env": dict(DEFAULT_ENV),
        "timeoutSeconds": effective_timeout,
    }
    existing = servers.get(SERVER_NAME)
    if existing == entry:
        return f"MCP registration is already current: {config_path}"
    if existing is not None and not force:
        raise SetupError(
            f"MCP server {SERVER_NAME!r} already exists in {config_path}. "
            "Use --force to back it up and replace it."
        )

    action = "update" if existing is not None else "add"
    if dry_run:
        return f"Would {action} MCP registration: {config_path}"

    if config_path.exists():
        backup = _backup_path(config_path)
        config_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(config_path, backup)
        print(f"Backed up MCP configuration: {backup}")

    servers[SERVER_NAME] = entry
    config["mcpServers"] = servers
    _atomic_write(config_path, json.dumps(config, indent=2, ensure_ascii=False) + "\n")
    return f"Registered MCP server: {config_path}"


def _rename_with_retry(
    src: Path,
    dst: Path,
    *,
    delays: tuple[float, ...] = (0.05, 0.1, 0.2, 0.4),
) -> None:
    """Rename a path, retrying transient PermissionError locks (e.g. Windows watchers)."""
    for delay in delays:
        try:
            src.rename(dst)
            return
        except PermissionError:
            time.sleep(delay)
    src.rename(dst)


def _tree_files(root: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(root)): path.read_bytes()
        for path in root.rglob("*")
        if path.is_file()
    }


def _install_directory(
    source: Path,
    destination: Path,
    *,
    label: str,
    noun: str,
    required: Sequence[Path],
    force: bool = False,
    dry_run: bool = False,
) -> str:
    """Install a directory tree through a staging directory and retain any backup."""
    title = label[0].upper() + label[1:]
    missing = [str(path) for path in required if not path.is_file()]
    if missing:
        raise SetupError(f"{title} is incomplete; missing: {', '.join(missing)}")

    if destination.is_symlink():
        raise SetupError(f"Refusing to replace a symlinked {noun} directory: {destination}")
    if destination.exists():
        if not destination.is_dir():
            raise SetupError(f"{title} destination is not a directory: {destination}")
        if _tree_files(source) == _tree_files(destination):
            return f"{title} is already current: {destination}"
        if not force:
            raise SetupError(
                f"{title} already exists with different content: {destination}. "
                "Use --force to back it up and replace it."
            )

    if dry_run:
        return f"Would install {label}: {destination}"

    destination.parent.mkdir(parents=True, exist_ok=True)
    staging_parent = Path(
        tempfile.mkdtemp(prefix=f".{PLUGIN_NAME}-", dir=str(destination.parent))
    )
    staging = staging_parent / destination.name
    backup: Path | None = None
    try:
        shutil.copytree(source, staging)
        if destination.exists():
            backup = _backup_path(destination)
            try:
                _rename_with_retry(destination, backup)
            except PermissionError as exc:
                raise SetupError(
                    f"Could not back up existing {noun} directory {destination} "
                    f"(access denied; close any program using it and retry): {exc}"
                ) from exc
        try:
            _rename_with_retry(staging, destination)
        except PermissionError:
            try:
                shutil.copytree(staging, destination)
            except Exception:
                shutil.rmtree(destination, ignore_errors=True)
                raise
    except Exception:
        if backup is not None and backup.exists() and not destination.exists():
            _rename_with_retry(backup, destination)
        raise
    finally:
        shutil.rmtree(staging_parent, ignore_errors=True)

    if backup is not None:
        print(f"Backed up {label}: {backup}")
    return f"Installed {label}: {destination}"


def install_plugin(
    source: Path,
    destination: Path,
    *,
    force: bool = False,
    dry_run: bool = False,
) -> str:
    """Install the companion plugin through a staging directory and retain any backup."""
    return _install_directory(
        source,
        destination,
        label="companion plugin",
        noun="plugin",
        required=(
            source / "plugin.json",
            source / "rules" / "AGENTS.md",
            source / "skills" / "opencode-delegator-off" / "SKILL.md",
            source / "agents" / "opencode-worker.md",
        ),
        force=force,
        dry_run=dry_run,
    )


def install_skill(
    source: Path,
    destination: Path,
    *,
    force: bool = False,
    dry_run: bool = False,
) -> str:
    """Install the standalone opencode-delegation skill through a staging directory."""
    return _install_directory(
        source,
        destination,
        label="standalone skill",
        noun="skill",
        required=(source / "SKILL.md",),
        force=force,
        dry_run=dry_run,
    )


def _git_root(target: Path) -> Path:
    if not target.is_dir():
        raise SetupError(f"Target repository directory does not exist: {target}")
    result = subprocess.run(
        ["git", "-C", str(target), "rev-parse", "--show-toplevel"],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        detail = result.stderr.strip() or "not a Git work tree"
        raise SetupError(f"Invalid target repository {target}: {detail}")
    return Path(result.stdout.strip()).resolve()


def update_target_gitignore(target: Path, *, dry_run: bool = False) -> str:
    """Append missing audit entries to an explicitly selected Git work tree."""
    root = _git_root(target.expanduser().resolve())
    ignore_path = root / ".gitignore"
    content = ignore_path.read_text(encoding="utf-8") if ignore_path.exists() else ""
    lines = {line.strip() for line in content.splitlines()}
    missing = [entry for entry in IGNORE_ENTRIES if entry not in lines]
    if not missing:
        return f"Target .gitignore is already current: {ignore_path}"
    if dry_run:
        return f"Would update target .gitignore: {ignore_path}"

    newline = "\r\n" if "\r\n" in content else "\n"
    updated = content
    if updated and not updated.endswith(("\n", "\r")):
        updated += newline
    if IGNORE_MARKER not in lines:
        updated += IGNORE_MARKER + newline
    updated += newline.join(missing) + newline
    _atomic_write(ignore_path, updated)
    return f"Updated target .gitignore: {ignore_path}"


def _run(command: Sequence[str]) -> None:
    try:
        subprocess.run(list(command), check=True)
    except (OSError, subprocess.CalledProcessError) as exc:
        raise SetupError(f"Command failed: {' '.join(command)}: {exc}") from exc


def ensure_git(*, install_prerequisites: bool, dry_run: bool) -> None:
    if shutil.which("git"):
        return

    if not install_prerequisites:
        raise SetupError(
            "Git is not available on PATH. Install Git, or rerun the platform "
            "launcher with --install-prerequisites."
        )

    if _platform().startswith("win"):
        if not shutil.which("winget"):
            raise SetupError("Git is missing and winget is unavailable. Install Git manually.")
        command = [
            "winget", "install", "--exact", "--id", "Git.Git", "--silent",
            "--accept-package-agreements", "--accept-source-agreements",
        ]
    elif sys.platform == "darwin":
        if not shutil.which("brew"):
            raise SetupError("Git is missing and Homebrew is unavailable. Install Git manually.")
        command = ["brew", "install", "git"]
    else:
        raise SetupError("Automatic Git installation is supported only on Windows and macOS.")

    if dry_run:
        print(f"Would install Git: {' '.join(command)}")
        return
    _run(command)
    if not shutil.which("git"):
        raise SetupError("Git was installed but is not on PATH. Restart the terminal and rerun setup.")


def _venv_is_compatible(python: Path) -> bool:
    if not python.is_file():
        return False
    result = subprocess.run(
        [str(python), "-c", "import sys; print(sys.version_info >= (3, 11))"],
        check=False,
        capture_output=True,
        text=True,
    )
    return result.returncode == 0 and result.stdout.strip() == "True"


def prepare_venv(
    *,
    dev: bool,
    recreate: bool,
    dry_run: bool,
) -> Path:
    venv = REPO_ROOT / ".venv"
    python = venv_python_path(venv)
    executable = entrypoint_path(venv)

    if venv.exists() and not venv.is_dir():
        raise SetupError(f"Virtual environment path is not a directory: {venv}")
    if venv.exists() and recreate:
        if dry_run:
            print(f"Would recreate virtual environment: {venv}")
        else:
            shutil.rmtree(venv)
    elif venv.exists() and not _venv_is_compatible(python):
        raise SetupError(
            f"Existing virtual environment is missing or uses Python < 3.11: {venv}. "
            "Use --recreate-venv to replace it."
        )

    if dry_run:
        print(f"Would create or reuse virtual environment: {venv}")
        print(f"Would install {REPO_ROOT} in editable mode (dev={dev})")
        return executable

    if not python.exists():
        _run([sys.executable, "-m", "venv", str(venv)])
    requirement = f"{REPO_ROOT}[dev]" if dev else str(REPO_ROOT)
    _run([str(python), "-m", "pip", "install", "-e", requirement])
    _run([str(python), "-c", "import agy_opencode_mcp"])
    if not executable.is_file():
        raise SetupError(f"Package installation did not create the expected entrypoint: {executable}")
    print(f"Installed package and virtual environment: {venv}")
    return executable


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dev", action="store_true", help="Install development dependencies")
    parser.add_argument(
        "--target-repo",
        action="append",
        default=[],
        type=Path,
        help="Add recommended .gitignore entries to this Git work tree; repeatable",
    )
    parser.add_argument("--dry-run", action="store_true", help="Show changes without writing files")
    parser.add_argument(
        "--force", action="store_true", help="Back up and replace an existing server/plugin installation"
    )
    parser.add_argument(
        "--install-prerequisites",
        action="store_true",
        help="Allow installation of missing Git; launchers also handle missing Python",
    )
    parser.add_argument(
        "--recreate-venv",
        action="store_true",
        help="Explicitly replace the repository .venv",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=_parse_timeout_seconds,
        default=DEFAULT_TIMEOUT_SECONDS,
        help=(
            "Antigravity MCP tool-call timeoutSeconds in mcp_config.json "
            f"('-1' for no timeout; default: {DEFAULT_TIMEOUT_SECONDS})"
        ),
    )
    parser.add_argument("--config-path", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--plugin-dir", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--skill-dir", type=Path, help=argparse.SUPPRESS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if sys.version_info < (3, 11):
        print("error: Python 3.11 or newer is required.", file=sys.stderr)
        return 1

    try:
        ensure_git(
            install_prerequisites=args.install_prerequisites,
            dry_run=args.dry_run,
        )
        executable = prepare_venv(
            dev=args.dev,
            recreate=args.recreate_venv,
            dry_run=args.dry_run,
        )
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
        print(
            install_mcp_config(
                config_path,
                executable,
                timeout_seconds=args.timeout_seconds,
                force=args.force,
                dry_run=args.dry_run,
            )
        )
        print(
            install_plugin(
                PLUGIN_SOURCE,
                plugin_dir,
                force=args.force,
                dry_run=args.dry_run,
            )
        )
        print(
            install_skill(
                SKILL_SOURCE,
                skill_dir,
                force=args.force,
                dry_run=args.dry_run,
            )
        )
        for target in args.target_repo:
            print(update_target_gitignore(target, dry_run=args.dry_run))
    except SetupError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    print("\nDry run complete; no setup files were changed." if args.dry_run else "\nSetup complete.")
    print(f"MCP entrypoint: {executable}")
    print(f"MCP configuration: {config_path}")
    print(f"MCP timeoutSeconds: {args.timeout_seconds}")
    print(f"Companion plugin: {plugin_dir}")
    print(f"Standalone skill: {skill_dir}")
    if not args.dry_run:
        print("Restart Antigravity to load the MCP server, companion plugin, and standalone skill.")
    print("OpenCode CLI installation and provider authentication remain a separate prerequisite.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
