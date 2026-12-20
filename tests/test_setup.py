"""Tests for the cross-platform installation helper."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("agy_setup", ROOT / "scripts" / "setup.py")
assert SPEC is not None and SPEC.loader is not None
setup = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(setup)


def test_platform_specific_entrypoints(tmp_path: Path) -> None:
    venv = tmp_path / ".venv"
    assert setup.venv_python_path(venv, "win32") == venv / "Scripts" / "python.exe"
    assert setup.venv_python_path(venv, "darwin") == venv / "bin" / "python"
    assert setup.entrypoint_path(venv, "win32") == venv / "Scripts" / "agy-opencode-mcp.exe"
    assert setup.entrypoint_path(venv, "darwin") == venv / "bin" / "agy-opencode-mcp"


def test_mcp_config_preserves_existing_settings_and_is_idempotent(tmp_path: Path) -> None:
    config_path = tmp_path / "mcp_config.json"
    original = {
        "theme": "dark",
        "mcpServers": {"another-server": {"command": "other", "args": ["--safe"]}},
    }
    config_path.write_text(json.dumps(original), encoding="utf-8")
    executable = tmp_path / ".venv" / "bin" / "agy-opencode-mcp"

    setup.install_mcp_config(config_path, executable)
    configured = json.loads(config_path.read_text(encoding="utf-8"))

    assert configured["theme"] == "dark"
    assert configured["mcpServers"]["another-server"] == original["mcpServers"]["another-server"]
    entry = configured["mcpServers"][setup.SERVER_NAME]
    assert entry["command"] == str(executable.resolve())
    assert entry["env"] == setup.DEFAULT_ENV
    assert entry["timeoutSeconds"] == setup.DEFAULT_TIMEOUT_SECONDS
    assert len(list(tmp_path.glob("mcp_config.json.backup-*"))) == 1

    result = setup.install_mcp_config(config_path, executable)
    assert "already current" in result
    assert len(list(tmp_path.glob("mcp_config.json.backup-*"))) == 1


def test_mcp_config_conflict_requires_force_and_retains_backup(tmp_path: Path) -> None:
    config_path = tmp_path / "mcp_config.json"
    original = {"mcpServers": {setup.SERVER_NAME: {"command": "old"}}}
    config_path.write_text(json.dumps(original), encoding="utf-8")
    executable = tmp_path / "new-executable"

    with pytest.raises(setup.SetupError, match="--force"):
        setup.install_mcp_config(config_path, executable)
    assert json.loads(config_path.read_text(encoding="utf-8")) == original

    setup.install_mcp_config(config_path, executable, force=True)
    assert json.loads(config_path.read_text(encoding="utf-8"))["mcpServers"][
        setup.SERVER_NAME
    ]["command"] == str(executable.resolve())
    backups = list(tmp_path.glob("mcp_config.json.backup-*"))
    assert len(backups) == 1
    assert json.loads(backups[0].read_text(encoding="utf-8")) == original


def test_invalid_mcp_config_is_not_modified(tmp_path: Path) -> None:
    config_path = tmp_path / "mcp_config.json"
    config_path.write_text("not json", encoding="utf-8")
    with pytest.raises(setup.SetupError, match="valid JSON"):
        setup.install_mcp_config(config_path, tmp_path / "server")
    assert config_path.read_text(encoding="utf-8") == "not json"


def test_nonexistent_mcp_config_creates_parent_dirs_and_file(tmp_path: Path) -> None:
    config_path = tmp_path / ".gemini" / "config" / "mcp_config.json"
    executable = tmp_path / ".venv" / "bin" / "agy-opencode-mcp"

    result = setup.install_mcp_config(config_path, executable)
    assert "Registered MCP server" in result
    assert config_path.is_file()
    configured = json.loads(config_path.read_text(encoding="utf-8"))
    assert configured["mcpServers"][setup.SERVER_NAME]["command"] == str(executable.resolve())
    assert not list(config_path.parent.glob("mcp_config.json.backup-*"))


@pytest.mark.parametrize("initial_content", ["", "   \n\t\n"])
def test_empty_mcp_config_is_populated_and_idempotent(
    tmp_path: Path, initial_content: str
) -> None:
    config_path = tmp_path / ".gemini" / "config" / "mcp_config.json"
    config_path.parent.mkdir(parents=True)
    config_path.write_text(initial_content, encoding="utf-8")
    executable = tmp_path / ".venv" / "bin" / "agy-opencode-mcp"

    dry_result = setup.install_mcp_config(config_path, executable, dry_run=True)
    assert "Would add MCP registration" in dry_result
    assert config_path.read_text(encoding="utf-8") == initial_content

    result = setup.install_mcp_config(config_path, executable)
    assert "Registered MCP server" in result
    configured = json.loads(config_path.read_text(encoding="utf-8"))
    assert configured["mcpServers"][setup.SERVER_NAME]["command"] == str(executable.resolve())
    assert len(list(config_path.parent.glob("mcp_config.json.backup-*"))) == 1

    second_result = setup.install_mcp_config(config_path, executable)
    assert "already current" in second_result


def test_plugin_install_is_idempotent_and_backs_up_replacement(tmp_path: Path) -> None:
    destination = tmp_path / "plugin"
    setup.install_plugin(setup.PLUGIN_SOURCE, destination)
    installed_manifest = destination / "plugin.json"
    original = installed_manifest.read_bytes()
    assert installed_manifest.is_file()
    assert (destination / "rules" / "AGENTS.md").is_file()
    assert (destination / "skills" / "opencode-delegator-off" / "SKILL.md").is_file()
    assert (destination / "agents" / "opencode-worker.md").is_file()
    assert not (destination / "skills" / setup.PLUGIN_NAME).exists()

    result = setup.install_plugin(setup.PLUGIN_SOURCE, destination)
    assert "already current" in result
    assert not list(tmp_path.glob("plugin.backup-*"))

    installed_manifest.write_text("locally changed", encoding="utf-8")
    with pytest.raises(setup.SetupError, match="--force"):
        setup.install_plugin(setup.PLUGIN_SOURCE, destination)

    setup.install_plugin(setup.PLUGIN_SOURCE, destination, force=True)
    assert installed_manifest.read_bytes() == original
    backups = list(tmp_path.glob("plugin.backup-*"))
    assert len(backups) == 1
    assert (backups[0] / "plugin.json").read_text(encoding="utf-8") == "locally changed"


def test_skill_install_is_idempotent_and_backs_up_replacement(tmp_path: Path) -> None:
    destination = tmp_path / "skills" / setup.PLUGIN_NAME
    setup.install_skill(setup.SKILL_SOURCE, destination)
    installed_skill = destination / "SKILL.md"
    original = installed_skill.read_bytes()
    assert installed_skill.is_file()
    assert "opencode_server_control" in installed_skill.read_text(encoding="utf-8")

    result = setup.install_skill(setup.SKILL_SOURCE, destination)
    assert "already current" in result
    assert not list(destination.parent.glob(f"{setup.PLUGIN_NAME}.backup-*"))

    installed_skill.write_text("locally changed", encoding="utf-8")
    with pytest.raises(setup.SetupError, match="--force"):
        setup.install_skill(setup.SKILL_SOURCE, destination)

    setup.install_skill(setup.SKILL_SOURCE, destination, force=True)
    assert installed_skill.read_bytes() == original
    backups = list(destination.parent.glob(f"{setup.PLUGIN_NAME}.backup-*"))
    assert len(backups) == 1
    assert (backups[0] / "SKILL.md").read_text(encoding="utf-8") == "locally changed"


def test_dry_run_writes_neither_config_nor_plugin(tmp_path: Path) -> None:
    config_path = tmp_path / "nested" / "mcp_config.json"
    plugin_dir = tmp_path / "plugins" / setup.PLUGIN_NAME
    skill_dir = tmp_path / "skills" / setup.PLUGIN_NAME
    setup.install_mcp_config(config_path, tmp_path / "server", dry_run=True)
    setup.install_plugin(setup.PLUGIN_SOURCE, plugin_dir, dry_run=True)
    setup.install_skill(setup.SKILL_SOURCE, skill_dir, dry_run=True)
    assert not config_path.exists()
    assert not config_path.parent.exists()
    assert not plugin_dir.exists()
    assert not plugin_dir.parent.exists()
    assert not skill_dir.exists()
    assert not skill_dir.parent.exists()


def test_target_gitignore_update_is_scoped_and_idempotent(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", str(repo)], check=True, capture_output=True)
    ignore_path = repo / ".gitignore"
    ignore_path.write_text("# Existing\n", encoding="utf-8")

    setup.update_target_gitignore(repo)
    content = ignore_path.read_text(encoding="utf-8")
    assert content.startswith("# Existing\n")
    # v0.4.0: setup no longer adds the legacy static `.opencode-serve.pid` entry.
    assert ".opencode-serve.pid" not in setup.IGNORE_ENTRIES
    assert ".opencode-serve.pid" not in content.splitlines()
    for entry in setup.IGNORE_ENTRIES:
        assert content.splitlines().count(entry) == 1

    result = setup.update_target_gitignore(repo)
    assert "already current" in result
    assert ignore_path.read_text(encoding="utf-8") == content


def test_target_gitignore_dry_run_and_non_repository(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", str(repo)], check=True, capture_output=True)
    setup.update_target_gitignore(repo, dry_run=True)
    assert not (repo / ".gitignore").exists()

    ordinary_directory = tmp_path / "ordinary"
    ordinary_directory.mkdir()
    with pytest.raises(setup.SetupError, match="Invalid target repository"):
        setup.update_target_gitignore(ordinary_directory, dry_run=True)


def test_main_dry_run_uses_no_filesystem_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(setup, "ensure_git", lambda **kwargs: None)
    monkeypatch.setattr(
        setup,
        "prepare_venv",
        lambda **kwargs: tmp_path / ".venv" / "bin" / "agy-opencode-mcp",
    )
    config_path = tmp_path / "home" / "mcp_config.json"
    plugin_dir = tmp_path / "home" / "plugin"
    skill_dir = tmp_path / "home" / "skill"
    result = setup.main(
        [
            "--dry-run",
            "--config-path",
            str(config_path),
            "--plugin-dir",
            str(plugin_dir),
            "--skill-dir",
            str(skill_dir),
        ]
    )
    assert result == 0
    assert not (tmp_path / "home").exists()


def test_main_defaults_to_gemini_config_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_home = tmp_path / "userhome"
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: fake_home))
    monkeypatch.setattr(setup, "ensure_git", lambda **kwargs: None)
    monkeypatch.setattr(
        setup,
        "prepare_venv",
        lambda **kwargs: tmp_path / ".venv" / "bin" / "agy-opencode-mcp",
    )
    recorded: dict[str, Path] = {}

    def fake_install_mcp_config(
        config_path: Path,
        executable: Path,
        *,
        timeout_seconds: int = setup.DEFAULT_TIMEOUT_SECONDS,
        force: bool = False,
        dry_run: bool = False,
    ) -> str:
        recorded["config_path"] = config_path
        recorded["timeout_seconds"] = timeout_seconds  # type: ignore[assignment]
        return "dry-run"

    def fake_install_plugin(
        source: Path, destination: Path, *, force: bool = False, dry_run: bool = False
    ) -> str:
        recorded["plugin_dir"] = destination
        return "dry-run"

    def fake_install_skill(
        source: Path, destination: Path, *, force: bool = False, dry_run: bool = False
    ) -> str:
        recorded["skill_dir"] = destination
        return "dry-run"

    monkeypatch.setattr(setup, "install_mcp_config", fake_install_mcp_config)
    monkeypatch.setattr(setup, "install_plugin", fake_install_plugin)
    monkeypatch.setattr(setup, "install_skill", fake_install_skill)

    result = setup.main(["--dry-run"])
    assert result == 0
    assert recorded["config_path"] == fake_home / ".gemini" / "config" / "mcp_config.json"
    assert recorded["timeout_seconds"] == 3600
    assert recorded["plugin_dir"] == fake_home / ".gemini" / "config" / "plugins" / setup.PLUGIN_NAME
    assert recorded["skill_dir"] == fake_home / ".gemini" / "config" / "skills" / setup.PLUGIN_NAME


def test_incompatible_venv_requires_explicit_recreate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(setup, "REPO_ROOT", tmp_path)
    venv = tmp_path / ".venv"
    venv.mkdir()
    with pytest.raises(setup.SetupError, match="--recreate-venv"):
        setup.prepare_venv(dev=False, recreate=False, dry_run=True)
    setup.prepare_venv(dev=False, recreate=True, dry_run=True)
    assert venv.exists(), "dry-run must not remove the existing environment"


def test_plugin_install_retries_transient_permission_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "plugins" / setup.PLUGIN_NAME
    original_rename = Path.rename
    attempts = 0

    def flaky_rename(self: Path, target: Path) -> Path:
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            raise PermissionError(5, "Access is denied")
        return original_rename(self, target)

    monkeypatch.setattr(setup.time, "sleep", lambda _: None)
    monkeypatch.setattr(Path, "rename", flaky_rename)

    result = setup.install_plugin(setup.PLUGIN_SOURCE, destination)
    assert "Installed companion plugin" in result
    assert attempts == 3
    assert (destination / "plugin.json").is_file()
    assert not list(destination.parent.glob(".opencode-delegation-*"))


def test_plugin_install_falls_back_to_copy_on_persistent_staging_rename_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "plugins" / setup.PLUGIN_NAME
    original_rename = Path.rename

    def blocked_staging_rename(self: Path, target: Path) -> Path:
        if target == destination:
            raise PermissionError(5, "Access is denied")
        return original_rename(self, target)

    monkeypatch.setattr(setup.time, "sleep", lambda _: None)
    monkeypatch.setattr(Path, "rename", blocked_staging_rename)

    result = setup.install_plugin(setup.PLUGIN_SOURCE, destination)
    assert "Installed companion plugin" in result
    assert (destination / "plugin.json").is_file()
    assert (destination / "rules" / "AGENTS.md").is_file()
    assert (destination / "skills" / "opencode-delegator-off" / "SKILL.md").is_file()
    assert not list(destination.parent.glob(".opencode-delegation-*"))


def test_plugin_install_reports_backup_lock_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "plugins" / setup.PLUGIN_NAME
    setup.install_plugin(setup.PLUGIN_SOURCE, destination)
    (destination / "plugin.json").write_text("locally changed", encoding="utf-8")

    def blocked_backup_rename(self: Path, target: Path) -> Path:
        raise PermissionError(5, "Access is denied")

    monkeypatch.setattr(setup.time, "sleep", lambda _: None)
    monkeypatch.setattr(Path, "rename", blocked_backup_rename)

    with pytest.raises(setup.SetupError, match="Could not back up existing plugin directory"):
        setup.install_plugin(setup.PLUGIN_SOURCE, destination, force=True)
    assert (destination / "plugin.json").read_text(encoding="utf-8") == "locally changed"


def test_timeout_seconds_cli_default_custom_and_no_timeout(tmp_path: Path) -> None:
    assert setup.DEFAULT_TIMEOUT_SECONDS == 3600
    parser = setup.build_parser()
    assert parser.parse_args([]).timeout_seconds == 3600
    assert parser.parse_args(["--timeout-seconds", "-1"]).timeout_seconds == -1
    assert parser.parse_args(["--timeout-seconds=-1"]).timeout_seconds == -1
    assert parser.parse_args(["--timeout-seconds", "1200"]).timeout_seconds == 1200

    for bad in ("0", "-2", "abc"):
        with pytest.raises(SystemExit):
            parser.parse_args(["--timeout-seconds", bad])

    config_path = tmp_path / "mcp_config.json"
    executable = tmp_path / ".venv" / "bin" / "agy-opencode-mcp"

    setup.install_mcp_config(config_path, executable, timeout_seconds=1200)
    assert json.loads(config_path.read_text(encoding="utf-8"))["mcpServers"][setup.SERVER_NAME][
        "timeoutSeconds"
    ] == 1200

    setup.install_mcp_config(config_path, executable, timeout_seconds=-1, force=True)
    assert json.loads(config_path.read_text(encoding="utf-8"))["mcpServers"][setup.SERVER_NAME][
        "timeoutSeconds"
    ] == -1

    with pytest.raises(setup.SetupError, match="timeout-seconds"):
        setup.install_mcp_config(config_path, executable, timeout_seconds=0, force=True)

