"""Tests for the cross-platform uninstall helper."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("agy_uninstall", ROOT / "scripts" / "uninstall.py")
assert SPEC is not None and SPEC.loader is not None
uninstall = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(uninstall)


def _write_config(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_uninstall_mcp_config_removes_entry_and_preserves_everything_else(tmp_path: Path) -> None:
    config_path = tmp_path / "mcp_config.json"
    original = {
        "theme": "dark",
        "mcpServers": {
            "another-server": {"command": "other", "args": ["--safe"]},
            uninstall.SERVER_NAME: {"command": "server", "args": [], "env": {"A": "1"}},
        },
    }
    _write_config(config_path, original)

    result = uninstall.uninstall_mcp_config(config_path)
    configured = json.loads(config_path.read_text(encoding="utf-8"))

    assert "Removed MCP registration" in result
    assert configured["theme"] == "dark"
    assert configured["mcpServers"]["another-server"] == original["mcpServers"]["another-server"]
    assert uninstall.SERVER_NAME not in configured["mcpServers"]

    backups = list(tmp_path.glob("mcp_config.json.backup-*"))
    assert len(backups) == 1
    assert json.loads(backups[0].read_text(encoding="utf-8")) == original


def test_uninstall_mcp_config_reverts_timeout_seconds_and_preserves_other_servers(
    tmp_path: Path,
) -> None:
    config_path = tmp_path / "mcp_config.json"
    original = {
        "mcpServers": {
            "another-server": {"command": "other", "args": [], "timeoutSeconds": 600},
            uninstall.SERVER_NAME: {
                "command": "server",
                "args": [],
                "env": {"DELEGATION_WALL_CLOCK_S": "900"},
                "timeoutSeconds": -1,
            },
        },
    }
    _write_config(config_path, original)

    result = uninstall.uninstall_mcp_config(config_path)
    configured = json.loads(config_path.read_text(encoding="utf-8"))

    assert "Removed MCP registration" in result
    assert uninstall.SERVER_NAME not in configured["mcpServers"]
    assert configured["mcpServers"]["another-server"]["timeoutSeconds"] == 600


@pytest.mark.parametrize("timeout_seconds", [3600, -1, 1800])
def test_uninstall_reverts_setup_installed_timeout_seconds(
    tmp_path: Path, timeout_seconds: int
) -> None:
    setup_spec = importlib.util.spec_from_file_location("agy_setup_rt", ROOT / "scripts" / "setup.py")
    assert setup_spec is not None and setup_spec.loader is not None
    setup_mod = importlib.util.module_from_spec(setup_spec)
    setup_spec.loader.exec_module(setup_mod)

    config_path = tmp_path / "mcp_config.json"
    _write_config(
        config_path,
        {"mcpServers": {"other-server": {"command": "other", "args": [], "timeoutSeconds": 600}}},
    )
    executable = tmp_path / ".venv" / "bin" / "agy-opencode-mcp"

    setup_mod.install_mcp_config(config_path, executable, timeout_seconds=timeout_seconds)
    installed = json.loads(config_path.read_text(encoding="utf-8"))
    assert installed["mcpServers"][uninstall.SERVER_NAME]["timeoutSeconds"] == timeout_seconds

    uninstall.uninstall_mcp_config(config_path)
    reverted = json.loads(config_path.read_text(encoding="utf-8"))
    assert uninstall.SERVER_NAME not in reverted["mcpServers"]
    assert reverted["mcpServers"]["other-server"] == {
        "command": "other",
        "args": [],
        "timeoutSeconds": 600,
    }


def test_uninstall_mcp_config_is_idempotent_after_removal(tmp_path: Path) -> None:
    config_path = tmp_path / "mcp_config.json"
    _write_config(config_path, {"mcpServers": {uninstall.SERVER_NAME: {"command": "x"}}})

    uninstall.uninstall_mcp_config(config_path)
    result = uninstall.uninstall_mcp_config(config_path)

    assert "already absent" in result
    assert len(list(tmp_path.glob("mcp_config.json.backup-*"))) == 1


def test_uninstall_mcp_config_absent_creates_nothing(tmp_path: Path) -> None:
    config_path = tmp_path / "nested" / "mcp_config.json"

    result = uninstall.uninstall_mcp_config(config_path)

    assert "already absent" in result
    assert not config_path.exists()
    assert not config_path.parent.exists()


@pytest.mark.parametrize("initial_content", ["", "   \n\t\n"])
def test_uninstall_mcp_config_empty_is_idempotent(tmp_path: Path, initial_content: str) -> None:
    config_path = tmp_path / "mcp_config.json"
    config_path.write_text(initial_content, encoding="utf-8")

    result = uninstall.uninstall_mcp_config(config_path)

    assert "already absent" in result
    assert config_path.read_text(encoding="utf-8") == initial_content
    assert not list(tmp_path.glob("mcp_config.json.backup-*"))


def test_uninstall_mcp_config_missing_entry_leaves_file_untouched(tmp_path: Path) -> None:
    config_path = tmp_path / "mcp_config.json"
    original = {"theme": "dark", "mcpServers": {"other": {"command": "x"}}}
    _write_config(config_path, original)
    before = config_path.read_bytes()

    result = uninstall.uninstall_mcp_config(config_path)

    assert "already absent" in result
    assert config_path.read_bytes() == before
    assert not list(tmp_path.glob("mcp_config.json.backup-*"))


@pytest.mark.parametrize("bad_content", ["not json", "{\"mcpServers\": "])
def test_uninstall_mcp_config_invalid_json_is_not_modified(
    tmp_path: Path, bad_content: str
) -> None:
    config_path = tmp_path / "mcp_config.json"
    config_path.write_text(bad_content, encoding="utf-8")

    with pytest.raises(uninstall.UninstallError, match="valid JSON"):
        uninstall.uninstall_mcp_config(config_path)

    assert config_path.read_text(encoding="utf-8") == bad_content
    assert not list(tmp_path.glob("mcp_config.json.backup-*"))


@pytest.mark.parametrize("bad_payload", [[], ["server"], "text", 42])
def test_uninstall_mcp_config_non_object_json_is_not_modified(
    tmp_path: Path, bad_payload: object
) -> None:
    config_path = tmp_path / "mcp_config.json"
    _write_config(config_path, bad_payload)
    before = config_path.read_bytes()

    with pytest.raises(uninstall.UninstallError, match="must be a JSON object"):
        uninstall.uninstall_mcp_config(config_path)

    assert config_path.read_bytes() == before
    assert not list(tmp_path.glob("mcp_config.json.backup-*"))


def test_uninstall_mcp_config_non_object_servers_raises(tmp_path: Path) -> None:
    config_path = tmp_path / "mcp_config.json"
    _write_config(config_path, {"mcpServers": ["not", "a", "mapping"]})
    before = config_path.read_bytes()

    with pytest.raises(uninstall.UninstallError, match="mcpServers must be a JSON object"):
        uninstall.uninstall_mcp_config(config_path)

    assert config_path.read_bytes() == before


def test_uninstall_mcp_config_dry_run_performs_no_writes(tmp_path: Path) -> None:
    config_path = tmp_path / "mcp_config.json"
    _write_config(config_path, {"mcpServers": {uninstall.SERVER_NAME: {"command": "x"}}})
    before = config_path.read_bytes()

    result = uninstall.uninstall_mcp_config(config_path, dry_run=True)

    assert "Would remove MCP registration" in result
    assert config_path.read_bytes() == before
    assert not list(tmp_path.glob("mcp_config.json.backup-*"))


def test_uninstall_plugin_removes_directory_and_is_idempotent(tmp_path: Path) -> None:
    destination = tmp_path / "plugins" / uninstall.PLUGIN_NAME
    destination.mkdir(parents=True)
    (destination / "plugin.json").write_text("{}", encoding="utf-8")
    (destination / "skills").mkdir()
    (destination / "agents").mkdir()
    (destination / "agents" / "opencode-worker.md").write_text("# worker", encoding="utf-8")

    result = uninstall.uninstall_plugin(destination)
    assert "Removed companion plugin" in result
    assert not destination.exists()

    second = uninstall.uninstall_plugin(destination)
    assert "already absent" in second


def test_uninstall_plugin_dry_run_leaves_directory(tmp_path: Path) -> None:
    destination = tmp_path / "plugins" / uninstall.PLUGIN_NAME
    destination.mkdir(parents=True)
    (destination / "plugin.json").write_text("{}", encoding="utf-8")

    result = uninstall.uninstall_plugin(destination, dry_run=True)

    assert "Would remove companion plugin" in result
    assert (destination / "plugin.json").is_file()


def test_uninstall_plugin_rejects_non_directory(tmp_path: Path) -> None:
    destination = tmp_path / "plugin"
    destination.write_text("file", encoding="utf-8")

    with pytest.raises(uninstall.UninstallError, match="not a directory"):
        uninstall.uninstall_plugin(destination)

    assert destination.is_file()


def test_uninstall_skill_removes_directory_and_is_idempotent(tmp_path: Path) -> None:
    destination = tmp_path / "skills" / uninstall.PLUGIN_NAME
    destination.mkdir(parents=True)
    (destination / "SKILL.md").write_text("# skill", encoding="utf-8")

    result = uninstall.uninstall_skill(destination)
    assert "Removed standalone skill" in result
    assert not destination.exists()

    second = uninstall.uninstall_skill(destination)
    assert "already absent" in second


def test_uninstall_skill_dry_run_leaves_directory(tmp_path: Path) -> None:
    destination = tmp_path / "skills" / uninstall.PLUGIN_NAME
    destination.mkdir(parents=True)
    (destination / "SKILL.md").write_text("# skill", encoding="utf-8")

    result = uninstall.uninstall_skill(destination, dry_run=True)

    assert "Would remove standalone skill" in result
    assert (destination / "SKILL.md").is_file()


def test_uninstall_skill_rejects_non_directory(tmp_path: Path) -> None:
    destination = tmp_path / "skill"
    destination.write_text("file", encoding="utf-8")

    with pytest.raises(uninstall.UninstallError, match="not a directory"):
        uninstall.uninstall_skill(destination)

    assert destination.is_file()


def test_uninstall_state_file_removes_file_and_is_idempotent(tmp_path: Path) -> None:
    state_file = tmp_path / "config" / "agy-opencode-state.json"
    state_file.parent.mkdir(parents=True)
    state_file.write_text('{"enabled": false}\n', encoding="utf-8")

    result = uninstall.uninstall_state_file(state_file)
    assert "Removed delegator state file" in result
    assert not state_file.exists()

    second = uninstall.uninstall_state_file(state_file)
    assert "already absent" in second


def test_uninstall_state_file_dry_run_leaves_file(tmp_path: Path) -> None:
    state_file = tmp_path / "config" / "agy-opencode-state.json"
    state_file.parent.mkdir(parents=True)
    state_file.write_text('{"enabled": false}\n', encoding="utf-8")

    result = uninstall.uninstall_state_file(state_file, dry_run=True)

    assert "Would remove delegator state file" in result
    assert state_file.is_file()
    assert state_file.read_text(encoding="utf-8") == '{"enabled": false}\n'


def test_uninstall_state_file_rejects_directory(tmp_path: Path) -> None:
    state_file = tmp_path / "state-dir"
    state_file.mkdir()

    with pytest.raises(uninstall.UninstallError, match="is a directory"):
        uninstall.uninstall_state_file(state_file)

    assert state_file.is_dir()


def test_uninstall_mcp_cache_removes_directory_and_is_idempotent(tmp_path: Path) -> None:
    cache_dir = tmp_path / "antigravity" / "mcp" / uninstall.SERVER_NAME
    cache_dir.mkdir(parents=True)
    (cache_dir / "delegate_build.json").write_text("{}", encoding="utf-8")
    (cache_dir / "instructions.md").write_text("# docs", encoding="utf-8")

    result = uninstall.uninstall_mcp_cache(cache_dir)
    assert "Removed MCP schema cache" in result
    assert not cache_dir.exists()

    second = uninstall.uninstall_mcp_cache(cache_dir)
    assert "already absent" in second


def test_uninstall_mcp_cache_dry_run_leaves_directory(tmp_path: Path) -> None:
    cache_dir = tmp_path / "antigravity" / "mcp" / uninstall.SERVER_NAME
    cache_dir.mkdir(parents=True)
    (cache_dir / "delegate_build.json").write_text("{}", encoding="utf-8")

    result = uninstall.uninstall_mcp_cache(cache_dir, dry_run=True)

    assert "Would remove MCP schema cache" in result
    assert (cache_dir / "delegate_build.json").is_file()


def _init_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", str(repo)], check=True, capture_output=True)
    return repo


def test_clean_target_gitignore_preserves_unrelated_entries_and_crlf(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    ignore_path = repo / ".gitignore"
    ignore_path.write_bytes(
        b"# Existing items\r\n"
        b"node_modules/\r\n"
        b"\r\n"
        b"# OpenCode delegation MCP\r\n"
        b".opencode-serve.pid\r\n"
        b".agents/opencode/\r\n"
        b".agents/discovery/\r\n"
    )

    result = uninstall.clean_target_gitignore(repo)
    cleaned = ignore_path.read_bytes()

    assert "Cleaned target .gitignore" in result
    assert cleaned == b"# Existing items\r\nnode_modules/\r\n\r\n"
    for entry in uninstall.IGNORE_ENTRIES:
        assert entry.encode() not in cleaned
    assert uninstall.IGNORE_MARKER.encode() not in cleaned
    assert b"\n" not in cleaned.replace(b"\r\n", b"")


def test_clean_target_gitignore_preserves_lf_newlines(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    ignore_path = repo / ".gitignore"
    ignore_path.write_bytes(
        b"# Existing\n"
        b"build/\n"
        b".opencode-serve.pid\n"
    )

    uninstall.clean_target_gitignore(repo)

    assert ignore_path.read_bytes() == b"# Existing\nbuild/\n"


def test_clean_target_gitignore_is_idempotent(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    ignore_path = repo / ".gitignore"
    ignore_path.write_text("# Existing\n.opencode-serve.pid\n", encoding="utf-8")

    uninstall.clean_target_gitignore(repo)
    after_first = ignore_path.read_bytes()
    result = uninstall.clean_target_gitignore(repo)

    assert "already clean" in result
    assert ignore_path.read_bytes() == after_first


def test_clean_target_gitignore_without_entries_is_unchanged(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    ignore_path = repo / ".gitignore"
    ignore_path.write_text("# Existing\nnode_modules/\n", encoding="utf-8")
    before = ignore_path.read_bytes()

    result = uninstall.clean_target_gitignore(repo)

    assert "already clean" in result
    assert ignore_path.read_bytes() == before


def test_clean_target_gitignore_dry_run_performs_no_writes(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    ignore_path = repo / ".gitignore"
    ignore_path.write_text("# Existing\n.opencode-serve.pid\n", encoding="utf-8")
    before = ignore_path.read_bytes()

    result = uninstall.clean_target_gitignore(repo, dry_run=True)

    assert "Would clean target .gitignore" in result
    assert ignore_path.read_bytes() == before


def test_clean_target_gitignore_rejects_non_repository(tmp_path: Path) -> None:
    ordinary = tmp_path / "ordinary"
    ordinary.mkdir()

    with pytest.raises(uninstall.UninstallError, match="Invalid target repository"):
        uninstall.clean_target_gitignore(ordinary, dry_run=True)

    assert not (ordinary / ".gitignore").exists()


def test_clean_target_gitignore_missing_file_is_idempotent(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)

    result = uninstall.clean_target_gitignore(repo)

    assert "already clean" in result
    assert not (repo / ".gitignore").exists()


def test_remove_venv_removes_venv_and_egg_info(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    venv = tmp_path / ".venv"
    egg_info = tmp_path / "src" / "agy_opencode_delegation_mcp.egg-info"
    venv.mkdir()
    egg_info.mkdir(parents=True)
    (venv / "marker").write_text("x", encoding="utf-8")
    monkeypatch.setattr(uninstall, "VENV_DIR", venv)
    monkeypatch.setattr(uninstall, "EGG_INFO_DIR", egg_info)

    result = uninstall.remove_venv()

    assert "Removed" in result
    assert not venv.exists()
    assert not egg_info.exists()


def test_remove_venv_dry_run_keeps_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    venv = tmp_path / ".venv"
    egg_info = tmp_path / "src" / "agy_opencode_delegation_mcp.egg-info"
    venv.mkdir()
    egg_info.mkdir(parents=True)
    monkeypatch.setattr(uninstall, "VENV_DIR", venv)
    monkeypatch.setattr(uninstall, "EGG_INFO_DIR", egg_info)

    result = uninstall.remove_venv(dry_run=True)

    assert "Would remove" in result
    assert venv.exists()
    assert egg_info.exists()


def test_main_dry_run_uses_no_filesystem_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    venv = tmp_path / ".venv"
    venv.mkdir()
    monkeypatch.setattr(uninstall, "VENV_DIR", venv)
    monkeypatch.setattr(uninstall, "EGG_INFO_DIR", tmp_path / "missing-egg-info")
    config_path = tmp_path / "home" / "mcp_config.json"
    plugin_dir = tmp_path / "home" / "plugins" / uninstall.PLUGIN_NAME
    skill_dir = tmp_path / "home" / "skills" / uninstall.PLUGIN_NAME
    state_file = tmp_path / "home" / "agy-opencode-state.json"
    mcp_cache_dir = tmp_path / "home" / "antigravity" / "mcp" / uninstall.SERVER_NAME

    result = uninstall.main(
        [
            "--dry-run",
            "--remove-venv",
            "--config-path",
            str(config_path),
            "--plugin-dir",
            str(plugin_dir),
            "--skill-dir",
            str(skill_dir),
            "--state-file",
            str(state_file),
            "--mcp-cache-dir",
            str(mcp_cache_dir),
        ]
    )

    assert result == 0
    assert not (tmp_path / "home").exists()
    assert venv.exists()


def test_main_defaults_to_gemini_config_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_home = tmp_path / "userhome"
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: fake_home))
    recorded: dict[str, Path] = {}

    def fake_uninstall_mcp_config(config_path: Path, *, dry_run: bool = False) -> str:
        recorded["config_path"] = config_path
        return "dry-run"

    def fake_uninstall_plugin(destination: Path, *, dry_run: bool = False) -> str:
        recorded["plugin_dir"] = destination
        return "dry-run"

    def fake_uninstall_skill(destination: Path, *, dry_run: bool = False) -> str:
        recorded["skill_dir"] = destination
        return "dry-run"

    def fake_uninstall_state_file(state_file: Path, *, dry_run: bool = False) -> str:
        recorded["state_file"] = state_file
        return "dry-run"

    def fake_uninstall_mcp_cache(cache_dir: Path, *, dry_run: bool = False) -> str:
        recorded["mcp_cache_dir"] = cache_dir
        return "dry-run"

    monkeypatch.setattr(uninstall, "uninstall_mcp_config", fake_uninstall_mcp_config)
    monkeypatch.setattr(uninstall, "uninstall_plugin", fake_uninstall_plugin)
    monkeypatch.setattr(uninstall, "uninstall_skill", fake_uninstall_skill)
    monkeypatch.setattr(uninstall, "uninstall_state_file", fake_uninstall_state_file)
    monkeypatch.setattr(uninstall, "uninstall_mcp_cache", fake_uninstall_mcp_cache)

    result = uninstall.main(["--dry-run"])

    assert result == 0
    assert recorded["config_path"] == fake_home / ".gemini" / "config" / "mcp_config.json"
    assert recorded["plugin_dir"] == (
        fake_home / ".gemini" / "config" / "plugins" / uninstall.PLUGIN_NAME
    )
    assert recorded["skill_dir"] == (
        fake_home / ".gemini" / "config" / "skills" / uninstall.PLUGIN_NAME
    )
    assert recorded["state_file"] == (
        fake_home / ".gemini" / "config" / "agy-opencode-state.json"
    )
    assert recorded["mcp_cache_dir"] == (
        fake_home / ".gemini" / "antigravity" / "mcp" / uninstall.SERVER_NAME
    )


def test_main_removes_venv_only_when_requested(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    venv = tmp_path / ".venv"
    venv.mkdir()
    egg_info = tmp_path / "src" / "agy_opencode_delegation_mcp.egg-info"
    egg_info.mkdir(parents=True)
    monkeypatch.setattr(uninstall, "VENV_DIR", venv)
    monkeypatch.setattr(uninstall, "EGG_INFO_DIR", egg_info)
    config_path = tmp_path / "config" / "mcp_config.json"
    plugin_dir = tmp_path / "plugin"
    skill_dir = tmp_path / "skill"
    state_file = tmp_path / "state.json"
    mcp_cache_dir = tmp_path / "mcp_cache"

    default_result = uninstall.main(
        [
            "--config-path",
            str(config_path),
            "--plugin-dir",
            str(plugin_dir),
            "--skill-dir",
            str(skill_dir),
            "--state-file",
            str(state_file),
            "--mcp-cache-dir",
            str(mcp_cache_dir),
        ]
    )
    assert default_result == 0
    assert venv.exists()
    assert egg_info.exists()

    remove_result = uninstall.main(
        [
            "--remove-venv",
            "--config-path",
            str(config_path),
            "--plugin-dir",
            str(plugin_dir),
            "--skill-dir",
            str(skill_dir),
            "--state-file",
            str(state_file),
            "--mcp-cache-dir",
            str(mcp_cache_dir),
        ]
    )
    assert remove_result == 0
    assert not venv.exists()
    assert not egg_info.exists()


def test_main_returns_error_for_invalid_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(uninstall, "VENV_DIR", tmp_path / "missing-venv")
    monkeypatch.setattr(uninstall, "EGG_INFO_DIR", tmp_path / "missing-egg-info")
    config_path = tmp_path / "mcp_config.json"
    config_path.write_text("not json", encoding="utf-8")

    result = uninstall.main(
        [
            "--config-path",
            str(config_path),
            "--plugin-dir",
            str(tmp_path / "plugin"),
            "--skill-dir",
            str(tmp_path / "skill"),
            "--state-file",
            str(tmp_path / "state.json"),
            "--mcp-cache-dir",
            str(tmp_path / "mcp_cache"),
        ]
    )

    assert result == 1
    assert config_path.read_text(encoding="utf-8") == "not json"


def test_launchers_detect_python_and_forward_all_arguments() -> None:
    ps1 = (ROOT / "uninstall.ps1").read_text(encoding="utf-8")
    sh = (ROOT / "uninstall.sh").read_text(encoding="utf-8")

    assert "scripts\\uninstall.py" in ps1
    assert "sys.version_info >= (3, 11)" in ps1
    assert "@UninstallArgs" in ps1
    assert "exit $LASTEXITCODE" in ps1

    assert "scripts/uninstall.py" in sh
    assert "sys.version_info >= (3, 11)" in sh
    assert '"$@"' in sh
    assert "exec " in sh
