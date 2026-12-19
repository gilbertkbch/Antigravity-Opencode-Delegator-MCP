"""Tests for the global state default, CLI control module, and server dispatch."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from agy_opencode_mcp import cli, server
from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.state import (
    OwnerDaemonEntry,
    OwnerManifest,
    cleanup_orphan_pid,
    default_state_file,
    read_delegator_enabled,
    write_delegator_enabled,
    write_owner_manifest,
    write_pid_file,
)

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Path]:
    state_file = tmp_path / "config" / "agy-opencode-state.json"
    pid_file = tmp_path / "run" / ".opencode-serve.pid"
    runtime_dir = tmp_path / "runtime"
    monkeypatch.setenv("DELEGATION_STATE_FILE", str(state_file))
    monkeypatch.setenv("DELEGATION_PID_DIR", str(pid_file.parent))
    monkeypatch.setenv("DELEGATION_RUNTIME_DIR", str(runtime_dir))
    monkeypatch.delenv("DELEGATION_DELEGATOR_STATE_FILE", raising=False)
    monkeypatch.delenv("OPENCODE_DELEGATOR_STATE_FILE", raising=False)
    return {"state_file": state_file, "pid_file": pid_file, "runtime_dir": runtime_dir}


def _fake_run(recorded: list[list[str]], *, returncode: int = 0) -> Any:
    def run(command: list[str], **kwargs: Any) -> Any:
        recorded.append(list(command))
        return SimpleNamespace(returncode=returncode, stdout="", stderr="")

    return run


def test_default_state_file_and_config_env_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in (
        "DELEGATION_STATE_FILE",
        "DELEGATION_DELEGATOR_STATE_FILE",
        "OPENCODE_DELEGATOR_STATE_FILE",
        "DELEGATION_PID_DIR",
    ):
        monkeypatch.delenv(name, raising=False)
    expected = Path.home() / ".gemini" / "config" / "agy-opencode-state.json"
    assert default_state_file() == expected
    assert ServerConfig.from_env(tmp_path).state_file == expected

    alias = tmp_path / "alias-state.json"
    monkeypatch.setenv("DELEGATION_DELEGATOR_STATE_FILE", str(alias))
    assert ServerConfig.from_env(tmp_path).state_file == alias

    explicit = tmp_path / "explicit-state.json"
    monkeypatch.setenv("DELEGATION_STATE_FILE", str(explicit))
    assert ServerConfig.from_env(tmp_path).state_file == explicit


def test_cli_enable_disable_status_roundtrip(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    commands: list[list[str]] = []
    monkeypatch.setattr(cli.subprocess, "run", _fake_run(commands))

    rc = cli.main(["enable"])
    assert rc == 0
    assert capsys.readouterr().out.strip() == cli.ENABLE_MESSAGE
    assert read_delegator_enabled(isolated_env["state_file"]) is True
    assert commands == [["agy", "plugin", "enable", "opencode-delegation"]]

    rc = cli.main(["status", "--json"])
    assert rc == 0
    status_payload = json.loads(capsys.readouterr().out)
    assert status_payload["enabled"] is True
    assert status_payload["state_file"] == str(isolated_env["state_file"])

    # Record a PID file; disabling must remove it via the shared state helper.
    write_pid_file(isolated_env["pid_file"], 654321)
    write_delegator_enabled(isolated_env["state_file"], True)
    rc = cli.main(["disable", "--json"])
    assert rc == 0
    disable_payload = json.loads(capsys.readouterr().out)
    assert disable_payload["message"] == cli.DISABLE_MESSAGE
    assert disable_payload["enabled"] is False
    assert read_delegator_enabled(isolated_env["state_file"]) is False
    assert not isolated_env["pid_file"].exists()
    assert commands[-1] == ["agy", "plugin", "disable", "opencode-delegation"]

    rc = cli.main(["disable"])
    assert rc == 0
    assert capsys.readouterr().out.strip() == cli.DISABLE_MESSAGE


def test_cli_graceful_when_agy_is_missing(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def missing(*args: Any, **kwargs: Any) -> Any:
        raise FileNotFoundError("agy")

    monkeypatch.setattr(cli.subprocess, "run", missing)
    rc = cli.main(["enable"])
    assert rc == 0
    assert capsys.readouterr().out.strip() == cli.ENABLE_MESSAGE
    assert read_delegator_enabled(isolated_env["state_file"]) is True

    rc = cli.main(["disable", "--json"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["message"] == cli.DISABLE_MESSAGE
    assert payload["plugin"]["executed"] is False
    assert payload["plugin"]["ok"] is False


def test_cli_status_reports_runtime_dir_and_disable_reaps_dead_owner_manifests(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime_dir = isolated_env["runtime_dir"]
    write_owner_manifest(
        runtime_dir,
        OwnerManifest(
            mcp_pid=111,
            started_at="live",
            daemons=(OwnerDaemonEntry(canonical_root="/live", opencode_pid=5001, port=1111),),
        ),
    )
    write_owner_manifest(
        runtime_dir,
        OwnerManifest(
            mcp_pid=222,
            started_at="dead",
            daemons=(OwnerDaemonEntry(canonical_root="/dead", opencode_pid=5003, port=5555),),
        ),
    )

    payload = cli.status()
    assert payload["runtime_dir"] == str(runtime_dir)
    assert sorted(item["mcp_pid"] for item in payload["manifests"]) == [111, 222]
    dead_entry = next(item for item in payload["manifests"] if item["mcp_pid"] == 222)
    assert dead_entry["daemons"] == [
        {"canonical_root": "/dead", "opencode_pid": 5003, "port": 5555}
    ]

    terminated: list[int] = []
    monkeypatch.setattr("agy_opencode_mcp.state.is_pid_alive", lambda pid: pid == 111)
    monkeypatch.setattr("agy_opencode_mcp.state.is_opencode_pid_alive", lambda pid: pid in {5001, 5003})
    monkeypatch.setattr("agy_opencode_mcp.state.terminate_pid", terminated.append)
    monkeypatch.setattr(
        cli,
        "_run_agy_plugin",
        lambda action, **kwargs: {
            "command": ["agy", "plugin", action, "opencode-delegation"],
            "executed": False,
            "ok": True,
            "returncode": 0,
            "detail": "",
        },
    )

    result = cli.disable()
    assert result["enabled"] is False
    assert result["reaped_pids"] == [5003]
    assert terminated == [5003]
    remaining = cli.status()["manifests"]
    assert [item["mcp_pid"] for item in remaining] == [111]


def test_cli_status_text_reports_runtime_dir_and_owner_manifests(
    isolated_env: dict[str, Path],
    capsys: pytest.CaptureFixture[str],
) -> None:
    runtime_dir = isolated_env["runtime_dir"]
    write_owner_manifest(
        runtime_dir,
        OwnerManifest(
            mcp_pid=111,
            started_at="2026-01-02T03:04:05+00:00",
            daemons=(OwnerDaemonEntry(canonical_root="/repo/a", opencode_pid=5001, port=4321),),
        ),
    )

    rc = cli.main(["status"])
    assert rc == 0
    out = capsys.readouterr().out
    assert f"Runtime dir: {runtime_dir}" in out
    assert "Owner manifests: 1" in out
    assert "MCP PID 111" in out
    assert "opencode PID 5001 port 4321 root /repo/a" in out

    (runtime_dir / "mcp-111.json").unlink()
    rc = cli.main(["status"])
    assert rc == 0
    out_empty = capsys.readouterr().out
    assert f"Runtime dir: {runtime_dir}" in out_empty
    assert "Owner manifests: none" in out_empty


def test_cleanup_orphan_pid_used_by_cli_disable(
    isolated_env: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    write_pid_file(isolated_env["pid_file"], 43210)
    terminated: list[int] = []
    monkeypatch.setattr("agy_opencode_mcp.state.terminate_pid", terminated.append)
    cleanup_orphan_pid(isolated_env["pid_file"])
    assert terminated == [43210]
    assert not isolated_env["pid_file"].exists()


def test_server_main_dispatches_cli_subcommands(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[list[str]] = []

    def fake_cli_main(argv: Any) -> int:
        calls.append(list(argv))
        return 0

    monkeypatch.setattr(cli, "main", fake_cli_main)
    for subcommand in ("status", "enable", "disable"):
        server.main([subcommand])
    assert calls == [["status"], ["enable"], ["disable"]]


@pytest.mark.parametrize("argv", [[], ["serve"]])
def test_server_main_runs_stdio_for_empty_and_serve(
    argv: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    runs: list[str] = []
    monkeypatch.setattr(
        server,
        "create_server",
        lambda: SimpleNamespace(run=runs.append),
    )
    server.main(argv)
    assert runs == ["stdio"]


def test_skills_and_rules_relocated_and_updated() -> None:
    old_skill = ROOT / "plugins" / "opencode-delegation" / "skills" / "opencode-delegation" / "SKILL.md"
    skill = ROOT / "skills" / "opencode-delegation" / "SKILL.md"
    off_skill = ROOT / "plugins" / "opencode-delegation" / "skills" / "opencode-delegator-off" / "SKILL.md"
    rules = ROOT / "plugins" / "opencode-delegation" / "rules" / "AGENTS.md"

    assert not old_skill.exists()
    assert skill.is_file()
    skill_text = skill.read_text(encoding="utf-8")
    assert "opencode_server_control" in skill_text
    assert 'action="enable"' in skill_text
    assert "Opencode delegate has been successfully turned on." in skill_text

    assert off_skill.is_file()
    off_text = off_skill.read_text(encoding="utf-8")
    assert "name: opencode-delegator-off" in off_text
    assert 'action="disable"' in off_text
    assert "agy plugin disable opencode-delegation" in off_text
    assert "Opencode delegate has been successfully turned off." in off_text

    rules_text = rules.read_text(encoding="utf-8")
    assert "Git Repository Guardrail" in rules_text
    assert "delegate_build" in rules_text and "delegate_discover" in rules_text
    assert "enabled" in rules_text and "available" in rules_text
