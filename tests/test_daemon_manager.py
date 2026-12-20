"""Tests for Layer 1 EphemeralCredentials and DaemonManager."""

from __future__ import annotations

import base64
import io
import json
from pathlib import Path

import httpx
import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.daemon.credentials import EphemeralCredentials
from agy_opencode_mcp.daemon.manager import DaemonManager, DaemonStartupError


class _FakeProcess:
    def __init__(self, pid: int, stdout_lines: list[str], exit_code: int | None = None) -> None:
        self.pid = pid
        self._exit_code = exit_code
        self.stdout = io.StringIO("".join(stdout_lines))
        self.stderr = io.StringIO("")
        self.terminated = False

    def poll(self) -> int | None:
        return self._exit_code

    def terminate(self) -> None:
        self.terminated = True
        self._exit_code = 0

    def kill(self) -> None:
        self.terminated = True
        self._exit_code = -9

    def wait(self, timeout: float | None = None) -> int:
        return self._exit_code or 0


def test_credentials_memory_only_encoding() -> None:
    creds = EphemeralCredentials()
    assert not creds.is_set
    assert creds.secret_values() == []

    creds.set_password("secret_pw_123")
    assert creds.is_set
    expected = "Basic " + base64.b64encode(b"opencode:secret_pw_123").decode("ascii")
    assert creds.auth_header() == expected
    assert "secret_pw_123" in creds.secret_values()

    creds.clear()
    assert not creds.is_set
    with pytest.raises(RuntimeError):
        creds.auth_header()


@pytest.mark.asyncio
async def test_daemon_manager_spawns_captures_port_and_password_and_stops(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    monkeypatch.setattr("agy_opencode_mcp.daemon.manager.resolve_opencode_binary", lambda _: "opencode")

    spawned_cmds: list[list[str]] = []
    fake_proc = _FakeProcess(
        pid=43210,
        stdout_lines=[
            "server listening on http://127.0.0.1:54321\n",
            "server password ephem_tok_xyz\n",
        ],
    )

    def fake_spawn(cmd: list[str], **kwargs: object) -> _FakeProcess:
        spawned_cmds.append(cmd)
        return fake_proc

    mgr = DaemonManager(cfg, spawn_fn=fake_spawn)

    async def fake_probe() -> bool:
        mgr._version = "2.5.0"
        return mgr._is_process_alive() and mgr._port == 54321 and mgr.credentials.is_set

    monkeypatch.setattr(mgr, "_probe_health", fake_probe)

    info = await mgr.ensure_running(tmp_path)
    assert info.state == "ready"
    assert info.port == 54321
    assert info.pid == 43210
    assert info.version == "2.5.0"
    assert "--port" in spawned_cmds[0] and "0" in spawned_cmds[0]
    # v0.4.0: daemons no longer write the legacy static `.opencode-serve.pid` inside target repos.
    assert not cfg.pid_file.exists()
    assert mgr.credentials.is_set
    assert info.cwd == str(tmp_path.resolve())

    await mgr.stop()
    assert fake_proc.terminated
    assert not mgr.credentials.is_set
    assert not cfg.pid_file.exists()
    assert mgr.info().state == "stopped"


@pytest.mark.asyncio
async def test_daemon_manager_is_pinned_and_directory_switch_does_not_kill_daemon(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dir_a = tmp_path / "repo_a"
    dir_b = tmp_path / "repo_b"
    dir_a.mkdir()
    dir_b.mkdir()
    cfg = ServerConfig.from_env(dir_a)
    monkeypatch.setattr("agy_opencode_mcp.daemon.manager.resolve_opencode_binary", lambda _: "opencode")

    procs: list[_FakeProcess] = []
    cwds: list[str] = []

    def fake_spawn(cmd: list[str], **kwargs: object) -> _FakeProcess:
        cwds.append(str(kwargs["cwd"]))
        port = 51000 + len(procs)
        p = _FakeProcess(
            pid=1000 + len(procs),
            stdout_lines=[
                f"server listening on http://127.0.0.1:{port}\n",
                f"server password pw_{len(procs)}\n",
            ],
        )
        procs.append(p)
        return p

    mgr = DaemonManager(cfg, spawn_fn=fake_spawn)
    monkeypatch.setattr(mgr, "_probe_health", lambda: _async_true())

    info1 = await mgr.ensure_running(dir_a)
    info2 = await mgr.ensure_running(dir_b)

    # The manager is pinned to its canonical root; switching target directories must not restart it.
    assert len(procs) == 1
    assert not procs[0].terminated
    assert info1.port == 51000
    assert info2.port == 51000
    assert info2.cwd == str(dir_a.resolve())
    assert cwds == [str(dir_a.resolve())]
    await mgr.stop()


@pytest.mark.asyncio
async def test_ensure_running_respects_disabled_auto_serve_but_restart_starts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENCODE_AUTO_SERVE", "false")
    cfg = ServerConfig.from_env(tmp_path)
    assert not cfg.auto_serve
    monkeypatch.setattr("agy_opencode_mcp.daemon.manager.resolve_opencode_binary", lambda _: "opencode")

    spawned: list[list[str]] = []

    def fake_spawn(cmd: list[str], **kwargs: object) -> _FakeProcess:
        spawned.append(cmd)
        return _FakeProcess(
            pid=24680,
            stdout_lines=[
                "server listening on http://127.0.0.1:54322\n",
                "server password ephem_tok_abc\n",
            ],
        )

    mgr = DaemonManager(cfg, spawn_fn=fake_spawn)
    monkeypatch.setattr(mgr, "_probe_health", lambda: _async_true())

    with pytest.raises(DaemonStartupError, match="OPENCODE_AUTO_SERVE"):
        await mgr.ensure_running(tmp_path)
    assert spawned == []
    assert mgr.info().state == "stopped"

    info = await mgr.restart(tmp_path)
    assert info.state == "ready"
    assert info.port == 54322
    assert len(spawned) == 1

    await mgr.stop()
    assert not cfg.pid_file.exists()


@pytest.mark.asyncio
async def test_ensure_running_verify_health_false_does_not_probe_or_kill_busy_daemon(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert DaemonManager.HEALTH_PROBE_TIMEOUT_S == 5.0
    cfg = ServerConfig.from_env(tmp_path)
    monkeypatch.setattr("agy_opencode_mcp.daemon.manager.resolve_opencode_binary", lambda _: "opencode")

    fake_proc = _FakeProcess(
        pid=24681,
        stdout_lines=[
            "server listening on http://127.0.0.1:54325\n",
            "server password ephem_tok_busy\n",
        ],
    )
    mgr = DaemonManager(cfg, spawn_fn=lambda cmd, **kwargs: fake_proc)

    probe_calls = 0
    probe_result = True

    async def tracked_probe() -> bool:
        nonlocal probe_calls
        probe_calls += 1
        return probe_result

    monkeypatch.setattr(mgr, "_probe_health", tracked_probe)

    info = await mgr.ensure_running(tmp_path)
    assert info.state == "ready"
    initial_probes = probe_calls

    # Simulate a busy daemon that would fail /api/info health probe; verify_health=False must not probe or kill it.
    probe_result = False
    info_busy = await mgr.ensure_running(tmp_path, verify_health=False)
    assert info_busy.state == "ready"
    assert info_busy.pid == 24681
    assert probe_calls == initial_probes
    assert not fake_proc.terminated

    await mgr.stop()


@pytest.mark.asyncio
async def test_daemon_manager_retries_and_raises_on_persistent_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    monkeypatch.setattr("agy_opencode_mcp.daemon.manager.resolve_opencode_binary", lambda _: "opencode")

    attempts = 0

    def failing_spawn(cmd: list[str], **kwargs: object) -> _FakeProcess:
        nonlocal attempts
        attempts += 1
        return _FakeProcess(pid=999, stdout_lines=[], exit_code=1)

    mgr = DaemonManager(cfg, spawn_fn=failing_spawn)
    with pytest.raises(DaemonStartupError):
        await mgr.ensure_running(tmp_path)
    assert attempts == DaemonManager.MAX_RESTARTS


async def _async_true() -> bool:
    return True


@pytest.mark.asyncio
async def test_live_opencode_serve_smoke(tmp_path: Path) -> None:
    """Smoke test spawning the real opencode CLI on port 0, querying /api/info and /api/model, and stopping."""
    from agy_opencode_mcp.daemon.http_client import OpenCodeClient
    from agy_opencode_mcp.daemon.manager import resolve_opencode_binary

    try:
        resolve_opencode_binary()
    except DaemonStartupError:
        pytest.skip("opencode CLI not installed")

    cfg = ServerConfig.from_env(tmp_path)
    mgr = DaemonManager(cfg)
    client = OpenCodeClient(mgr)
    try:
        info = await mgr.ensure_running(tmp_path)
        assert info.state == "ready"
        assert info.port and info.port > 0
        assert mgr.credentials.is_set
        api_info = await client.get_info(tmp_path)
        assert "version" in api_info
        models = await client.list_models(tmp_path)
        assert isinstance(models, list)
    finally:
        await client.close()
        await mgr.stop()
        assert not cfg.pid_file.exists()


@pytest.mark.asyncio
async def test_daemon_manager_stop_closes_default_sse_hub(tmp_path: Path) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    mgr = DaemonManager(cfg)
    hub = mgr.sse_hub
    assert hub is not None
    assert hub.subscriber_count == 0
    assert not hub.closed
    await mgr.stop()
    assert hub.closed
    assert not hub.running
