"""Tests for v0.4.0 Scope 1: multi-repo DaemonPool, owner registry, and HTTP routing."""

from __future__ import annotations

import asyncio
import io
import json
import os
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote

import httpx
import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.daemon.credentials import EphemeralCredentials
from agy_opencode_mcp.daemon.http_client import OpenCodeClient
from agy_opencode_mcp.daemon.manager import (
    DaemonManager,
    DaemonPool,
    DaemonStartupError,
)
from agy_opencode_mcp.server import create_server
from agy_opencode_mcp.state import (
    OwnerDaemonEntry,
    OwnerManifest,
    cleanup_dead_owner_daemons,
    is_pid_alive,
    owner_manifest_path,
    read_owner_manifest,
    write_owner_manifest,
)
from agy_opencode_mcp.util.git import (
    resolve_canonical_repo_root,
    resolve_canonical_repo_root_sync,
    resolve_git_common_dir_sync,
)


class _FakeProcess:
    def __init__(
        self,
        pid: int,
        stdout_lines: list[str],
        *,
        stdout: Any | None = None,
        exit_code: int | None = None,
    ) -> None:
        self.pid = pid
        self._exit_code = exit_code
        self.stdout = stdout if stdout is not None else io.StringIO("".join(stdout_lines))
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


class _SlowStdout:
    """Stream whose readline blocks for `delay` seconds before yielding lines."""

    def __init__(self, delay: float, lines: list[str]) -> None:
        self._delay = delay
        self._lines = list(lines)

    def readline(self) -> str:
        time.sleep(self._delay)
        if self._lines:
            return self._lines.pop(0)
        return ""


def _init_repo(repo: Path) -> Path:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@e.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "T"], cwd=repo, check=True, capture_output=True)
    (repo / "README.md").write_text("hello\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    return repo


def _isolate_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **extra: Any) -> None:
    for name in (
        "DELEGATION_MAX_DAEMONS",
        "DELEGATION_DAEMON_IDLE_TTL_S",
        "OPENCODE_AUTO_SERVE",
        "OPENCODE_PORT",
        "OPENCODE_BIN",
        "DELEGATION_PID_DIR",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DELEGATION_RUNTIME_DIR", str(tmp_path / "runtime"))
    monkeypatch.setenv("DELEGATION_STATE_FILE", str(tmp_path / "state" / "state.json"))
    for key, value in extra.items():
        monkeypatch.setenv(key, str(value))


def _patch_daemon_spawning(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("agy_opencode_mcp.daemon.manager.resolve_opencode_binary", lambda _: "opencode")

    async def _healthy(self: DaemonManager) -> bool:
        return self._is_process_alive() and self._port is not None and self.credentials.is_set

    monkeypatch.setattr(DaemonManager, "_probe_health", _healthy)


def _spawn_recorder(
    procs: list[_FakeProcess], cwds: list[str]
) -> Any:
    def fake_spawn(cmd: list[str], **kwargs: object) -> _FakeProcess:
        idx = len(procs)
        port = 52000 + idx
        proc = _FakeProcess(
            pid=2000 + idx,
            stdout_lines=[
                f"server listening on http://127.0.0.1:{port}\n",
                f"server password pw_{idx}\n",
            ],
        )
        procs.append(proc)
        cwds.append(str(kwargs["cwd"]))
        return proc

    return fake_spawn


def _make_cfg(tmp_path: Path, **extra: Any) -> ServerConfig:
    # Environment must already be prepared by `_isolate_env`.
    del extra
    return ServerConfig.from_env(tmp_path)


@pytest.mark.asyncio
async def test_resolve_canonical_repo_root_maps_worktrees_to_main_repo(tmp_path: Path) -> None:
    main = _init_repo(tmp_path / "main")
    worktree = tmp_path / "wt"
    subprocess.run(
        ["git", "worktree", "add", "-b", "wt-branch", str(worktree), "HEAD"],
        cwd=main,
        check=True,
        capture_output=True,
    )
    plain = tmp_path / "plain"
    plain.mkdir()

    assert resolve_canonical_repo_root_sync(main) == main.resolve()
    assert resolve_canonical_repo_root_sync(worktree) == main.resolve()
    assert await resolve_canonical_repo_root(worktree) == main.resolve()
    assert resolve_git_common_dir_sync(worktree) == resolve_git_common_dir_sync(main)
    assert resolve_canonical_repo_root_sync(plain) == plain.resolve()


def test_resolve_git_common_dir_handles_git_229_and_231(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import agy_opencode_mcp.util.git as git_mod

    repo = _init_repo(tmp_path / "repo")
    expected = (repo / ".git").resolve()

    assert git_mod._parse_git_version("git version 2.29.2.windows.2") == (2, 29)
    assert git_mod._parse_git_version("git version 2.31.0") == (2, 31)
    assert git_mod._parse_git_version("unknown output") is None

    # Simulate Git 2.29: --path-format=absolute must not be invoked.
    calls_229: list[list[str]] = []

    def fake_run_229(repo_root: Path, args: list[str], *, check: bool = True):
        del repo_root, check
        calls_229.append(list(args))
        return subprocess.CompletedProcess(args=args, returncode=0, stdout=b".git\n", stderr=b"")

    monkeypatch.setattr(git_mod, "_git_supports_path_format_absolute", lambda: False)
    monkeypatch.setattr(git_mod, "_run_git", fake_run_229)
    assert resolve_git_common_dir_sync(repo) == expected
    assert calls_229 == [["rev-parse", "--git-common-dir"]]

    # Simulate Git 2.31+: uses --path-format=absolute directly.
    calls_231: list[list[str]] = []

    def fake_run_231(repo_root: Path, args: list[str], *, check: bool = True):
        del repo_root, check
        calls_231.append(list(args))
        return subprocess.CompletedProcess(
            args=args, returncode=0, stdout=(str(expected) + "\n").encode("utf-8"), stderr=b""
        )

    monkeypatch.setattr(git_mod, "_git_supports_path_format_absolute", lambda: True)
    monkeypatch.setattr(git_mod, "_run_git", fake_run_231)
    assert resolve_git_common_dir_sync(repo) == expected
    assert calls_231 == [["rev-parse", "--path-format=absolute", "--git-common-dir"]]

    # Defense in depth: if a shim echoes --path-format=absolute with exit code 0, fall back.
    calls_echo: list[list[str]] = []

    def fake_run_echo(repo_root: Path, args: list[str], *, check: bool = True):
        del repo_root, check
        calls_echo.append(list(args))
        if "--path-format=absolute" in args:
            return subprocess.CompletedProcess(
                args=args, returncode=0, stdout=b"--path-format=absolute\n.git\n", stderr=b""
            )
        return subprocess.CompletedProcess(args=args, returncode=0, stdout=b".git\n", stderr=b"")

    monkeypatch.setattr(git_mod, "_run_git", fake_run_echo)
    assert resolve_git_common_dir_sync(repo) == expected
    assert calls_echo == [
        ["rev-parse", "--path-format=absolute", "--git-common-dir"],
        ["rev-parse", "--git-common-dir"],
    ]


@pytest.mark.asyncio
async def test_pool_worktree_and_main_share_daemon_and_repos_stay_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch)
    _patch_daemon_spawning(monkeypatch)
    main = _init_repo(tmp_path / "repo_a")
    repo_b = _init_repo(tmp_path / "repo_b")
    worktree = tmp_path / "repo_a_wt"
    subprocess.run(
        ["git", "worktree", "add", "-b", "wt-branch", str(worktree), "HEAD"],
        cwd=main,
        check=True,
        capture_output=True,
    )

    cfg = _make_cfg(tmp_path)
    procs: list[_FakeProcess] = []
    cwds: list[str] = []
    pool = DaemonPool(cfg, spawn_fn=_spawn_recorder(procs, cwds))

    dm_main = await pool.ensure_running(main)
    dm_wt = await pool.ensure_running(worktree)
    dm_b = await pool.ensure_running(repo_b)

    assert dm_wt is dm_main
    assert dm_b is not dm_main
    assert len(procs) == 2
    assert cwds == [str(main.resolve()), str(repo_b.resolve())]
    assert dm_main.canonical_root == main.resolve()
    assert dm_b.canonical_root == repo_b.resolve()
    assert {"pw_0", "pw_1"} <= set(pool.all_secret_values())
    assert pool.info(main).port == 52000
    assert pool.info(worktree).port == 52000
    assert pool.info(repo_b).port == 52001
    assert len(pool.info_all()) == 2

    await pool.flush_manifest()
    manifest_path = owner_manifest_path(cfg.runtime_dir)
    manifest = read_owner_manifest(manifest_path)
    assert manifest is not None
    assert manifest.mcp_pid == os.getpid()
    assert {entry.canonical_root for entry in manifest.daemons} == {
        str(main.resolve()),
        str(repo_b.resolve()),
    }

    await pool.stop_all()
    await pool.flush_manifest()
    assert all(proc.terminated for proc in procs)
    assert pool.info(main).state == "stopped"
    assert pool.info_all() == []
    assert not manifest_path.exists()


@pytest.mark.asyncio
async def test_pool_cold_spawn_in_repo_b_does_not_block_repo_a(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch)
    _patch_daemon_spawning(monkeypatch)
    repo_a = _init_repo(tmp_path / "repo_a")
    repo_b = _init_repo(tmp_path / "repo_b")

    procs: list[_FakeProcess] = []
    slow_started = asyncio.Event()

    def fake_spawn(cmd: list[str], **kwargs: object) -> _FakeProcess:
        cwd = str(kwargs["cwd"])
        if cwd == str(repo_b.resolve()):
            proc = _FakeProcess(
                pid=3002,
                stdout_lines=[],
                stdout=_SlowStdout(
                    0.5,
                    [
                        "server listening on http://127.0.0.1:53002\n",
                        "server password pw_slow\n",
                    ],
                ),
            )
            slow_started.set()
        else:
            proc = _FakeProcess(
                pid=3001,
                stdout_lines=[
                    "server listening on http://127.0.0.1:53001\n",
                    "server password pw_fast\n",
                ],
            )
        procs.append(proc)
        return proc

    cfg = _make_cfg(tmp_path)
    pool = DaemonPool(cfg, spawn_fn=fake_spawn)

    task_b = asyncio.create_task(pool.ensure_running(repo_b))
    await slow_started.wait()
    await asyncio.sleep(0.05)
    assert not task_b.done()

    started = time.monotonic()
    dm_a = await pool.ensure_running(repo_a)
    elapsed = time.monotonic() - started
    assert dm_a.info().port == 53001
    assert elapsed < 0.4, f"repo_a spawn was blocked by repo_b cold start ({elapsed:.2f}s)"

    dm_b = await task_b
    assert dm_b.info().port == 53002
    await pool.stop_all()


@pytest.mark.asyncio
async def test_pool_refcounts_eviction_ttl_and_capacity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch, DELEGATION_DAEMON_IDLE_TTL_S=0)
    _patch_daemon_spawning(monkeypatch)
    repo_a = _init_repo(tmp_path / "repo_a")
    repo_b = _init_repo(tmp_path / "repo_b")

    cfg = _make_cfg(tmp_path)
    procs: list[_FakeProcess] = []
    cwds: list[str] = []
    pool = DaemonPool(cfg, spawn_fn=_spawn_recorder(procs, cwds))
    dm_a = await pool.ensure_running(repo_a)
    dm_b = await pool.ensure_running(repo_b)

    # TTL <= 0 disables TTL eviction even for long-idle daemons.
    dm_a._last_used_monotonic -= 10_000
    assert await pool.evict_idle() == 0
    assert dm_a.info().state == "ready"

    # Active and paused references both block forced eviction.
    pool.retain(dm_a)
    pool.retain(dm_b)
    assert await pool.evict_idle(force=True) == 0
    pool.release(dm_a)
    pool.release(dm_b)
    pool.retain_paused(dm_a)
    pool.retain_paused(dm_b)
    assert await pool.evict_idle(force=True) == 0
    pool.release_paused(dm_a)
    pool.release_paused(dm_b)

    # Forced eviction removes the least-recently-used idle daemon first.
    dm_a._last_used_monotonic = time.monotonic() - 100
    dm_b._last_used_monotonic = time.monotonic() - 10
    assert await pool.evict_idle(force=True, max_evictions=1) == 1
    assert procs[0].terminated and not procs[1].terminated
    assert pool.info(repo_a).state == "stopped"
    assert pool.info(repo_b).state == "ready"

    # acquire() context manager balances ref counts (and respawns the evicted repo on demand).
    async with pool.acquire(repo_a) as acquired:
        assert acquired.info().state == "ready"
        assert acquired.active_turns == 1
        assert pool.active_turns_total() == 1
    assert acquired.active_turns == 0
    assert pool.active_turns_total() == 0

    pool.retain(dm_b)
    assert await pool.wait_until_idle(timeout_s=0.05) is False
    pool.release(dm_b)
    assert await pool.wait_until_idle(timeout_s=0.05) is True

    await pool.stop_all()

    # Capacity: LRU-evict idle daemons when full; raise when all are active.
    _isolate_env(tmp_path, monkeypatch, DELEGATION_MAX_DAEMONS=1, DELEGATION_DAEMON_IDLE_TTL_S=1800)
    cfg_cap = _make_cfg(tmp_path)
    procs2: list[_FakeProcess] = []
    cwds2: list[str] = []
    pool_cap = DaemonPool(cfg_cap, spawn_fn=_spawn_recorder(procs2, cwds2))
    first = await pool_cap.ensure_running(repo_a)
    assert first.info().port == 52000
    second = await pool_cap.ensure_running(repo_b)
    assert second.info().port == 52001
    assert procs2[0].terminated
    assert len(pool_cap.info_all()) == 1

    pool_cap.retain(second)
    with pytest.raises(DaemonStartupError, match="capacity"):
        await pool_cap.ensure_running(repo_a)
    pool_cap.release(second)
    await pool_cap.stop_all()

    # TTL-based eviction when TTL > 0.
    _isolate_env(tmp_path, monkeypatch, DELEGATION_DAEMON_IDLE_TTL_S=10)
    cfg_ttl = _make_cfg(tmp_path)
    procs3: list[_FakeProcess] = []
    cwds3: list[str] = []
    pool_ttl = DaemonPool(cfg_ttl, spawn_fn=_spawn_recorder(procs3, cwds3))
    dm_ttl = await pool_ttl.ensure_running(repo_a)
    dm_ttl._last_used_monotonic = time.monotonic() - 20
    assert await pool_ttl.evict_idle() == 1
    assert procs3[0].terminated
    await pool_ttl.stop_all()


def test_owner_scoped_cleanup_protects_live_siblings_and_reaps_dead_owners(tmp_path: Path) -> None:
    runtime = tmp_path / "run"
    live = OwnerManifest(
        mcp_pid=111,
        started_at="live",
        daemons=(OwnerDaemonEntry(canonical_root="/live", opencode_pid=5001, port=1234),),
    )
    own = OwnerManifest(
        mcp_pid=os.getpid(),
        started_at="own",
        daemons=(OwnerDaemonEntry(canonical_root="/own", opencode_pid=5002, port=None),),
    )
    dead = OwnerManifest(
        mcp_pid=222,
        started_at="dead",
        daemons=(
            OwnerDaemonEntry(canonical_root="/dead", opencode_pid=5003, port=5555),
            OwnerDaemonEntry(canonical_root="/dead2", opencode_pid=5004, port=5556),
        ),
    )
    for manifest in (live, own, dead):
        write_owner_manifest(runtime, manifest)
    garbage = runtime / "mcp-333.json"
    garbage.write_text("{not-json", encoding="utf-8")

    terminated: list[int] = []
    reaped = cleanup_dead_owner_daemons(
        runtime,
        is_pid_alive_fn=lambda pid: pid == 111,
        is_opencode_pid_alive_fn=lambda pid: pid in {5001, 5002, 5003, 5004},
        terminate_fn=terminated.append,
    )

    assert terminated == [5003, 5004]
    assert sorted(reaped) == [5003, 5004]
    assert owner_manifest_path(runtime, 111).is_file()
    assert owner_manifest_path(runtime, os.getpid()).is_file()
    assert not owner_manifest_path(runtime, 222).exists()
    assert not garbage.exists()
    assert is_pid_alive(os.getpid()) is True
    assert is_pid_alive(0) is False
    assert is_pid_alive(-5) is False


@pytest.mark.asyncio
async def test_http_client_injects_directory_header_location_body_and_connection_limits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch)
    cfg = _make_cfg(tmp_path)
    creds = EphemeralCredentials()
    creds.set_password("pw_header")
    mgr = DaemonManager(cfg, creds)
    mgr._port = 55555

    async def noop_ensure(directory: Path | None = None, *, verify_health: bool = True) -> Any:
        return mgr.info()

    mgr.ensure_running = noop_ensure  # type: ignore[method-assign]

    special = tmp_path / "my repo#1"
    special.mkdir()
    expected_header = quote(str(special.resolve()), safe="")
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/api/event":
            return httpx.Response(
                200,
                content=b'data: {"type":"server.connected","data":{}}\n\n',
                headers={"Content-Type": "text/event-stream"},
            )
        if request.url.path == "/api/session" and request.method == "POST":
            return httpx.Response(200, json={"data": {"id": "ses_hdr1"}})
        return httpx.Response(200, json={"data": {"id": "ses_hdr1"}})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    await client.create_session(title="hdr", directory=special)
    await client.get_session("ses_hdr1", directory=special)
    _ = [event async for event in client.stream_events(directory=special)]

    assert len(seen) == 3
    for request in seen:
        assert request.headers["x-opencode-directory"] == expected_header
        assert " " not in request.headers["x-opencode-directory"]
        assert request.headers["Authorization"] == creds.auth_header()

    create_body = json.loads(seen[0].content.decode("utf-8"))
    assert create_body["location"] == {"directory": str(special.resolve())}

    http_client = client._get_client()
    assert http_client._transport is not None
    await client.close()

    # Default transport (no MockTransport) uses the expanded 100/40 connection limits.
    default_client = OpenCodeClient(mgr)
    default_pool = default_client._get_client()._transport._pool  # type: ignore[attr-defined]
    assert default_pool._max_connections == 100
    assert default_pool._max_keepalive_connections == 40
    await default_client.close()


@pytest.mark.asyncio
async def test_pool_routes_concurrent_requests_to_per_repo_daemons(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch)
    _patch_daemon_spawning(monkeypatch)
    repo_a = _init_repo(tmp_path / "repo_a")
    repo_b = _init_repo(tmp_path / "repo_b")
    cfg = _make_cfg(tmp_path)

    procs: list[_FakeProcess] = []
    cwds: list[str] = []
    cwd_to_port: dict[str, int] = {}

    def fake_spawn(cmd: list[str], **kwargs: object) -> _FakeProcess:
        idx = len(procs)
        port = 52000 + idx
        proc = _FakeProcess(
            pid=2000 + idx,
            stdout_lines=[
                f"server listening on http://127.0.0.1:{port}\n",
                f"server password pw_{idx}\n",
            ],
        )
        procs.append(proc)
        cwd = str(kwargs["cwd"])
        cwds.append(cwd)
        cwd_to_port[cwd] = port
        return proc

    pool = DaemonPool(cfg, spawn_fn=fake_spawn)
    requests_seen: list[tuple[str, int | None, str, str, dict[str, Any] | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        requests_seen.append(
            (
                request.url.path,
                request.url.port,
                request.headers.get("x-opencode-directory", ""),
                request.headers.get("Authorization", ""),
                body,
            )
        )
        if request.url.path == "/api/session" and request.method == "POST":
            return httpx.Response(200, json={"data": {"id": "ses_new"}})
        return httpx.Response(200, json={"data": {"id": "ses_x"}})

    client = OpenCodeClient(pool, transport=httpx.MockTransport(handler))
    await asyncio.gather(
        client.create_session(title="a", directory=repo_a),
        client.create_session(title="b", directory=repo_b),
        client.get_session("ses_x", directory=repo_a),
    )

    port_a = cwd_to_port[str(repo_a.resolve())]
    port_b = cwd_to_port[str(repo_b.resolve())]
    assert port_a != port_b
    header_a = quote(str(repo_a.resolve()), safe="")
    header_b = quote(str(repo_b.resolve()), safe="")

    for path, port, header, _auth, body in requests_seen:
        if path == "/api/session":
            location = body["location"]["directory"] if body else ""
            if location == str(repo_a.resolve()):
                assert port == port_a
                assert header == header_a
            else:
                assert location == str(repo_b.resolve())
                assert port == port_b
                assert header == header_b
        else:
            assert port == port_a
            assert header == header_a

    assert all(dm.active_turns == 0 for dm in pool._daemons.values())
    await client.close()
    await pool.stop_all()


async def _tool_names(server: Any) -> list[str]:
    return [tool.name for tool in await server.list_tools()]


@pytest.mark.asyncio
async def test_session_disable_hides_tools_drains_then_stops_pool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch)
    cfg = _make_cfg(tmp_path)
    server = create_server(cfg)

    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        order: list[Any] = []

        async def fake_wait(timeout_s: float | None = None, *, poll_interval_s: float = 0.05) -> bool:
            order.append("drain")
            order.append(("tools_during_drain", tuple(await _tool_names(server))))
            return True

        async def fake_stop_all() -> None:
            order.append("stop")
            order.append(("tools_at_stop", tuple(await _tool_names(server))))

        app.daemon.wait_until_idle = fake_wait  # type: ignore[method-assign]
        app.daemon.stop_all = fake_stop_all  # type: ignore[method-assign]

        res = await server.call_tool("opencode_server_control", {"action": "disable"})
        assert res.is_error is False  # type: ignore[union-attr]
        payload = res.structured_content  # type: ignore[union-attr]
        assert payload["delegator_enabled"] is False
        assert payload["daemons"] == []
        assert order == [
            "drain",
            ("tools_during_drain", ("opencode_server_control",)),
            "stop",
            ("tools_at_stop", ("opencode_server_control",)),
        ]
        # Session-scoped disable must not persist to the shared state file.
        assert cfg.state_file.exists() is False


@pytest.mark.asyncio
async def test_global_disable_persists_and_watcher_drains_before_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch)
    cfg = _make_cfg(tmp_path)
    server = create_server(cfg)

    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        order: list[str] = []

        async def fake_wait(timeout_s: float | None = None, *, poll_interval_s: float = 0.05) -> bool:
            order.append("drain")
            assert await _tool_names(server) == ["opencode_server_control"]
            return True

        async def fake_stop_all() -> None:
            order.append("stop")

        app.daemon.wait_until_idle = fake_wait  # type: ignore[method-assign]
        app.daemon.stop_all = fake_stop_all  # type: ignore[method-assign]

        res = await server.call_tool(
            "opencode_server_control", {"action": "disable", "scope": "global"}
        )
        assert res.is_error is False  # type: ignore[union-attr]
        assert res.structured_content["delegator_enabled"] is False  # type: ignore[union-attr]
        assert order == ["drain", "stop"]
        assert json.loads(cfg.state_file.read_text(encoding="utf-8")) == {"enabled": False}
        assert await _tool_names(server) == ["opencode_server_control"]

    # Watcher-driven global disable on a fresh enabled server.
    _isolate_env(tmp_path / "watch", monkeypatch)
    cfg2 = _make_cfg(tmp_path / "watch")
    server2 = create_server(cfg2)
    async with server2._lowlevel_server.lifespan(server2._lowlevel_server) as app2:  # type: ignore[attr-defined]
        order2: list[str] = []

        async def fake_wait2(timeout_s: float | None = None, *, poll_interval_s: float = 0.05) -> bool:
            order2.append("drain")
            return True

        async def fake_stop_all2() -> None:
            order2.append("stop")

        app2.daemon.wait_until_idle = fake_wait2  # type: ignore[method-assign]
        app2.daemon.stop_all = fake_stop_all2  # type: ignore[method-assign]

        from agy_opencode_mcp.state import write_delegator_enabled

        write_delegator_enabled(cfg2.state_file, False)
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and order2 != ["drain", "stop"]:
            await asyncio.sleep(0.05)
        assert order2 == ["drain", "stop"]
        assert await _tool_names(server2) == ["opencode_server_control"]


@pytest.mark.asyncio
async def test_concurrent_ensure_running_respects_max_daemons(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch, DELEGATION_MAX_DAEMONS=1)
    _patch_daemon_spawning(monkeypatch)
    repo_a = _init_repo(tmp_path / "repo_a")
    repo_b = _init_repo(tmp_path / "repo_b")
    repo_c = _init_repo(tmp_path / "repo_c")
    cfg = _make_cfg(tmp_path)
    assert cfg.max_daemons == 1

    procs: list[_FakeProcess] = []

    def slow_spawn(cmd: list[str], **kwargs: object) -> _FakeProcess:
        idx = len(procs)
        port = 52100 + idx
        proc = _FakeProcess(
            pid=2100 + idx,
            stdout_lines=[],
            stdout=_SlowStdout(
                0.25,
                [
                    f"server listening on http://127.0.0.1:{port}\n",
                    f"server password pw_slow_{idx}\n",
                ],
            ),
        )
        procs.append(proc)
        return proc

    pool = DaemonPool(cfg, spawn_fn=slow_spawn)
    first = await pool.ensure_running(repo_a)
    assert first.info().state == "ready"
    assert len(pool._daemons) == 1

    # Two concurrent cold-repo requests race for the single slot; exactly one must win.
    results = await asyncio.gather(
        pool.ensure_running(repo_b),
        pool.ensure_running(repo_c),
        return_exceptions=True,
    )
    successes = [item for item in results if isinstance(item, DaemonManager)]
    failures = [item for item in results if isinstance(item, DaemonStartupError)]
    assert len(successes) == 1
    assert len(failures) == 1
    assert "capacity" in str(failures[0])
    assert len(pool._daemons) <= cfg.max_daemons
    assert first.info().state == "stopped"
    await pool.stop_all()


@pytest.mark.asyncio
async def test_evict_idle_does_not_stop_concurrently_acquired_daemon(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch, DELEGATION_DAEMON_IDLE_TTL_S=0)
    _patch_daemon_spawning(monkeypatch)
    repo = _init_repo(tmp_path / "repo_a")
    cfg = _make_cfg(tmp_path)
    procs: list[_FakeProcess] = []
    cwds: list[str] = []
    pool = DaemonPool(cfg, spawn_fn=_spawn_recorder(procs, cwds))
    dm_old = await pool.ensure_running(repo)
    assert dm_old.info().state == "ready"

    stop_started = asyncio.Event()
    allow_stop = asyncio.Event()
    orig_stop = dm_old.stop

    async def slow_stop() -> None:
        stop_started.set()
        await allow_stop.wait()
        await orig_stop()

    dm_old.stop = slow_stop  # type: ignore[method-assign]

    evict_task = asyncio.create_task(pool.evict_idle(force=True))
    await stop_started.wait()

    # While the evicted daemon is stopping, a concurrent acquire must get a fresh live handle.
    async with pool.acquire(repo) as acquired:
        assert acquired is not dm_old
        assert acquired.info().state == "ready"
        assert acquired.active_turns == 1
        allow_stop.set()
        assert await evict_task == 1
        assert dm_old.info().state == "stopped"
        assert acquired.info().state == "ready"

    assert acquired.active_turns == 0
    assert len(pool._daemons) == 1
    await pool.stop_all()


@pytest.mark.asyncio
async def test_spawn_notifies_state_change_and_manifest_before_probe_completes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch)
    _patch_daemon_spawning(monkeypatch)
    repo = _init_repo(tmp_path / "repo_a")
    cfg = _make_cfg(tmp_path)
    procs: list[_FakeProcess] = []
    states: list[tuple[str, int | None]] = []

    def slow_spawn(cmd: list[str], **kwargs: object) -> _FakeProcess:
        proc = _FakeProcess(
            pid=4321,
            stdout_lines=[],
            stdout=_SlowStdout(
                0.2,
                [
                    "server listening on http://127.0.0.1:52099\n",
                    "server password pw_slow\n",
                ],
            ),
        )
        procs.append(proc)
        return proc

    pool = DaemonPool(cfg, spawn_fn=slow_spawn)
    orig_make = pool._make_manager

    def recording_make(key: Path) -> DaemonManager:
        dm = orig_make(key)
        orig_callback = dm._on_state_change

        def callback(manager: DaemonManager) -> Any:
            states.append((manager.state.value, manager.info().pid))
            if orig_callback is not None:
                return orig_callback(manager)
            return None

        dm._on_state_change = callback
        return dm

    pool._make_manager = recording_make  # type: ignore[method-assign]

    task = asyncio.create_task(pool.ensure_running(repo))
    deadline = time.monotonic() + 2.0
    while not procs and time.monotonic() < deadline:
        await asyncio.sleep(0.01)
    assert procs, "spawn did not start"
    await asyncio.sleep(0.05)
    await pool.flush_manifest()

    manifest = read_owner_manifest(owner_manifest_path(cfg.runtime_dir))
    assert manifest is not None
    assert any(entry.opencode_pid == 4321 for entry in manifest.daemons)
    assert ("spawning", 4321) in states

    dm = await task
    assert dm.info().state == "ready"
    await pool.stop_all()


@pytest.mark.asyncio
async def test_disable_returns_post_stop_status_and_stops_pooled_daemon(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_env(tmp_path, monkeypatch)
    _patch_daemon_spawning(monkeypatch)
    repo = _init_repo(tmp_path / "repo_a")
    cfg = _make_cfg(tmp_path)
    server = create_server(cfg)
    procs: list[_FakeProcess] = []
    cwds: list[str] = []

    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        app.daemon._spawn_fn = _spawn_recorder(procs, cwds)  # type: ignore[attr-defined]
        dm = await app.daemon.ensure_running(repo)
        assert dm.info().state == "ready"
        assert len(procs) == 1

        res = await server.call_tool(
            "opencode_server_control",
            {"action": "disable", "directory": str(repo)},
        )
        assert res.is_error is False  # type: ignore[union-attr]
        payload = res.structured_content  # type: ignore[union-attr]
        assert payload["delegator_enabled"] is False
        assert payload["daemon"]["state"] == "stopped"
        assert payload["daemon"]["pid"] is None
        assert payload["daemons"] == []
        assert procs[0].terminated
        assert app.daemon.info_all() == []


def test_windows_tasklist_csv_parsing_and_timeout_fail_safe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import agy_opencode_mcp.state as state_mod

    runtime = tmp_path / "run"
    write_owner_manifest(
        runtime,
        OwnerManifest(
            mcp_pid=222,
            started_at="dead",
            daemons=(OwnerDaemonEntry(canonical_root="/dead", opencode_pid=5003, port=5555),),
        ),
    )
    monkeypatch.setattr(state_mod.os, "name", "nt")
    calls: list[list[str]] = []

    def csv_run(cmd: list[str], **kwargs: Any) -> Any:
        calls.append(list(cmd))
        pid = cmd[cmd.index("/FI") + 1].split()[-1]
        if pid == "4242":
            return SimpleNamespace(
                returncode=0,
                stdout='"opencode.exe","4242","Console","1","12,345 K"\n',
                stderr="",
            )
        if pid == "42420":
            return SimpleNamespace(
                returncode=0,
                stdout='"opencode.exe","42420","Console","1","1 K"\n',
                stderr="",
            )
        return SimpleNamespace(
            returncode=0,
            stdout="INFO: No tasks are running which match the specified criteria.\n",
            stderr="",
        )

    monkeypatch.setattr(state_mod.subprocess, "run", csv_run)
    assert state_mod.is_pid_alive(4242) is True
    assert state_mod.is_pid_alive(42420) is True
    assert state_mod.is_pid_alive(9999) is False
    assert state_mod.is_opencode_pid_alive(4242) is True
    assert state_mod.is_opencode_pid_alive(42420) is True
    assert state_mod.is_opencode_pid_alive(9999) is False
    assert any("/FO" in command for command in calls)

    def timeout_run(cmd: list[str], **kwargs: Any) -> Any:
        raise subprocess.TimeoutExpired(cmd=cmd, timeout=3)

    monkeypatch.setattr(state_mod.subprocess, "run", timeout_run)
    assert state_mod.is_pid_alive(222) is True  # fail safe: unknown liveness must not trigger reaping
    terminated: list[int] = []
    reaped = cleanup_dead_owner_daemons(
        runtime,
        is_opencode_pid_alive_fn=lambda pid: True,
        terminate_fn=terminated.append,
    )
    assert reaped == []
    assert terminated == []
    assert owner_manifest_path(runtime, 222).is_file()

    def oserror_run(cmd: list[str], **kwargs: Any) -> Any:
        raise OSError("tasklist unavailable")

    monkeypatch.setattr(state_mod.subprocess, "run", oserror_run)
    assert state_mod.is_pid_alive(222) is True
    assert (
        cleanup_dead_owner_daemons(
            runtime,
            is_opencode_pid_alive_fn=lambda pid: True,
            terminate_fn=terminated.append,
        )
        == []
    )
    assert owner_manifest_path(runtime, 222).is_file()
