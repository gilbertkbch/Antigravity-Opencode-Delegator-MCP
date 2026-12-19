"""Gate 0 live smoke check: one `opencode serve` across multiple repos and worktrees.

Verifies how the installed OpenCode v2 binary routes location-scoped requests:
- `POST /api/session` uses body `location.directory` (header alone is ignored)
- `GET /api/session/{id}` resolves globally by session ID
- `GET /api/model` honors the percent-encoded `x-opencode-directory` header
- `/api/session/{id}/shell` writes files in the session's own location
- `/api/event` is one global stream carrying `location.directory` per event
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
import urllib.parse
from pathlib import Path

import httpx
import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.daemon.manager import DaemonManager, DaemonStartupError, resolve_opencode_binary


def _make_repo(path: Path, name: str) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q"], cwd=path, check=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=path, check=True)
    subprocess.run(["git", "config", "user.name", "T"], cwd=path, check=True)
    (path / "README.md").write_text(f"# {name}\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=path, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=path, check=True)
    return path


def _quote(path: Path) -> str:
    return urllib.parse.quote(str(path.resolve()), safe="")


def _write_command() -> str:
    if os.name == "nt":
        return "Set-Content -Path gate0_write.txt -Value 'gate0-ok'"
    return "printf 'gate0-ok' > gate0_write.txt"


@pytest.mark.asyncio
async def test_gate0_one_serve_routes_multiple_repos_and_worktree(tmp_path: Path) -> None:
    try:
        resolve_opencode_binary()
    except DaemonStartupError:
        pytest.skip("opencode CLI not installed")

    repo_a = _make_repo(tmp_path / "repo_a", "repo_a")
    repo_b = _make_repo(tmp_path / "repo_b", "repo_b")
    worktree = tmp_path / "wt_a"
    subprocess.run(
        ["git", "worktree", "add", "-q", "-b", "gate0-lane", str(worktree), "HEAD"],
        cwd=repo_a,
        check=True,
    )

    cfg = ServerConfig.from_env(repo_a)
    dm = DaemonManager(cfg)
    try:
        info = await dm.ensure_running(repo_a)
        assert info.state == "ready"
        base = dm.base_url
        auth = {"Authorization": dm.credentials.auth_header()}

        def headers_for(target: Path) -> dict[str, str]:
            return {**auth, "x-opencode-directory": _quote(target)}

        async with httpx.AsyncClient(timeout=30.0) as http:
            # 1. Header-only session create falls back to the server cwd (repo_a).
            header_only = await http.post(
                f"{base}/api/session",
                headers=headers_for(repo_b),
                json={"title": "header-only"},
            )
            assert header_only.status_code == 200
            header_only_loc = Path(header_only.json()["data"]["location"]["directory"]).resolve()
            assert header_only_loc == repo_a.resolve()

            # 2. Body `location.directory` (raw absolute path) routes the session correctly.
            created_b = await http.post(
                f"{base}/api/session",
                headers=headers_for(repo_b),
                json={"title": "repo-b", "location": {"directory": str(repo_b.resolve())}},
            )
            assert created_b.status_code == 200
            sid_b = created_b.json()["data"]["id"]
            assert Path(created_b.json()["data"]["location"]["directory"]).resolve() == repo_b.resolve()

            created_wt = await http.post(
                f"{base}/api/session",
                headers=headers_for(worktree),
                json={"title": "worktree", "location": {"directory": str(worktree.resolve())}},
            )
            assert created_wt.status_code == 200
            sid_wt = created_wt.json()["data"]["id"]
            assert Path(created_wt.json()["data"]["location"]["directory"]).resolve() == worktree.resolve()

            # 3. GET /api/session/{id} resolves globally (matching or mismatched header).
            for sid, expected in ((sid_b, repo_b), (sid_wt, worktree)):
                same = await http.get(f"{base}/api/session/{sid}", headers=headers_for(expected))
                assert same.status_code == 200
                assert Path(same.json()["data"]["location"]["directory"]).resolve() == expected.resolve()
                other = await http.get(f"{base}/api/session/{sid}", headers=headers_for(repo_a))
                assert other.status_code == 200

            # 4. GET /api/model honors the percent-encoded header (allow project warm-up).
            model_data: list[object] = []
            model_loc: Path | None = None
            for _ in range(20):
                models = await http.get(f"{base}/api/model", headers=headers_for(repo_b))
                assert models.status_code == 200
                payload = models.json()
                model_loc = Path(payload["location"]["directory"]).resolve()
                model_data = payload.get("data", [])
                if model_data:
                    break
                await asyncio.sleep(0.25)
            assert model_loc == repo_b.resolve()
            assert isinstance(model_data, list)

            # 5. File tool write via shell lands in the session's own location only.
            for sid, target in ((sid_b, repo_b), (sid_wt, worktree)):
                shell = await http.post(
                    f"{base}/api/session/{sid}/shell",
                    headers=headers_for(target),
                    json={"command": _write_command()},
                )
                assert shell.status_code == 204
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline and not (target / "gate0_write.txt").exists():
                    await asyncio.sleep(0.2)
                assert (target / "gate0_write.txt").read_text(encoding="utf-8-sig").strip() == "gate0-ok"
            assert not (repo_a / "gate0_write.txt").exists()

            # 6. A single /api/event stream carries events for sessions across locations.
            events: list[dict[str, object]] = []
            stop = asyncio.Event()

            async def consume_events() -> None:
                try:
                    async with http.stream(
                        "GET",
                        f"{base}/api/event",
                        headers={**auth, "Accept": "text/event-stream"},
                        timeout=httpx.Timeout(None, connect=5.0),
                    ) as resp:
                        assert resp.status_code == 200
                        async for line in resp.aiter_lines():
                            if stop.is_set():
                                break
                            if line.startswith("data:"):
                                parsed = json.loads(line[5:].strip())
                                if isinstance(parsed, dict):
                                    events.append(parsed)
                except (httpx.HTTPError, asyncio.CancelledError):
                    pass

            reader = asyncio.create_task(consume_events())
            try:
                await asyncio.sleep(0.5)
                shell_wt = await http.post(
                    f"{base}/api/session/{sid_wt}/shell",
                    headers=headers_for(worktree),
                    json={"command": _write_command()},
                )
                assert shell_wt.status_code == 204
                deadline = time.monotonic() + 8.0
                while time.monotonic() < deadline:
                    if any(
                        isinstance(evt.get("data"), dict)
                        and evt["data"].get("sessionID") == sid_wt
                        and evt.get("type") == "session.shell.ended"
                        for evt in events
                    ):
                        break
                    await asyncio.sleep(0.2)
            finally:
                stop.set()
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)

            shell_events = [
                evt
                for evt in events
                if isinstance(evt.get("data"), dict) and evt["data"].get("sessionID") == sid_wt
            ]
            assert shell_events, f"no session events observed on /api/event: {[e.get('type') for e in events]}"
            assert all("location" in evt for evt in shell_events)
            assert any(
                Path(str(evt["location"]["directory"])).resolve() == worktree.resolve()
                for evt in shell_events
                if isinstance(evt.get("location"), dict)
            )
    finally:
        await dm.stop()
