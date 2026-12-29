"""End-to-end CLI flows against a real daemon subprocess and fake peers.

The CLI runs as a real OS process (piped stdin for protected credential
entry); the daemon is spawned detached by ``daemon start`` exactly as in
production. The fake binary is intentionally not a qualified provider
build: the runtime-start failure path must produce the honest typed
diagnostic, never a silent success (TC-12/TC-28 + honest limits).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from okto_nexus_connector.daemon import manager
from okto_nexus_connector.daemon.lock import InstanceLock, wait_for_readiness
from okto_nexus_connector.platform import paths
from okto_nexus_connector.storage.state_store import StateStore

from tests.fakes.http_peer import FakeAgent, FakeBinding, FakeNexusHTTPPeer

KEY = "nxs_e2e_key"
SERVER_ID = "srv_fake"
AGENT = "ag_e2e"

def _env(root: Path) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items()
           if key not in {"PYTHONPATH", "PYTHONHOME"}}
    env["OKTO_NEXUS_CONNECTOR_STATE"] = str(root)
    env["OKTO_NEXUS_CONNECTOR_VAULT"] = "file"
    return env


async def run_cli(root: Path, *args: str, stdin: str = "") -> subprocess.CompletedProcess:
    """Run the real CLI process without blocking the test event loop
    (the fake peers serve on that loop)."""
    command = [sys.executable, "-I", "-m", "okto_nexus_connector.cli.main",
               "--state-dir", str(root), *args]
    process = await asyncio.create_subprocess_exec(
        *command,
        cwd=root, env=_env(root), stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    stdout, stderr = await asyncio.wait_for(
        process.communicate(stdin.encode()), timeout=120)
    return subprocess.CompletedProcess(
        args=command, returncode=process.returncode,
        stdout=stdout, stderr=stderr)


@pytest.fixture
async def fake_server():
    peer = FakeNexusHTTPPeer(server_id=SERVER_ID)
    peer.add_agent(FakeAgent(agent_id=AGENT, key=KEY, server_id=SERVER_ID))
    url = await peer.start()
    yield peer, url
    await peer.stop()


@pytest.fixture
async def foreground_supervisor():
    processes = []

    async def start(root):
        process = subprocess.Popen(
            [sys.executable, "-I", "-m", "okto_nexus_connector.cli.main",
             "--state-dir", str(root), "daemon", "run"], cwd=root, env=_env(root),
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0)
        processes.append((root, process))
        await asyncio.to_thread(wait_for_readiness, InstanceLock(paths.pid_dir(root)), timeout=45)

    try:
        yield start
    finally:
        for root, process in processes:
            await asyncio.to_thread(manager.stop, root, timeout=10)
            if process.poll() is None:
                process.kill()
            await asyncio.to_thread(process.wait, timeout=10)


async def test_cli_identity_connect_and_daemon(tmp_path: Path, fake_server, foreground_supervisor):
    peer, url = fake_server
    root = paths.state_dir(tmp_path)
    project = root / "project"
    project.mkdir(parents=True, exist_ok=True)
    binary = root / "fake-codex.exe"
    binary.write_bytes(b"e2e synthetic binary")
    binary.chmod(binary.stat().st_mode | 0o100)

    # 1. identity add via protected stdin entry. File storage needs its own
    # approval first, so the key is never read before that decision.
    add = ("--json", "identity", "add", "--server", url, "--agent", AGENT,
           "--alias", "work", "--credential-stdin")
    result = await run_cli(root, *add, stdin=f"{KEY}\n")
    assert result.returncode != 0
    assert json.loads(result.stdout)["error"]["code"] == "APPROVAL_REQUIRED"
    StateStore(paths.state_file(root)).update(
        lambda state: state.preferences.update({"vault.fallback_file.approved": True}))
    result = await run_cli(root, *add, stdin=f"{KEY}\n")
    assert result.returncode == 0, result.stdout
    payload = json.loads(result.stdout)
    assert payload["agent_id"] == AGENT and payload["created"] is True

    # idempotent re-import (same key, same alias)
    result = await run_cli(root, "--json", "identity", "add", "--server", url,
                           "--agent", AGENT, "--alias", "work",
                           "--credential-stdin", stdin=f"{KEY}\n")
    assert result.returncode == 0
    assert json.loads(result.stdout)["created"] is False

    # wrong hint aborts (TC-04)
    result = await run_cli(root, "--json", "identity", "add", "--server", url,
                           "--agent", "ag_other", "--alias", "other",
                           "--credential-stdin", stdin=f"{KEY}\n")
    assert result.returncode != 0
    error = json.loads(result.stdout)["error"]
    assert error["code"] == "AGENT_ID_MISMATCH"
    assert KEY.encode() not in result.stderr  # secret never echoed

    # 2. identity list/show
    result = await run_cli(root, "--json", "identity", "list")
    listing = json.loads(result.stdout)
    assert [i["alias"] for i in listing["identities"]] == ["work"]
    result = await run_cli(root, "--json", "identity", "show", "work")
    assert json.loads(result.stdout)["identity"]["agent_id"] == AGENT

    # R4 connect is interactive. Do not regress to the fake peer's obsolete
    # executor/workspace_hint binding contract in automation mode.
    result = await run_cli(root, "--json", "--non-interactive", "connect",
        "--server", url, "--agent", AGENT, "--alias", "work")
    assert result.returncode != 0
    error = json.loads(result.stdout)["error"]
    assert error["code"] == "VALIDATION_ERROR"
    assert "interactive R4" in error["message"]
    assert not peer.bindings

    await foreground_supervisor(root)
    result = await run_cli(root, "--json", "daemon", "status")
    assert json.loads(result.stdout)["running"] is True

    # 6. doctor runs layered diagnostics without side effects
    result = await run_cli(root, "--json", "doctor")
    assert result.returncode == 0
    checks = json.loads(result.stdout)["checks"]
    layers = {c["layer"] for c in checks}
    assert {"environment", "core", "vault", "daemon"} <= layers

    # 7. daemon stop drains and exits
    result = await run_cli(root, "--json", "daemon", "stop")
    stopped = json.loads(result.stdout)
    assert stopped["stopped"] is True
    deadline = time.monotonic() + 30
    lock = InstanceLock(paths.pid_dir(root))
    while time.monotonic() < deadline and lock.live_owner() is not None:
        await asyncio.sleep(0.2)
    assert lock.live_owner() is None


async def test_cli_mcp_config_plan_and_apply(tmp_path: Path, fake_server):
    peer, url = fake_server
    root = paths.state_dir(tmp_path)
    result = await run_cli(root, "--json", "mcp-config", "plan", "--server",
                           url + "/mcp",
                           "--harness", "claude_stream",
                           "--capability-ref", "mcp-cap:rs_1")
    assert result.returncode == 0, result.stderr
    plan = json.loads(result.stdout)
    assert plan["transport"].startswith("direct-http")
    assert plan["requires_daemon"] is False

    # Pi gets the unsupported-transport diagnostic, no stdio fallback
    result = await run_cli(root, "--json", "mcp-config", "plan", "--server",
                           url + "/mcp",
                           "--harness", "pi_rpc",
                           "--capability-ref", "mcp-cap:rs_2")
    assert result.returncode != 0
    assert b"CAPABILITY_UNSUPPORTED" in result.stdout

    # apply composes with third-party entries (backup + ownership)
    target = root / "claude-settings.json"
    target.write_text(json.dumps({
        "mcpServers": {"other": {"type": "http",
                                 "url": "https://elsewhere/route"}}}))
    result = await run_cli(root, "--json", "mcp-config", "apply", "--server",
                           url + "/mcp",
                           "--harness", "claude_stream",
                           "--capability-ref", "mcp-cap:rs_1",
                           "--file", str(target), stdin="y\n")
    assert result.returncode == 0, result.stderr
    document = json.loads(target.read_text())
    assert document["mcpServers"]["other"]["url"] == \
        "https://elsewhere/route"
    assert document["mcpServers"]["nexus"]["url"] == url + "/v1/..." \
        or document["mcpServers"]["nexus"]["url"].startswith(
            url)  # direct to the Server

    # removal keeps third parties
    result = await run_cli(root, "--json", "mcp-config", "remove",
                           "--harness", "claude_stream", "--file", str(target))
    assert result.returncode == 0
    document = json.loads(target.read_text())
    assert "nexus" not in document["mcpServers"]
    assert "other" in document["mcpServers"]


async def test_cli_discover_and_doctor_fresh(tmp_path: Path):
    root = paths.state_dir(tmp_path)
    result = await run_cli(root, "--json", "discover")
    assert result.returncode == 0
    payload = json.loads(result.stdout)
    assert "candidates" in payload
    result = await run_cli(root, "--json", "doctor")
    assert result.returncode == 0
    summary = json.loads(result.stdout)["summary"]
    assert summary["version"]
