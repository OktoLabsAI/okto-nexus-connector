"""A Nexus on another computer uses the harnesses of this one, and what a lost connection changes here."""

import asyncio
import contextlib
import json
import os
import sys

import pytest

if os.name != "posix":
    pytest.skip("A console needs a POSIX system.", allow_module_level=True)

from nexus_connector_core.console import link as link_module
from nexus_connector_core.console.errors import ConsoleError
from nexus_connector_core.console.harness import Launch
from nexus_connector_core.console.pairing import digest

from okto_nexus_connector.links import gateway, service
from okto_nexus_connector.links.store import LinkStore, NexusLink
from tests.fakes.nexus_port import FakeNexus, make_certificate

SESSION = "0b1f8c1e-6f0e-4b53-9d2a-0f3f0c1a7a11"
HARNESS = """#!{python}
import json, os, pathlib, sys, time, urllib.request
if sys.argv[1:] == ["--version"]: print("2.1.358 (Claude Code)"); sys.exit(0)
if sys.argv[1] == "--print":  # It works until the file is there, and then it uses a tool.
    wait = pathlib.Path(sys.stdin.read())
    wait.with_suffix(".runs").open("a").write("one ")
    while not wait.exists(): time.sleep(0.02)
    ask = urllib.request.Request(os.environ["OKTO_CONSOLE_URL"], json.dumps(dict(jsonrpc="2.0", id=7, method="tools/call")).encode(),
                                 dict([("X-Api-Key", os.environ["OKTO_CONSOLE_KEY"])]))
    said = urllib.request.build_opener(urllib.request.ProxyHandler(dict())).open(ask).read().decode()
    print(json.dumps(dict(type="result", is_error=False, result=said))); sys.exit(0)
print("READY " + os.environ["OKTO_CONSOLE_URL"] + " " + os.environ["OKTO_CONSOLE_KEY"], flush=True)
for line in sys.stdin: print("SAID " + line.strip(), flush=True)
"""


async def until(check, seconds=8):
    async with asyncio.timeout(seconds):
        while not (value := check()):
            await asyncio.sleep(0.02)
        return value


@pytest.fixture
async def nexus(tmp_path):
    server = await FakeNexus(make_certificate(tmp_path / "nexus.pem")).start()
    yield server
    await server.stop()


@pytest.fixture
async def links(tmp_path, monkeypatch, nexus):
    program = tmp_path / "bin" / "claude"
    program.parent.mkdir()
    program.write_text(HARNESS.replace("{python}", sys.executable))
    program.chmod(0o755)
    monkeypatch.setenv("PATH", f"{program.parent}:/usr/bin:/bin")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
    root = tmp_path / "state"
    LinkStore(root).save(NexusLink("one", "127.0.0.1", nexus.port, nexus.fingerprint, "token", "studio", allowed=True))
    nexus.tokens[digest("token")] = "studio"
    found = service.LinkService(root)
    found.root = root
    await found.reload()
    yield found
    await found.shutdown()


def state(links):
    [found] = links.status()
    return found


async def terminal(nexus, tmp_path):
    await nexus.host.open(Launch(agent_id="builder", harness="claude_code", folder=str(tmp_path), session=SESSION, tools=True),
                          columns=80, rows=24)
    viewer = nexus.host.attach("builder")
    return viewer, await seen(viewer, "READY")


async def seen(viewer, text):
    output = b""
    async with asyncio.timeout(8):
        while text.encode() not in output or not output.endswith(b"\n"):
            item = await viewer.read()
            output += item if isinstance(item, bytes) else b""
    return output.decode()


async def test_the_terminal_and_its_tools_survive_a_new_nexus_process(links, nexus, tmp_path):
    await until(lambda: state(links)["state"] == "connected")
    _, ready = await terminal(nexus, tmp_path)
    _, address, key = ready.split()[-3:]
    assert state(links)["terminals"] == 1
    await nexus.stop()
    await until(lambda: state(links)["state"] == "waiting")
    # A tool of the agent waits for Nexus, and the harness sees that the call is alive.
    asking = asyncio.create_task(post(address, key, {"id": 7, "method": "tools/call"}))
    await asyncio.sleep(0.3)
    again = FakeNexus((nexus.pem, nexus.fingerprint), nexus.port)
    again.tokens = nexus.tokens
    await again.start()
    try:
        await until(lambda: state(links)["state"] == "connected")
        await until(lambda: again.host.running())
        assert '"ok": true' in (await asking)[1] and again.calls[0]["agent_id"] == "builder"
        viewer = again.host.attach("builder")
        assert "READY" in await seen(viewer, "READY")
        viewer.write(b"still here\n")
        await seen(viewer, "SAID still here")
    finally:
        await again.stop()


async def test_a_lost_connection_returns_almost_at_once(links, nexus):
    await until(lambda: state(links)["state"] == "connected")
    before = len(nexus.hellos)
    nexus.host.peer.drop()
    await until(lambda: len(nexus.hellos) > before and state(links)["state"] == "connected", seconds=2)
    assert state(links)["failures"] == 0


async def test_the_command_reconnect_does_not_wait_for_the_next_try(links, nexus, monkeypatch):
    await until(lambda: state(links)["state"] == "connected")
    port = nexus.port
    await nexus.stop()
    await until(lambda: state(links)["failures"] >= 3, seconds=6)  # The next try is some seconds away.
    again = FakeNexus((nexus.pem, nexus.fingerprint), port)
    again.tokens = nexus.tokens
    await again.start()
    try:
        assert links.reconnect() == 1
        await until(lambda: state(links)["state"] == "connected", seconds=1.5)
    finally:
        await again.stop()


async def test_a_removed_computer_closes_its_terminals_and_stops(links, nexus, tmp_path):
    await until(lambda: state(links)["state"] == "connected")
    await terminal(nexus, tmp_path)
    nexus.tokens.clear()
    await nexus.host.peer.tell_now({"removed": True})
    await until(lambda: state(links)["state"] == "removed" and state(links)["terminals"] == 0)
    [link] = LinkStore(links.root).all()
    assert link.allowed is False and link.token == "token"  # The same computer can ask again.
    tries = len(nexus.hellos)
    await asyncio.sleep(0.8)
    assert len(nexus.hellos) == tries


async def test_another_nexus_at_the_address_never_gets_the_token(links, nexus, tmp_path):
    await until(lambda: state(links)["state"] == "connected")
    port = nexus.port
    await nexus.stop()
    (tmp_path / "other").mkdir()
    other = await FakeNexus(make_certificate(tmp_path / "other" / "nexus.pem"), port).start()
    try:
        await until(lambda: "Another Nexus" in (state(links)["problem"] or ""))
        assert state(links)["state"] == "waiting" and other.hellos == []
    finally:
        await other.stop()


async def test_a_name_in_use_keeps_the_old_one(links, nexus):
    await until(lambda: state(links)["state"] == "connected")
    nexus.taken.add("laptop")
    store = LinkStore(links.root)
    store.change("one", wanted="laptop")
    await links.reload()
    await until(lambda: state(links)["name_problem"] and state(links)["state"] == "connected")
    assert state(links)["name"] == "studio" and store.all()[0].wanted is None
    store.change("one", wanted="desk")
    await links.reload()
    await until(lambda: state(links)["name"] == "desk" and state(links)["state"] == "connected")
    assert store.all()[0].name == "desk" and state(links)["name_problem"] is None


async def test_nothing_new_starts_while_the_connector_stops(links, nexus, tmp_path):
    await until(lambda: state(links)["state"] == "connected")
    links.begin_drain()
    with pytest.raises(ConsoleError, match="is stopping"):
        await terminal(nexus, tmp_path)


def working(nexus, tmp_path):
    """An answer without a terminal. It ends after somebody makes the file."""
    done = tmp_path / "done"
    launch = Launch(agent_id="builder", harness="claude_code", folder=str(tmp_path), turn=True, tools=True)
    return done, asyncio.create_task(nexus.host.turn("m1-1", launch, str(done)))


async def test_an_answer_outlives_every_wait_and_a_new_nexus_process(links, nexus, tmp_path, monkeypatch):
    monkeypatch.setattr(link_module, "PING_SECONDS", 0.05)
    monkeypatch.setattr(link_module, "SILENT_SECONDS", 0.4)
    monkeypatch.setattr(link_module, "PATIENCE_SECONDS", 0.1)
    monkeypatch.setattr(gateway, "_HEAD_SECONDS", 0.1)
    await until(lambda: state(links)["state"] == "connected")
    done, answer = working(nexus, tmp_path)
    await until(done.with_suffix(".runs").exists)
    for _ in range(3):
        await asyncio.sleep(0.5)  # Longer than each of them.
        tries = len(nexus.hellos)
        links.reconnect()  # It loses the connection, and does not wait before the next one.
        await until(lambda: len(nexus.hellos) > tries and state(links)["state"] == "connected")
    await nexus.stop()
    answer.cancel()
    await until(lambda: state(links)["state"] == "waiting")
    again = FakeNexus((nexus.pem, nexus.fingerprint), nexus.port)
    again.tokens = nexus.tokens
    await again.start()
    try:
        links.reconnect()
        await until(lambda: state(links)["state"] == "connected")
        assert state(links)["answers"]
        answer = asyncio.create_task(again.host.turn("m1-1", None, ""))  # The new process knows only its identity.
        done.touch()
        assert '"ok": true' in (await asyncio.wait_for(answer, 8))["answer"]  # The key of its tools still counts.
        assert again.calls[0]["agent_id"] == "builder" and done.with_suffix(".runs").read_text() == "one "
        assert not state(links)["answers"]
    finally:
        await again.stop()


async def test_the_end_of_the_connector_waits_for_an_answer_that_nexus_can_stop(links, nexus, tmp_path):
    await until(lambda: state(links)["state"] == "connected")
    done, answer = working(nexus, tmp_path)
    await until(done.with_suffix(".runs").exists)
    links.begin_drain()
    await asyncio.sleep(0.3)
    assert links.busy() and not answer.done()
    await nexus.host.turn_stop("m1-1")
    assert "was stopped" in (await asyncio.wait_for(answer, 8))["error"][1] and not links.busy()


class Relay:
    """A network between the two sides. It delivers together what comes within ``hold`` seconds."""

    def __init__(self, port):
        self.to, self.hold, self.rate, self.tasks = port, 0, None, set()

    async def start(self):
        self.server = await asyncio.start_server(self._client, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def _client(self, reader, writer):
        try:
            there = await asyncio.open_connection("127.0.0.1", self.to)
        except OSError:
            return writer.close()
        for way in ((reader, there[1]), (there[0], writer)):
            self.tasks.add(asyncio.create_task(self._carry(*way)))

    async def _carry(self, reader, writer):
        with contextlib.suppress(OSError):
            while data := await reader.read(16 * 1024):
                await asyncio.sleep(len(data) / self.rate if self.rate else self.hold)
                if self.hold:
                    with contextlib.suppress(TimeoutError):
                        data += await asyncio.wait_for(reader.read(1024 * 1024), 0.01)
                writer.write(data)
                await writer.drain()
        writer.close()

    async def stop(self):
        self.server.close()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)


@pytest.fixture
async def relay(nexus, links):
    await until(lambda: state(links)["state"] == "connected")
    relay = await Relay(nexus.port).start()
    links._store.change("one", port=relay.port)
    await links.reload()
    await until(lambda: len(nexus.hellos) == 2 and state(links)["state"] == "connected")
    yield relay
    await relay.stop()


async def test_a_long_question_can_arrive_together_with_the_welcome(links, nexus, relay):
    relay.hold = 0.05
    nexus.host.peer.drop()
    question = asyncio.create_task(nexus.host.peer.ask("unknown", {"text": "x" * 40_000}, patience=None))
    with pytest.raises(ConsoleError, match="cannot do that yet"):
        await asyncio.wait_for(question, 8)
    assert len(nexus.hellos) == 3 and state(links)["failures"] == 0


async def test_a_slow_network_is_not_a_lost_connection(links, nexus, relay, monkeypatch):
    monkeypatch.setattr(link_module, "PING_SECONDS", 0.1)
    monkeypatch.setattr(link_module, "SILENT_SECONDS", 0.6)
    nexus.host.peer.drop()
    await until(lambda: len(nexus.hellos) == 3 and state(links)["state"] == "connected")
    relay.rate = 800_000
    began = asyncio.get_running_loop().time()
    with pytest.raises(ConsoleError, match="cannot do that yet"):
        await asyncio.wait_for(nexus.host.peer.ask("unknown", {"text": "x" * 1_500_000}, patience=None), 15)
    assert asyncio.get_running_loop().time() - began > 1.5 and len(nexus.hellos) == 3


async def test_a_long_message_that_nobody_waits_for_any_more_leaves_the_connection(links, nexus, relay):
    relay.rate = 2_000_000
    question = asyncio.create_task(nexus.host.peer.ask("unknown", {"text": "x" * 1_000_000}))
    await asyncio.sleep(0.1)
    question.cancel()
    with pytest.raises(ConsoleError, match="cannot do that yet"):
        await asyncio.wait_for(nexus.host.peer.ask("unknown", {}), 8)
    assert len(nexus.hellos) == 2


def test_the_file_is_private_and_keeps_no_password(tmp_path, monkeypatch):
    store = LinkStore(tmp_path)
    monkeypatch.setenv("PATH", "/one:/two")
    monkeypatch.setenv("HTTPS_PROXY", "http://person:secret@proxy.example:3128")
    monkeypatch.setenv("CODEX_HOME", "/codex")
    store.save(NexusLink("one", "::1", 8210, "c", "t"))
    store.remember_environment()
    assert (tmp_path / "links.json").stat().st_mode & 0o777 == 0o600
    assert "secret" not in (tmp_path / "links.json").read_text() and store.all()[0].address == "[::1]:8210"
    monkeypatch.setenv("PATH", "/two:/three")
    monkeypatch.delenv("CODEX_HOME")
    store.apply_environment()
    assert os.environ["PATH"] == "/two:/three:/one" and os.environ["CODEX_HOME"] == "/codex"


# -- the address for the tools ---------------------------------------------


class _Peer:
    def __init__(self):
        self.asked, self.answer, self.error = [], asyncio.Event(), None

    async def ask(self, op, given, *, patience):
        self.asked.append(given)
        await self.answer.wait()
        if self.error:
            raise self.error
        return {"status": 200, "type": "text/event-stream", "body": 'event: message\ndata: {"id": 7}\n\n'}


@pytest.fixture
async def tools():
    found = gateway.ToolGateway()
    await found.start()
    peer = _Peer()
    found.peer = peer
    found.at, found.key = gateway.AgentKeys(found, lambda: peer).issue("builder")
    yield found
    await found.shutdown()


async def post(address, key, message, *, method="POST", chunked=False, **headers):
    """``(the first line and the headers, the body)``"""
    port = int(address.split(":")[2].split("/")[0])
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    body = json.dumps({"jsonrpc": "2.0"} | message).encode()
    if chunked:
        body = b"%x\r\n%s\r\n0\r\n\r\n" % (len(body), body)
    size = "Transfer-Encoding: chunked" if chunked else f"Content-Length: {len(body)}"
    lines = [f"{method} /mcp/ HTTP/1.1", "Host: 127.0.0.1", f"X-Api-Key: {key}", size, *(f"{k}: {v}" for k, v in headers.items())]
    writer.write("\r\n".join(lines).encode() + b"\r\n\r\n" + body)
    text = (await reader.read()).decode()
    writer.close()
    head, _, answer = text.partition("\r\n\r\n")
    return head, answer


async def test_only_an_agent_with_its_key_reaches_the_tools(tools):
    tools.peer.answer.set()
    for sent, status in (({"key": "wrong"}, 401), ({"method": "GET"}, 405), ({"Origin": "http://evil.example"}, 403)):
        head, _ = await post(tools.at, sent.pop("key", tools.key), {"id": 7}, **sent)
        assert head.startswith(f"HTTP/1.1 {status} ")
    assert tools.peer.asked == []
    for chunked in (False, True):
        head, answer = await post(tools.at, tools.key, {"id": 7, "method": "tools/list"}, chunked=chunked)
        assert head.startswith("HTTP/1.1 200 OK") and '"id": 7' in answer
    assert tools.peer.asked[0]["agent_id"] == "builder" and json.loads(tools.peer.asked[0]["body"])["method"] == "tools/list"


async def test_a_long_call_shows_that_it_is_alive(tools, monkeypatch):
    monkeypatch.setattr(gateway, "_PLAIN_SECONDS", 0.1)
    monkeypatch.setattr(gateway, "_COMMENT_SECONDS", 0.1)
    asking = asyncio.create_task(post(tools.at, tools.key, {"id": 7, "method": "tools/call"}))
    await asyncio.sleep(0.45)
    tools.peer.answer.set()
    head, answer = await asking
    assert "text/event-stream" in head and answer.count(": waiting for Nexus") >= 3 and answer.endswith('data: {"id": 7}\n\n')


@pytest.mark.parametrize("late", [False, True])
async def test_a_call_that_may_be_done_tells_the_model_to_check(tools, monkeypatch, late):
    monkeypatch.setattr(gateway, "_PLAIN_SECONDS", 0.05 if late else 5)
    tools.peer.error = ConsoleError("UNREACHABLE", "Nexus restarted before it answered.", {"restarted": True})
    asyncio.get_running_loop().call_later(0.2, tools.peer.answer.set)
    _, answer = await post(tools.at, tools.key, {"id": 7, "method": "tools/call"})
    result = json.loads(answer.split("data: ")[-1])
    assert result["id"] == 7 and result["result"]["isError"] and "Check that before" in result["result"]["content"][0]["text"]
    _, answer = await post(tools.at, tools.key, {"id": 8, "method": "tools/list"})
    assert json.loads(answer.split("data: ")[-1])["error"]["code"] == -32000


async def test_a_harness_that_left_does_not_leave_work_behind(tools):
    reader, writer = await asyncio.open_connection("127.0.0.1", int(tools.at.split(":")[2].split("/")[0]))
    writer.write(f"POST /mcp/ HTTP/1.1\r\nx-api-key: {tools.key}\r\ncontent-length: 2\r\n\r\n{{}}".encode())
    await until(lambda: tools.peer.asked)
    writer.close()
    await until(lambda: not tools._clients)


@pytest.fixture
def typed(nexus, tmp_path, monkeypatch):
    """The command ``connect`` with a person who confirms the code. The daemon is not started."""
    import io

    from okto_nexus_connector.cli.commands import connect_computer
    from okto_nexus_connector.cli.main import build_parser
    from okto_nexus_connector.cli.output import Output
    questions = []

    async def nothing(*args):
        pass

    async def connected(root, link_id):
        [link] = LinkStore(root).all()
        return {"state": "connected", "problem": None, "name": link.name, "name_problem": None}

    monkeypatch.setattr(connect_computer.sys, "stdin", type("Terminal", (), {"isatty": lambda self: True})())
    monkeypatch.setattr(connect_computer, "confirm", lambda text, **options: questions.append(text) or True)
    monkeypatch.setattr(connect_computer, "_start", nothing)
    monkeypatch.setattr(connect_computer, "_wait", connected)

    async def run(*words):
        args = build_parser().parse_args(["connect", f"127.0.0.1:{nexus.port}", *words])
        await connect_computer.run_connect_computer(args, Output(json_mode=False, stream=io.StringIO()), tmp_path)
        return LinkStore(tmp_path).all()[0]

    run.questions = questions
    return run


async def test_the_command_connects_once_and_keeps_the_name(nexus, typed, tmp_path):
    nexus.allow.set()
    link = await typed("--name", "studio")
    assert (link.name, link.allowed, link.certificate) == ("studio", True, nexus.fingerprint)
    assert nexus.codes[0] in typed.questions[0] and "token" not in nexus.hellos[0]
    # A known computer needs no second approval, also with another name.
    assert (await typed("--name", "desk")).wanted == "desk" and len(typed.questions) == 1
    # After somebody removed it, the same computer asks again and proposes its name.
    LinkStore(tmp_path).change(link.link_id, allowed=False, wanted=None)
    for words in ((), ("--name", "studio")):
        assert (await typed(*words)).name == "studio"
        LinkStore(tmp_path).change(link.link_id, allowed=False)
    assert [hello["name"] for hello in nexus.hellos[-2:]] == ["studio", "studio"]
