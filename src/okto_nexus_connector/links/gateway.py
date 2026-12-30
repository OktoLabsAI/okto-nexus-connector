"""The address on this computer where a harness finds the tools of Nexus.

It stays the same while the daemon runs, so an open terminal keeps its tools
when the connection or Nexus itself goes away and comes back. A call waits for
that: after some seconds its answer becomes an event stream, and a comment in it
tells the harness that the call is alive.
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import logging
import secrets
from collections.abc import Callable
from typing import Any

from nexus_connector_core.console.errors import ConsoleError
from nexus_connector_core.console.link import Peer

_MAX_BODY = 15 * 1024 * 1024
_HEAD_SECONDS = 30.0
_PLAIN_SECONDS = 5.0
_COMMENT_SECONDS = 10.0
_REASONS = {200: "OK", 202: "Accepted", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden", 404: "Not Found",
            405: "Method Not Allowed", 413: "Content Too Large"}
_LOG = logging.getLogger(__name__)


class _Refuse(Exception):
    def __init__(self, status: int) -> None:
        self.status = status


class AgentKeys:
    """``ToolKeys`` of the shared console code, for the agents of one Nexus."""

    def __init__(self, gateway: ToolGateway, peer: Callable[[], Peer]) -> None:
        self._gateway = gateway
        self._peer = peer

    def issue(self, agent_id: str) -> tuple[str, str]:
        key = secrets.token_urlsafe(32)
        self._gateway.agents[key] = (self._peer, agent_id)
        return self._gateway.address, key

    def revoke(self, key: str | None) -> None:
        self._gateway.agents.pop(key, None)


class ToolGateway:
    def __init__(self) -> None:
        self.agents: dict[str, tuple[Callable[[], Peer], str]] = {}
        self.address = ""
        self._server: asyncio.Server | None = None
        self._clients: set[asyncio.Task] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._client, "127.0.0.1", 0)
        self.address = f"http://127.0.0.1:{self._server.sockets[0].getsockname()[1]}/mcp/"

    async def shutdown(self) -> None:
        if self._server is not None:
            self._server.close()
        for client in self._clients:
            client.cancel()
        await asyncio.gather(*self._clients, return_exceptions=True)

    async def _client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        self._clients.add(task)
        try:
            async with asyncio.timeout(_HEAD_SECONDS):
                peer, agent_id, headers, body = await self._request(reader, writer)
            await self._forward(reader, writer, peer, agent_id, headers, body)
        except _Refuse as refused:
            self._reply(writer, refused.status, "text/plain", _REASONS[refused.status])
        except (ValueError, EOFError, asyncio.LimitOverrunError, TimeoutError, OSError):
            pass  # The harness left, or it does not speak HTTP.
        finally:
            self._clients.discard(task)
            writer.close()
            with contextlib.suppress(OSError, asyncio.CancelledError):
                await writer.wait_closed()

    # -- HTTP ------------------------------------------------------------

    async def _request(self, reader, writer):
        head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
        method, path, _version = head[0].split(" ", 2)
        headers = {}
        for line in filter(None, head[1:]):
            name, _, value = line.partition(":")
            headers[name.strip().lower()] = value.strip()
        # Only a program has the key. A page in a browser would also send its origin.
        if "origin" in headers:
            raise _Refuse(403)
        given = headers.get("x-api-key") or headers.get("authorization", "").removeprefix("Bearer ")
        found = next((value for key, value in list(self.agents.items()) if hmac.compare_digest(key.encode(), given.encode())), None)
        if found is None:
            raise _Refuse(401)
        if path.split("?")[0].rstrip("/") != "/mcp":
            raise _Refuse(404)
        if method != "POST":
            raise _Refuse(405)
        if headers.get("expect", "").lower() == "100-continue":
            writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
        return found[0](), found[1], headers, (await self._body(reader, headers)).decode("utf-8")

    @staticmethod
    async def _body(reader, headers) -> bytes:
        if "chunked" not in headers.get("transfer-encoding", "").lower():
            length = int(headers.get("content-length", "0"))
            if not 0 <= length <= _MAX_BODY:
                raise _Refuse(413)
            return await reader.readexactly(length)
        parts, total = [], 0
        while size := int((await reader.readuntil(b"\r\n")).split(b";")[0], 16):
            total += size
            if size < 0 or total > _MAX_BODY:
                raise _Refuse(413)
            parts.append(await reader.readexactly(size))
            await reader.readexactly(2)
        while await reader.readuntil(b"\r\n") != b"\r\n":
            pass
        return b"".join(parts)

    @staticmethod
    def _reply(writer, status: int, kind: str, text: str) -> None:
        body = text.encode()
        writer.write(f"HTTP/1.1 {status} {_REASONS.get(status, 'Answer')}\r\nContent-Type: {kind}\r\n"
                     f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body)

    # -- one call ----------------------------------------------------------

    async def _forward(self, reader, writer, peer: Peer, agent_id: str, headers: dict[str, str], body: str) -> None:
        asked = asyncio.create_task(self._ask(peer, agent_id, headers, body))
        left = asyncio.create_task(reader.read(1))
        try:
            await asyncio.wait({asked, left}, timeout=_PLAIN_SECONDS, return_when=asyncio.FIRST_COMPLETED)
            if asked.done():
                answer = asked.result()
                self._reply(writer, answer["status"], answer["type"] or "text/plain", answer["body"])
                return
            if not left.done():
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\n"
                             b"Connection: close\r\n\r\n")
            while not (asked.done() or left.done()):
                writer.write(b": waiting for Nexus\n\n")
                await writer.drain()
                await asyncio.wait({asked, left}, timeout=_COMMENT_SECONDS, return_when=asyncio.FIRST_COMPLETED)
            if asked.done():
                writer.write(_events(asked.result(), body).encode())
                await writer.drain()
        finally:
            # A harness that left does not want the work any more, when Nexus did not get it yet.
            asked.cancel()
            left.cancel()
            await asyncio.gather(asked, left, return_exceptions=True)

    @staticmethod
    async def _ask(peer: Peer, agent_id: str, headers: dict[str, str], body: str) -> dict[str, Any]:
        try:
            return await peer.ask("tools", {"agent_id": agent_id, "body": body,
                                            "version": headers.get("mcp-protocol-version")}, patience=None)
        except ConsoleError as error:
            text = error.message
            if (error.details or {}).get("restarted"):
                text = "Nexus restarted during this call, so it is not known whether the work was done. Check that before you repeat it."
            _LOG.info("A tool call of %s had no answer: %s", agent_id, error.message)
            return {"status": 200, "type": "application/json", "body": _problem(body, text)}


def _call(body: str) -> dict[str, Any]:
    try:
        message = json.loads(body)
    except ValueError:
        return {}
    return message if isinstance(message, dict) else {}


def _problem(body: str, text: str) -> str:
    """The model reads the result of a tool. An error of the protocol may only reach the harness."""
    call = _call(body)
    result = ({"result": {"isError": True, "content": [{"type": "text", "text": text}]}} if call.get("method") == "tools/call"
              else {"error": {"code": -32000, "message": text}})
    return json.dumps({"jsonrpc": "2.0", "id": call.get("id")} | result)


def _events(answer: dict[str, Any], body: str) -> str:
    """The same answer in a stream that already started."""
    if "event-stream" in answer["type"]:
        return answer["body"].rstrip("\n") + "\n\n"
    if "id" not in _call(body):
        return ""  # Nobody waits for the answer of a notification.
    text = answer["body"] if answer["status"] == 200 else _problem(body, f"Nexus refused this call ({answer['status']}).")
    return "event: message\ndata: " + json.dumps(json.loads(text)) + "\n\n"
