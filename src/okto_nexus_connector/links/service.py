"""Keep every connection of this computer, for as long as the daemon runs."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import platform
import socket
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

from nexus_connector_core.automation import RuntimeAutomation, RuntimeAutomationPolicy
from nexus_connector_core.console.link import LinkLost
from nexus_connector_core.console.machine import Machine
from nexus_connector_core.console.pairing import NAME_TAKEN, REMOVED, Refused, enter
from nexus_connector_core.console.websocket import WrongCertificate, dial

from .. import __version__
from ..errors import ConnectorError
from ..transport.proxy import resolve_proxy
from .gateway import AgentKeys, ToolGateway
from .store import LinkStore, NexusLink

#: The first new try comes almost at once. It never stops.
POLICY = RuntimeAutomationPolicy(retry_delays=(0.5, 2, 4, 8, 16, 30), retry_jitter=0.2, stable_seconds=10)
_ATTENTION = 5
_LOG = logging.getLogger(__name__)


def about(name: str | None) -> dict[str, Any]:
    """What this computer tells about itself."""
    return {"version": __version__, "host": socket.gethostname(), "name": name,
            "platform": {"Darwin": "macOS"}.get(platform.system(), platform.system())}


async def open_wire(link_host: str, port: int, *, certificate: str | None = None):
    host = f"[{link_host}]" if ":" in link_host else link_host
    return await dial(link_host, port, certificate=certificate, proxy=resolve_proxy(f"https://{host}:{port}/"))


class Link:
    """One Nexus. Its terminals and answers do not depend on the connection."""

    def __init__(self, link: NexusLink, *, root: Path, gateway: ToolGateway, store: LinkStore) -> None:
        self.link = link
        self.state = "connecting"
        self.problem: str | None = None
        #: Why Nexus did not accept the name that the person chose.
        self.name_problem: str | None = None
        self.failures = 0
        self.connected_at: float | None = None
        self.lost_at: float | None = None
        self._store = store
        self._stop = asyncio.Event()
        self._now = asyncio.Event()
        self._wire = None
        self.machine = Machine(root / "machines" / link.link_id, tools=AgentKeys(gateway, lambda: self.machine.peer))
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name=f"nexus-link-{self.link.link_id[:8]}")

    async def _run(self) -> None:
        await asyncio.to_thread(self.machine.clean)
        await RuntimeAutomation(POLICY).supervise_connection(
            cycle=self._connect, stop=self._stop, failed=self._failed, exhausted=None, wait=self._pause)

    async def _connect(self) -> None:
        self._now.clear()
        try:
            self._wire, _ = await open_wire(self.link.host, self.link.port, certificate=self.link.certificate)
        except LinkLost as error:
            raise LinkLost("Nexus does not answer at this address.") from error
        # It has the certificate that this computer knows. A long question can come together with the welcome.
        self._wire.trust()
        try:
            name, boot = await enter(self._wire, token=self.link.token, boot=self.machine.peer.boot, about=about(self.link.wanted))
            if name != self.link.name or self.link.wanted:
                self.link = replace(self.link, name=name, wanted=None)
                await asyncio.to_thread(self._store.change, self.link.link_id, name=name, wanted=None)
            self.state, self.problem, self.connected_at, self.failures = "connected", None, time.time(), 0
            _LOG.info("Connected to Nexus at %s as %s.", self.link.address, name)
            await self.machine.run(self._wire, boot)
        finally:
            self._wire.abort()
            if self.state == "connected":
                self.lost_at = time.time()
        if self.machine.removed.is_set():
            raise Refused(REMOVED, "The person removed this computer in Nexus.")
        raise LinkLost("The connection to Nexus was lost.")

    async def _failed(self, error: Exception) -> bool:
        self.state = "waiting"
        self.failures += 1
        self.problem = str(error) or type(error).__name__
        if isinstance(error, Refused):
            self.problem = error.message
            if error.reason == REMOVED:
                self.state = "removed"
                self._stop.set()
                await asyncio.to_thread(self._store.change, self.link.link_id, allowed=False)
                await self.machine.shutdown()
            elif error.reason == NAME_TAKEN and self.link.wanted:  # The old name still works.
                self.name_problem = error.message
                self.link = replace(self.link, wanted=None)
                await asyncio.to_thread(self._store.change, self.link.link_id, wanted=None)
        elif isinstance(error, WrongCertificate):
            self.problem = ("Another Nexus answers at this address. If it is a new installation of yours, "
                            f"run: okto-nexus-connector connect {self.link.address}")
        elif not isinstance(error, (LinkLost, TimeoutError, OSError, ConnectorError)):
            _LOG.error("The connection to Nexus had an internal error.", exc_info=error)
        # One line for the loss and one when it needs a person, not one for each try.
        if self.failures in (1, _ATTENTION) or self.state == "removed":
            _LOG.warning("Nexus at %s: %s%s", self.link.address, self.problem,
                         "" if self.state == "removed" else " This computer keeps trying.")
        return False

    async def _pause(self, delay: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._now.wait(), delay)

    def again(self, link: NexusLink | None = None) -> None:
        """Connect again now, for example with a new address."""
        if link is not None:
            self.link, self.name_problem = link, None
        self._now.set()
        if self._wire is not None:
            self._wire.abort()

    def status(self) -> dict[str, Any]:
        return {"id": self.link.link_id, "nexus": self.link.address, "name": self.link.name, "state": self.state,
                "problem": self.problem, "name_problem": self.name_problem, "failures": self.failures,
                "attention_required": self.failures >= _ATTENTION, "connected_at": self.connected_at,
                "lost_at": self.lost_at, "terminals": len(self.machine.host.running()), "answers": self.machine.busy()}

    async def stop(self) -> None:
        self._stop.set()
        self._now.set()
        if self.state != "removed":
            await self.machine.shutdown()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)


class LinkService:
    def __init__(self, root: Path) -> None:
        self._root = Path(root)
        self._store = LinkStore(self._root)
        self._gateway = ToolGateway()
        self._links: dict[str, Link] = {}
        self._changing = asyncio.Lock()
        self._draining = False

    async def reload(self) -> None:
        """Follow the file. A connection that did not change stays as it is."""
        async with self._changing:
            wanted = {link.link_id: link for link in await asyncio.to_thread(self._store.all) if link.allowed}
            if wanted and not self._gateway.address:
                self._store.apply_environment()
                await self._gateway.start()
            for link_id, link in list(self._links.items()):
                if link_id not in wanted or link.state == "removed":
                    await self._links.pop(link_id).stop()
            for link_id, link in wanted.items():
                if self._draining:
                    break
                if link_id not in self._links:
                    self._links[link_id] = Link(link, root=self._root, gateway=self._gateway, store=self._store)
                    self._links[link_id].start()
                elif self._links[link_id].link != link:
                    self._links[link_id].again(link)

    def reconnect(self) -> int:
        for link in self._links.values():
            link.again()
        return len(self._links)

    def status(self) -> list[dict[str, Any]]:
        return [link.status() for link in self._links.values()]

    # -- the end of the daemon -----------------------------------------------

    def begin_drain(self) -> None:
        self._draining = True
        for link in self._links.values():
            link.machine.accepts = False

    def busy(self) -> bool:
        return any(link.machine.busy() for link in self._links.values())

    async def shutdown(self) -> None:
        self.begin_drain()
        async with self._changing:
            await asyncio.gather(*(link.stop() for link in self._links.values()))
            self._links.clear()
            await self._gateway.shutdown()
