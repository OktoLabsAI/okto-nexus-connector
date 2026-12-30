"""``connect ADDRESS``: let a Nexus on another computer use the coding agents of this one."""

from __future__ import annotations

import asyncio
import os
import sys
from dataclasses import replace
from pathlib import Path
from urllib.parse import urlsplit

from nexus_connector_core.console.pairing import DEFAULT_PORT, NAME_TAKEN, Refused, ask_to_join, new_secret, valid_name

from ...daemon import manager
from ...errors import ConnectorError
from ...platform import service_install
from ..output import EXIT_UNAVAILABLE, Output
from ..prompts import confirm

_WAIT_SECONDS = 25.0


def _invalid(message: str) -> ConnectorError:
    return ConnectorError("VALIDATION_ERROR", "connect", message)


def read_address(text: str) -> tuple[str, int]:
    try:
        parts = urlsplit(text if "://" in text else "//" + text)
        host, port = parts.hostname, parts.port or DEFAULT_PORT
    except ValueError:
        host, port = None, 0
    if not host or parts.username is not None or parts.path not in ("", "/"):
        raise _invalid("Give the address that Nexus shows, for example 192.168.0.10:8210.")
    return host, port


def _check(args) -> None:
    if os.name != "posix":
        raise ConnectorError("CAPABILITY_UNSUPPORTED", "connect", "A terminal in Nexus needs macOS or Linux on this computer.",
                             action="On Windows, connect one agent with its key: okto-nexus-connector connect --server URL --agent ID")
    if args.name is not None and not valid_name(args.name):
        raise _invalid("A name has up to 40 letters, numbers, dots, hyphens or underscores, and starts with a letter or a number.")


async def run_connect_computer(args, output: Output, root: Path):
    _check(args)
    from nexus_connector_core.console.link import LinkLost

    from ...links.service import open_wire
    from ...links.store import LinkStore, NexusLink
    host, port = read_address(args.address)
    store = LinkStore(root)
    try:
        wire, certificate = await open_wire(host, port)
    except LinkLost as error:
        raise ConnectorError("SERVER_UNREACHABLE", "connect", f"No Nexus answers at {host}, port {port}.", retry_safe=True,
                             action="In Nexus, choose Connect a computer under Agents, and use the address that it shows. "
                                    "A firewall may also block that port.") from error
    known = store.by_certificate(certificate)
    link = replace(known, host=host, port=port, wanted=args.name if args.name != known.name else None) if known else \
        NexusLink(store.new_id(), host, port, certificate, new_secret(), wanted=args.name)
    try:
        if known is None or not known.allowed:
            store.save(link)  # A second try after a lost connection is still the same computer.
            # Nexus may have forgotten the name of a computer that it removed.
            name = await _join(args, output, wire, link, args.name or link.name)
            link = replace(link, name=name, allowed=True, wanted=None)
    except LinkLost as error:
        raise ConnectorError("SERVER_UNREACHABLE", "connect", "The connection to Nexus ended before the person allowed this computer.",
                             retry_safe=True, action="Run the same command again.") from error
    finally:
        wire.abort()
    store.save(link)
    store.remember_environment()
    await _start(args, output, root)
    state = await _wait(root, link.link_id)
    if state["state"] == "removed" and known is not None and known.allowed:
        output.line("Nexus removed this computer before. It needs a new approval.")
        return await run_connect_computer(args, output, root)
    if state["name_problem"]:
        raise ConnectorError("OPERATION_CONFLICT", "connect", state["name_problem"], action=f"This computer stays connected as {state['name']}.")
    if state["state"] != "connected":
        output.line(f"This computer is allowed, but it is not connected yet: {state['problem'] or 'Nexus does not answer.'}")
        output.line("It keeps trying. Check it with: okto-nexus-connector status")
        output.result({"connected": False, "name": state["name"], "nexus": link.address}) if output.json_mode else None
        return EXIT_UNAVAILABLE
    if output.json_mode:
        return {"connected": True, "name": state["name"], "nexus": link.address}
    output.line(f"\nConnected as {state['name']}. In Nexus, choose {state['name']} when you create an agent.")
    output.line("You can close this terminal. To stop: okto-nexus-connector daemon stop")
    return None


async def _join(args, output: Output, wire, link, wanted: str | None) -> str:
    from ...links.service import about
    if output.json_mode or args.non_interactive or not sys.stdin.isatty():
        raise ConnectorError("APPROVAL_REQUIRED", "connect", "A person must compare a code the first time.",
                             action="Run this command in a terminal, without --json or --non-interactive.")
    installed = await asyncio.to_thread(_installed)

    async def show(name: str, code: str) -> None:
        output.line(f"\nNexus at {link.address} will be able to do this on this computer, as your user:")
        output.line(f"  - start {installed or 'the coding agents that you install'} in any folder, and type in their terminals")
        output.line("  - see the names of folders, and the sessions that these programs keep")
        output.line(f"\n  {name}   {code}\n")
        if not await asyncio.to_thread(confirm, f"Does Nexus show {name} with the code {code}?", non_interactive=False):
            raise ConnectorError("APPROVAL_REQUIRED", "connect", "This computer was not connected.",
                                 action="If Nexus shows another code, somebody else may be answering at this address.")
        output.line("Now choose Allow in Nexus.")

    try:
        return await ask_to_join(wire, certificate=link.certificate, token=link.token, about=about(wanted), show=show)
    except Refused as refused:
        raise ConnectorError("OPERATION_CONFLICT" if refused.reason == NAME_TAKEN else "APPROVAL_REQUIRED", "connect",
                             refused.message, action="Choose another one with --name." if refused.reason == NAME_TAKEN else None) from refused


def _installed() -> str:
    from nexus_connector_core.console.harness import HARNESS_LABELS
    from nexus_connector_core.console.installed import InstalledHarnesses
    found = InstalledHarnesses()
    names = [label for harness, label in HARNESS_LABELS.items() if found.executable(harness)]
    return " and ".join(filter(None, [", ".join(names[:-1]), names[-1] if names else ""]))


async def _start(args, output: Output, root: Path) -> None:
    """The daemon follows the file. Start it when it does not run, and offer to start it at login."""
    running = await asyncio.to_thread(manager.status, root)
    if running.ipc_ok and not running.draining:
        await asyncio.to_thread(_call, root, "links.reload")
        return
    if await asyncio.to_thread(_wants_login_start, args, root):
        try:
            await asyncio.to_thread(service_install.install, root, dry_run=False)  # It also starts the daemon.
            output.line("The Connector starts when you log in. To change it: okto-nexus-connector service uninstall")
        except (ConnectorError, OSError) as error:
            output.line(f"The start at login could not be set: {getattr(error, 'message', error)}")
    await asyncio.to_thread(manager.start, root)


def _wants_login_start(args, root: Path) -> bool:
    if service_install.status(root)["installed"]:
        return False
    if args.start_at_login is not None:
        return args.start_at_login
    return not args.non_interactive and not args.json and sys.stdin.isatty() and confirm(
        "Connect again by itself each time you log in?", non_interactive=False, default=True)


def _call(root: Path, op: str) -> dict:
    with manager.connect(root) as client:
        return client.call(op).get("result", {})


async def _wait(root: Path, link_id: str) -> dict:
    """What the daemon says about this connection, after it had time to connect."""
    deadline = asyncio.get_running_loop().time() + _WAIT_SECONDS
    while True:
        links = (await asyncio.to_thread(_call, root, "status")).get("links", [])
        state = next((link for link in links if link["id"] == link_id), None) or {
            "state": "connecting", "problem": None, "name": None, "name_problem": None}
        if state["state"] in ("connected", "removed") or state["name_problem"] or asyncio.get_running_loop().time() > deadline:
            return state
        await asyncio.sleep(0.2)
