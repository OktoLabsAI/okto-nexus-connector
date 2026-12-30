"""The Nexus installations that this computer trusts, in one private file."""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import uuid
from collections.abc import Iterator
from dataclasses import asdict, dataclass, replace
from pathlib import Path

#: What a harness needs from the shell of the person. A daemon that starts at login does not have it.
_ENVIRONMENT = ("PATH", "LANG", "LC_ALL", "LC_CTYPE", "SHELL", "CLAUDE_CONFIG_DIR", "CODEX_HOME", "PI_CODING_AGENT_DIR",
                "PI_CODING_AGENT_SESSION_DIR", "SSL_CERT_FILE", "NODE_EXTRA_CA_CERTS", "HTTP_PROXY", "HTTPS_PROXY",
                "NO_PROXY", "http_proxy", "https_proxy", "no_proxy")


@dataclass(frozen=True)
class NexusLink:
    link_id: str
    host: str
    port: int
    #: The only certificate that this computer accepts.
    certificate: str
    token: str
    name: str | None = None
    #: The person allowed this computer in Nexus.
    allowed: bool = False
    #: A new name that the person chose. Nexus did not accept it yet.
    wanted: str | None = None

    @property
    def address(self) -> str:
        return f"[{self.host}]:{self.port}" if ":" in self.host else f"{self.host}:{self.port}"


class LinkStore:
    def __init__(self, root: Path) -> None:
        self._path = Path(root) / "links.json"

    def _read(self) -> dict:
        try:
            return json.loads(self._path.read_text("utf-8"))
        except FileNotFoundError:
            return {"links": [], "environment": {}}

    @contextlib.contextmanager
    def _change(self) -> Iterator[dict]:
        """The command and the daemon both write."""
        self._path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with os.fdopen(os.open(self._path.with_suffix(".lock"), os.O_RDWR | os.O_CREAT, 0o600), "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            data = self._read()
            yield data
            part = self._path.with_suffix(".part")
            with os.fdopen(os.open(part, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w", encoding="utf-8") as stream:
                json.dump(data, stream, indent=1)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(part, self._path)

    def all(self) -> list[NexusLink]:
        return [NexusLink(**item) for item in self._read()["links"]]

    def by_certificate(self, certificate: str) -> NexusLink | None:
        return next((link for link in self.all() if link.certificate == certificate), None)

    def save(self, link: NexusLink) -> None:
        with self._change() as data:
            data["links"] = [item for item in data["links"] if item["link_id"] != link.link_id] + [asdict(link)]

    def change(self, link_id: str, **values) -> None:
        """Nothing happens when the link is not there any more."""
        with self._change() as data:
            data["links"] = [asdict(replace(NexusLink(**item), **values)) if item["link_id"] == link_id else item
                             for item in data["links"]]

    @staticmethod
    def new_id() -> str:
        return uuid.uuid4().hex

    # -- the environment of the person -------------------------------------

    def remember_environment(self) -> None:
        """Called by a command that the person started. A proxy address with a password is not kept."""
        found = {name: os.environ[name] for name in _ENVIRONMENT if os.environ.get(name)}
        with self._change() as data:
            data["environment"] = {name: value for name, value in found.items()
                                   if "proxy" not in name.lower() or "@" not in value}

    def apply_environment(self) -> None:
        for name, value in self._read().get("environment", {}).items():
            if name == "PATH":
                folders = os.environ.get("PATH", "").split(os.pathsep) + value.split(os.pathsep)
                os.environ["PATH"] = os.pathsep.join(dict.fromkeys(filter(None, folders)))
            else:
                os.environ.setdefault(name, value)
