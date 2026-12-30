"""The port of Nexus for other computers, with a real TLS connection and a certificate of its own."""

import asyncio
import contextlib
import ssl
from datetime import datetime, timedelta, timezone

from nexus_connector_core.console.link import LinkLost
from nexus_connector_core.console.pairing import digest, new_secret, pairing_code
from nexus_connector_core.console.remote import RemoteHost
from nexus_connector_core.console.websocket import WebSocketWire
from websockets.asyncio.server import serve


def make_certificate(path):
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "test")])
    now = datetime.now(timezone.utc)
    made = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
            .serial_number(1).not_valid_before(now - timedelta(days=1)).not_valid_after(now + timedelta(days=9))
            .sign(key, hashes.SHA256()))
    path.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                       serialization.NoEncryption()) + made.public_bytes(serialization.Encoding.PEM))
    return path, digest_of(made.public_bytes(serialization.Encoding.DER))


def digest_of(der):
    from nexus_connector_core.console.pairing import fingerprint
    return fingerprint(der)


class FakeNexus:
    """One process. Another object with the same certificate and port is a restarted one."""

    def __init__(self, certificate, port=0):
        self.pem, self.fingerprint = certificate
        self.port = port
        self.host = RemoteHost("studio", self._serve)
        self.tokens, self.taken, self.hellos, self.calls, self.codes = {}, set(), [], [], []
        self.allow = asyncio.Event()
        self.hold = None
        self._server = None

    async def _serve(self, op, given):
        self.calls.append(given)
        if self.hold is not None:
            await self.hold.wait()
        return {"status": 200, "type": "application/json", "body": '{"jsonrpc": "2.0", "id": 7, "result": {"ok": true}}'}

    async def start(self):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.pem)
        self._server = await serve(self._connection, "127.0.0.1", self.port, ssl=context, compression=None, ping_interval=None)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def stop(self):
        self.host.peer.drop()
        self._server.close()
        await self._server.wait_closed()

    async def _connection(self, connection):
        wire = WebSocketWire(connection)
        with contextlib.suppress(LinkLost):
            hello = await wire.receive_object()
            self.hellos.append(hello)
            wanted = hello.get("name")
            if wanted in self.taken:
                return await wire.send_object({"refused": "name_taken", "message": f"Another computer already has the name {wanted}."})
            if "pair" in hello:
                mine = new_secret()
                await wire.send_object({"number": mine})
                number = (await wire.receive_object())["number"]
                self.codes.append(pairing_code(certificate=self.fingerprint, token_hash=hello["pair"], computer=number, nexus=mine))
                name = wanted or "calm-otter"
                await wire.send_object({"wait": name})
                await self.allow.wait()
                self.tokens[hello["pair"]] = name
                return await wire.send_object({"allowed": name})
            key = digest(hello["token"])
            if key not in self.tokens:
                return await wire.send_object({"refused": "removed", "message": "This computer is not connected to Nexus any more."})
            self.tokens[key] = wanted or self.tokens[key]
            await wire.send_object({"welcome": self.tokens[key], "boot": self.host.peer.boot})
            wire.trust()
            await self.host.run(wire, str(hello["boot"]))
