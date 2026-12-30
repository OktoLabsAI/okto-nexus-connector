"""``connect ADDRESS`` before it reaches Nexus. ``tests/integration/test_links.py`` has the connection."""

import io
import os

import pytest

from okto_nexus_connector.cli.commands import connect_computer
from okto_nexus_connector.cli.main import build_parser
from okto_nexus_connector.cli.output import Output
from okto_nexus_connector.errors import ConnectorError


def test_the_address_is_what_nexus_shows():
    read = connect_computer.read_address
    assert read("192.168.0.10:8210") == ("192.168.0.10", 8210) and read("studio.local") == ("studio.local", 8210)
    assert read("https://studio.local:9000/") == ("studio.local", 9000) and read("[fe80::1]:8211") == ("fe80::1", 8211)
    for bad in ("", "host:port", "me:secret@host", "host/path", "host:99999"):
        with pytest.raises(ConnectorError, match="Give the address"):
            read(bad)


def test_the_flow_with_an_agent_key_is_still_there():
    args = build_parser().parse_args(["connect", "--server", "https://nexus.example", "--agent", "one"])
    assert args.address is None and args.server == "https://nexus.example"
    args = build_parser().parse_args(["connect", "10.0.0.5", "--name", "studio"])
    assert (args.address, args.name) == ("10.0.0.5", "studio")


@pytest.mark.skipif(os.name != "posix", reason="Windows has another answer.")
async def test_a_wrong_name_and_a_missing_nexus_are_explained(tmp_path):
    def run(*words):
        return connect_computer.run_connect_computer(build_parser().parse_args(["connect", *words]),
                                                     Output(json_mode=True, stream=io.StringIO()), tmp_path)

    with pytest.raises(ConnectorError, match="A name has up to"):
        await run("127.0.0.1", "--name", "two words")
    with pytest.raises(ConnectorError) as missing:
        await run("127.0.0.1:1")
    assert missing.value.code == "SERVER_UNREACHABLE" and "Connect a computer" in missing.value.action
    assert not (tmp_path / "links.json").exists()


async def test_windows_says_what_works_there(tmp_path, monkeypatch):
    monkeypatch.setattr(connect_computer.os, "name", "nt")
    args = build_parser().parse_args(["connect", "10.0.0.5"])
    with pytest.raises(ConnectorError, match="macOS or Linux"):
        connect_computer._check(args)
