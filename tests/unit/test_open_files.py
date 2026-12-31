import asyncio

import pytest

from okto_nexus_connector.daemon import manager


def test_the_service_asks_for_more_open_files_before_it_serves(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setattr('nexus_connector_core.open_files.allow_many_open_files', lambda: seen.append('limit'))

    class Daemon:
        def __init__(self, *_, **__):
            seen.append('service')
            raise RuntimeError('stop here')

    monkeypatch.setattr('okto_nexus_connector.daemon.app.DaemonApp', Daemon)
    with pytest.raises(RuntimeError, match='stop here'):
        asyncio.run(manager.run_foreground(tmp_path))
    assert seen == ['limit', 'service']
