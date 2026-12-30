"""Reconnect all configured servers through a graceful daemon restart."""
import asyncio

from ...daemon import manager
from ...errors import ConnectorError
from ...platform import paths
from ...storage.state_store import StateStore


def _links(root):
    """The connections that ``connect ADDRESS`` made, as the daemon tells them. They need no restart."""
    if not manager.status(root).ipc_ok:
        return []
    with manager.connect(root) as client:
        client.call('links.reconnect')
        return client.call('status').get('result', {}).get('links', [])


async def _reconnect_links(output, root):
    """Whether that was all. ``daemon restart`` would close the terminals that Nexus opened here."""
    links = await asyncio.to_thread(_links, root)
    if not links:
        return False
    output.line(f'Connecting again to {len(links)} Nexus. Open terminals continue; use status to check.')
    if not (await asyncio.to_thread(StateStore(paths.state_file(root)).read_snapshot)).servers:
        return True
    terminals = sum(link['terminals'] for link in links)
    if terminals:
        output.line(f'The connections with an agent key were not restarted, because Nexus has {terminals} open terminals '
                    'here. To restart them and close the terminals, run: okto-nexus-connector daemon restart')
    return terminals > 0


async def run_reconnect(args, output, root):
    if await _reconnect_links(output, root):
        return dict(reconnect_requested=True, scope='links') if output.json_mode else None
    output.line('Reconnecting all configured connections: draining and restarting the daemon…')
    stopped = await asyncio.to_thread(manager.stop, root, timeout=30)
    if stopped.get('was_running') and not stopped.get('stopped'):
        raise ConnectorError('OPERATION_CONFLICT', 'reconnect',
            'The daemon is still draining. Reconnection was not started; inspect status and logs, then retry.')
    started = await asyncio.to_thread(manager.start, root)
    output.line('Daemon ready. All configured connections will reconnect asynchronously; use status to check progress.')
    return dict(reconnect_requested=True, scope='all', daemon=started)
