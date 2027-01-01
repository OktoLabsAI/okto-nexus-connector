"""Real Core finite replay and durable acknowledgment recovery."""
import asyncio
from types import SimpleNamespace
import pytest
from nexus_connector_core import RuntimeEvent, R4_PREVIEW_REVISION
from nexus_connector_core.journal import open_journal
from okto_nexus_connector.services.r4_events import R4EventPublisher, event_page
from okto_nexus_connector.storage.state_store import StateStore

SCOPE=dict(server_id="srv",executor_id="exe",binding_id="binding",agent_id="agent",
           session_id="session",stream_epoch="epoch")


@pytest.fixture
async def publisher(tmp_path):
    journal=await open_journal(tmp_path/"core.db")
    async def history(): return journal
    class Connection:
        online=True
        state=SimpleNamespace(connection_id="connection",connection_generation=1)
        calls=[]
        async def publish_events(self, **values):
            self.calls.append(values["events"])
            return dict(protocol_major=1,contract_revision=R4_PREVIEW_REVISION,type="event.ack",**SCOPE,
                        connection_id="connection",connection_generation=1,sequence=values["events"][-1]["sequence"])
    connection=Connection()
    owner=R4EventPublisher(connection,StateStore(tmp_path/"state.json"),SimpleNamespace(ensure_history_journal=history),
                           poll_seconds=.01,retry_seconds=.01)
    owner.store.register(SCOPE)
    try: yield owner,journal,connection
    finally:
        await owner.stop()
        await journal.aclose()


async def append(journal, count):
    for _ in range(count):
        await journal.record_event(RuntimeEvent("srv","exe","session","epoch",0,"text_delta",None,{"text":"Hello"}))


async def test_core_thread_configuration_is_forwarded_and_acknowledged_once(publisher):
    from nexus_connector_core.native.codex_thread_configuration import observe_thread_response

    owner, journal, connection = publisher
    payload = observe_thread_response({
        'model': 'fixture-model',
        'modelProvider': 'fixture-provider',
        'approvalPolicy': 'on-request',
        'sandbox': {'type': 'readOnly'},
        'instructionSources': [],
        'thread': {'turns': [{'text': 'not part of the observation'}]},
    }, method='thread/start', thread_id='fixture-thread')
    await journal.record_event(RuntimeEvent(
        'srv', 'exe', 'session', 'epoch', 0, 'lifecycle',
        'core/codex_thread_configuration', payload))
    assert await owner.step(SCOPE)
    assert len(connection.calls) == 1 and len(connection.calls[0]) == 1
    event = connection.calls[0][0]
    assert event['native_type'] == 'core/codex_thread_configuration'
    assert event['payload'] == payload
    assert event['payload']['fields']['instructionSources'] == {'status': 'reported', 'value': []}
    assert event['payload']['fields']['cwd'] == {'status': 'missing'}
    assert event['session_id'] == SCOPE['session_id']
    assert event['stream_epoch'] == SCOPE['stream_epoch']
    assert event.get('operation_id') is None
    assert owner.store.read(SCOPE)['remote_acked'] == 1
    assert owner.store.read(SCOPE)['core_applied'] == 1
    assert not await owner.step(SCOPE)
    assert len(connection.calls) == 1


async def test_large_event_upload_precedes_reference_and_retry_preserves_content(publisher):
    from nexus_connector_core.event_artifacts import event_reference, hydrate_event
    owner,journal,connection=publisher
    content='ação🙂'*18000
    await journal.record_event(RuntimeEvent('srv','exe','session','epoch',0,'tool_activity',None,{'text':content}))
    await append(journal,1)
    uploaded={}
    attempts=0
    async def upload(scope,event,raw):
        nonlocal attempts
        attempts+=1
        assert owner.store.read(SCOPE)['remote_acked']==0
        if attempts==1: raise OSError('lost upload ACK')
        assert hydrate_event(event,raw)['payload']['text']==content
        uploaded[event_reference(event)['artifact_id']]=raw
    connection.publish_event_artifact=upload
    original=connection.publish_events
    async def publish(**values):
        assert event_reference(values['events'][0])['artifact_id'] in uploaded
        return await original(**values)
    connection.publish_events=publish
    with pytest.raises(OSError): await owner.step(SCOPE)
    assert owner.store.read(SCOPE)['core_applied']==0
    assert await owner.step(SCOPE)
    assert owner.store.read(SCOPE)['core_applied']==2
    assert len(connection.calls)==1


@pytest.mark.parametrize("count",[0,1,127,128,129])
async def test_finite_snapshot_does_not_wait_for_a_full_batch(publisher,count):
    owner,journal,_=publisher
    await append(journal,count)
    page=await asyncio.wait_for(event_page(journal,SCOPE,0),1)
    assert len(page)==min(count,128)
    after=page[-1]["sequence"] if page else 0
    following=await asyncio.wait_for(event_page(journal,SCOPE,after),1)
    assert len(following)==max(0,count-128)


@pytest.mark.parametrize("fault",["read","send","core_ack","ack_progress"])
async def test_retry_without_new_event_converges_without_repeating_native_effect(publisher,monkeypatch,fault):
    owner,journal,connection=publisher
    await append(journal,1)
    failures=0
    if fault=="read":
        original=journal.events
        async def fail(cursor):
            nonlocal failures
            if failures==0:
                failures+=1
                raise OSError("Injected journal read failure.")
            async for event in original(cursor): yield event
        monkeypatch.setattr(journal,"events",fail)
    elif fault=="send":
        original=connection.publish_events
        async def fail(**values):
            nonlocal failures
            if failures==0:
                failures+=1
                raise OSError("Injected lost delivery.")
            return await original(**values)
        monkeypatch.setattr(connection,"publish_events",fail)
    elif fault=="core_ack":
        original=journal.acknowledge_events
        async def fail(*args):
            nonlocal failures
            if failures==0:
                failures+=1
                raise OSError("Injected Core acknowledgment failure.")
            return await original(*args)
        monkeypatch.setattr(journal,"acknowledge_events",fail)
    else:
        original=owner.store.advance
        def fail(scope, **changes):
            nonlocal failures
            if changes.get("core_applied") and failures==0:
                failures+=1
                raise OSError("Injected progress write failure.")
            return original(scope,**changes)
        monkeypatch.setattr(owner.store,"advance",fail)
    await owner.ensure(SCOPE)
    await owner.ensure(SCOPE)
    progress = None
    try:
        # This exercises durable FULL-sync SQLite writes, not a latency SLA.
        # Windows CI can spend several seconds flushing those writes; keep a
        # bounded deadline without making the observer monopolize the store.
        async with asyncio.timeout(15):
            while True:
                # Match the publisher: SQLite may wait on a writer, so the
                # observer must not block the event loop that drives recovery.
                progress = await asyncio.to_thread(owner.store.read, SCOPE)
                if progress['core_applied'] == 1:
                    break
                await asyncio.sleep(.05)
    except TimeoutError as error:
        from tests.unit.async_diagnostics import pending_task_locations
        counters = None if progress is None else {
            name: progress[name] for name in ('remote_acked', 'core_applied')}
        error.add_note(f'Event retry fault={fault}; injected={failures}; '
                       f'progress={counters}; sends={len(connection.calls)}\n' + pending_task_locations())
        raise
    assert failures==1 and len(owner.tasks)==1
    assert owner.store.read(SCOPE)["remote_acked"]==1
    assert len(connection.calls)==1
    await owner.stop()
    await owner.ensure(SCOPE)
    assert all(task.done() for task in owner.tasks.values())


async def test_recreated_publisher_applies_persisted_remote_ack_before_sending(publisher):
    owner,journal,connection=publisher
    await append(journal,1)
    owner.store.advance(SCOPE,remote_acked=1)
    recreated=R4EventPublisher(connection,StateStore(owner.store.path.with_name("state.json")),owner.host)
    try:
        assert not await recreated.step(SCOPE)
        assert recreated.store.read(SCOPE)["core_applied"]==1
        assert connection.calls==[]
    finally: await recreated.stop()


async def test_cancelled_stop_waiter_retains_core_ack_writer(publisher,monkeypatch):
    owner,journal,connection=publisher
    await append(journal,1)
    entered,release=asyncio.Event(),asyncio.Event()
    original=journal.acknowledge_events
    async def blocked(*args):
        entered.set()
        await release.wait()
        return await original(*args)
    monkeypatch.setattr(journal,"acknowledge_events",blocked)
    try:
        await owner.ensure(SCOPE)
        await asyncio.wait_for(entered.wait(),2)
        waiter=asyncio.create_task(owner.stop())
        await asyncio.sleep(0)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError): await waiter
        assert owner.store.read(SCOPE)["remote_acked"]==1
        assert owner.store.read(SCOPE)["core_applied"]==0
        release.set()
        await owner.stop()
        assert owner.store.read(SCOPE)["core_applied"]==1
        assert len(connection.calls)==1
    finally:
        release.set()


def test_stream_store_rejects_cross_binding_and_corrupted_identity(tmp_path):
    import sqlite3
    from okto_nexus_connector.storage.r4_events import R4EventStore
    from okto_nexus_connector.errors import ConnectorError
    store=R4EventStore(tmp_path/"events.db")
    store.register(SCOPE)
    store.register(SCOPE)
    foreign={**SCOPE,"binding_id":"foreign"}
    for action in (lambda:store.register(foreign),lambda:store.read(foreign),
                   lambda:store.advance(foreign,remote_acked=1)):
        with pytest.raises(ConnectorError) as refused: action()
        assert refused.value.code=="SCOPE_MISMATCH"
    store.advance(SCOPE,remote_acked=1)
    with pytest.raises(ConnectorError):
        store.advance(SCOPE,core_applied=2)
    assert store.read(SCOPE)["core_applied"]==0
    with sqlite3.connect(store.path) as conn:
        conn.execute("UPDATE streams SET metadata='{}'")
    with pytest.raises(ConnectorError) as refused: store.read(SCOPE)
    assert refused.value.code=="JOURNAL_UNAVAILABLE"


def test_accepted_terminal_checkpoint_frees_a_live_stream_slot_without_losing_ack(tmp_path):
    import hashlib
    import sqlite3
    from nexus_connector_core.protocol import canonical_json
    from okto_nexus_connector.storage.r4_events import R4EventStore
    from okto_nexus_connector.errors import ConnectorError

    store=R4EventStore(tmp_path/"events.db")
    store.register(SCOPE)
    store.advance(SCOPE,remote_acked=2)
    store.advance(SCOPE,core_applied=2)
    # Seed the exact lifetime frontier in one durable transaction; every row
    # still has a valid scope digest and the ordinary registration is tested.
    with sqlite3.connect(store.path) as conn:
        rows=[]
        for n in range(4095):
            scope={**SCOPE,"session_id":f"historic-{n}"}
            raw=canonical_json(scope).decode()
            rows.append((scope["server_id"],scope["executor_id"],scope["session_id"],
                         scope["stream_epoch"],raw,hashlib.sha256(raw.encode()).hexdigest()))
        conn.executemany("INSERT INTO streams(server_id,executor_id,session_id,stream_epoch,metadata,digest) "
                         "VALUES (?,?,?,?,?,?)",rows)
    fresh={**SCOPE,"session_id":"fresh"}
    with pytest.raises(ConnectorError,match='CAPACITY_EXCEEDED'):
        store.register(fresh)
    store.retire(SCOPE,sequence=2,release_id="release-accepted",release_digest="a"*64)
    store.retire(SCOPE,sequence=2,release_id="release-accepted",release_digest="a"*64)
    assert store.read(SCOPE)["remote_acked"]==store.read(SCOPE)["core_applied"]==2
    with pytest.raises(ConnectorError,match='SCOPE_MISMATCH'):
        store.retire(SCOPE,sequence=2,release_id="another",release_digest="a"*64)
    with pytest.raises(ConnectorError,match='STALE_GENERATION'):
        store.register(SCOPE)
    store.register(fresh)
    assert store.read(fresh)["core_applied"]==0


def test_reading_a_stream_does_not_write_and_does_not_wait_for_a_writer(tmp_path):
    import sqlite3
    import time
    from okto_nexus_connector.storage.r4_events import R4EventStore

    store=R4EventStore(tmp_path/"events.db")
    store.register(SCOPE)
    store.advance(SCOPE,remote_acked=3)
    # The change counter of SQLite grows with each commit that wrote the file.
    written=lambda: int.from_bytes(store.path.read_bytes()[24:28],"big")
    before=written()
    writer=sqlite3.connect(store.path,isolation_level=None)
    try:
        writer.execute("BEGIN IMMEDIATE")
        started=time.monotonic()
        for _ in range(20):
            assert store.read(SCOPE)["remote_acked"]==3
            assert len(store.page("srv","exe")[0])==1
        assert time.monotonic()-started<5
    finally:
        writer.close()
    assert written()==before


@pytest.mark.parametrize("version",[0,1])
def test_store_of_an_older_connector_is_completed_once(tmp_path,version):
    import sqlite3
    from okto_nexus_connector.storage.r4_events import R4EventStore

    store=R4EventStore(tmp_path/"events.db")
    store.register(SCOPE)
    store.advance(SCOPE,remote_acked=1)
    with sqlite3.connect(store.path) as conn:
        conn.execute("DROP TABLE terminal_streams")
        conn.execute(f"PRAGMA user_version={version}")
    assert R4EventStore(store.path).read(SCOPE)["remote_acked"]==1
    with sqlite3.connect(store.path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0]==2
        assert conn.execute("SELECT count(*) FROM terminal_streams").fetchone()[0]==0


def test_store_of_a_newer_connector_is_refused_unchanged(tmp_path):
    import sqlite3
    from okto_nexus_connector.errors import ConnectorError
    from okto_nexus_connector.storage.r4_events import R4EventStore

    store=R4EventStore(tmp_path/"events.db")
    store.register(SCOPE)
    with sqlite3.connect(store.path) as conn: conn.execute("PRAGMA user_version=3")
    before=store.path.read_bytes()
    for action in (lambda:store.read(SCOPE),lambda:store.register(SCOPE),lambda:store.page("srv","exe")):
        with pytest.raises(ConnectorError,match="VERSION_INCOMPATIBLE"): action()
    assert store.path.read_bytes()==before


def test_many_first_users_create_one_store(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from okto_nexus_connector.storage.r4_events import R4EventStore

    scopes=[{**SCOPE,"session_id":f"session-{n}"} for n in range(16)]
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda scope: R4EventStore(tmp_path/"events.db").register(scope),scopes))
    assert len(R4EventStore(tmp_path/"events.db").page("srv","exe")[0])==16
