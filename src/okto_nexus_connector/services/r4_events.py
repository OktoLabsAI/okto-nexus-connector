"""One bounded publisher per Core stream, with retained ACK application."""
import asyncio
from dataclasses import asdict
from nexus_connector_core import CoreError, EventCursor, encode_r4_frame
from nexus_connector_core.protocol import canonical_json
from nexus_connector_core.event_artifacts import externalize_event
from ..storage.r4_events import R4EventStore, FIELDS

# Polls without an event before the follower of a closed session ends.
QUIET_POLLS = 20


async def event_page(journal, scope, after, publish_artifact=None):
    """Read a finite journal snapshot, never the runtime's continuous follower."""
    iterator = journal.events(EventCursor(scope["server_id"],scope["executor_id"],
                                         scope["session_id"],scope["stream_epoch"],after))
    events=[]
    size=0
    try:
        async for event in iterator:
            value=asdict(event)
            if value["operation_id"] is None: value.pop("operation_id")
            raw=canonical_json(value)
            if any(value[k]!=scope[k] for k in ("server_id","executor_id","session_id","stream_epoch")):
                raise CoreError("EVENT_SESSION_MISMATCH","r4_event")
            if value["sequence"] != after+len(events)+1:
                raise CoreError("EVENT_GAP","r4_event")
            value, artifact = externalize_event(value)
            if artifact is not None:
                if publish_artifact is None:
                    raise CoreError('VERSION_INCOMPATIBLE','event_artifact')
                await publish_artifact(scope, value, artifact)
                raw = canonical_json(value)
            if size+len(raw)>768*1024: break
            events.append(value)
            size+=len(raw)
            if len(events)==128: break
    finally:
        close = getattr(iterator,'aclose',None)
        if close is not None:
            await close()
    return events


class R4EventPublisher:
    def __init__(self, connection, store, host, *, max_streams=64, poll_seconds=.25, retry_seconds=.5):
        if type(max_streams) is not int or max_streams<1 or min(poll_seconds,retry_seconds)<=0:
            raise ValueError("Invalid event publisher limits.")
        self.connection,self.host=connection,host
        self.store=R4EventStore.for_state(store)
        self.max_streams,self.poll_seconds,self.retry_seconds=max_streams,poll_seconds,retry_seconds
        self.tasks={}
        self._finished=set()
        self.errors={}
        self._stopped=asyncio.Event()
        self._busy = 0

    def finish(self, scope):
        """The session is over: its follower takes no place and ends when it is quiet."""
        self._finished.add(self.store.key(scope))

    def _full(self):
        return len(self.tasks.keys()-self._finished)>=self.max_streams

    async def ensure(self, scope, *, over=False):
        if self._stopped.is_set(): return
        scope={k:scope[k] for k in FIELDS}
        key=self.store.key(scope)
        if key not in self.tasks and not over and self._full():
            raise CoreError("CAPACITY_EXCEEDED","r4_event")
        await asyncio.to_thread(self.store.register,scope)
        if self._stopped.is_set(): return
        if over: self._finished.add(key)  # Its follower can have ended during the wait.
        task=self.tasks.get(key)
        if task is None or task.done():
            if key not in self.tasks and not over and self._full():
                raise CoreError('CAPACITY_EXCEEDED','r4_event')
            self.tasks[key]=asyncio.create_task(self._follow(scope),name="r4-event-publisher")

    async def step(self, scope):
        self._busy += 1
        try:
            return await self._step(scope)
        finally:
            self._busy -= 1

    async def quiescent(self):
        if self._busy or self.errors:
            return False
        state = self.connection.state
        after, high = 0, None
        journal = await self.host.ensure_history_journal()
        while True:
            rows, high = await asyncio.to_thread(self.store.page, state.server_id, state.executor_id,
                                                after=after, high=high)
            if not rows:
                break
            for after, row in rows:
                if row['remote_acked'] != row['core_applied']:
                    return False
                scope = row['scope']
                iterator = journal.events(EventCursor(scope['server_id'], scope['executor_id'],
                    scope['session_id'], scope['stream_epoch'], row['core_applied']))
                try:
                    if await anext(iterator, None) is not None:
                        return False
                finally:
                    close = getattr(iterator, 'aclose', None)
                    if close is not None:
                        await close()
        return not self._busy and not self.errors

    async def _step(self, scope):
        state=await asyncio.to_thread(self.store.read,scope)
        journal=await self.host.ensure_history_journal()
        cursor=EventCursor(scope["server_id"],scope["executor_id"],scope["session_id"],scope["stream_epoch"])
        if state["remote_acked"]>state["core_applied"]:
            await journal.acknowledge_events(cursor,state["remote_acked"])
            await asyncio.to_thread(self.store.advance,scope,core_applied=state["remote_acked"])
            state["core_applied"]=state["remote_acked"]
        if self._stopped.is_set(): return False
        events=await event_page(journal,scope,state["core_applied"],
                                getattr(self.connection,'publish_event_artifact',None))
        if not events or self._stopped.is_set(): return False
        ack=await self.connection.publish_events(**{k:scope[k] for k in ("binding_id","agent_id","session_id","stream_epoch")},events=events)
        # Validate even a custom transport port; never trust an unrelated ACK.
        from nexus_connector_core import decode_r4_frame
        ack=decode_r4_frame(encode_r4_frame(ack))
        if ack["type"]!="event.ack" or any(ack[k]!=scope[k] for k in FIELDS) or any(
                ack[k]!=getattr(self.connection.state,k) for k in ("connection_id","connection_generation")) or ack["sequence"]!=events[-1]["sequence"]:
            raise CoreError("EVENT_SESSION_MISMATCH","r4_event_ack")
        await asyncio.to_thread(self.store.advance,scope,remote_acked=ack["sequence"])
        await journal.acknowledge_events(cursor,ack["sequence"])
        await asyncio.to_thread(self.store.advance,scope,core_applied=ack["sequence"])
        return True

    async def _follow(self, scope):
        key=self.store.key(scope)
        quiet=0
        while not self._stopped.is_set() and self.connection.online:
            delay=self.poll_seconds
            try:
                more=await self.step(scope)
                self.errors.pop(key,None)
                quiet=quiet+1 if key in self._finished and not more else 0
                if more: continue
                if key in self._finished and quiet>=QUIET_POLLS:
                    self._finished.discard(key)
                    self.tasks.pop(key,None)
                    return
            except Exception as error:
                self.errors[key]=getattr(error,"code","JOURNAL_UNAVAILABLE")
                delay=self.retry_seconds
            try:
                await asyncio.wait_for(self._stopped.wait(),delay)
            except TimeoutError:
                pass

    async def stop(self):
        self._stopped.set()
        # A step can be writing remote ACK progress or applying it to Core.
        # Retain that producer when its caller cancels the stop wait.
        await asyncio.shield(asyncio.gather(*self.tasks.values(),return_exceptions=True))
