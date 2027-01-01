"""Connection-scoped lane attachment and approved execution composition."""
import asyncio
from dataclasses import asdict, dataclass, fields, replace
import time
import secrets

from nexus_connector_core import execute_capacity_control, CAPACITY_CONTRACT_REVISION, CapacityChangePublisher

from ..errors import ConnectorError
from ..transport.https_client import R4BindingView
from ..services.executor_registration import _identity, _profile
from ..services.r4_execution import R4ExecutionOwner
from ..services.r4_tickets import acquire_ticket
from ..services.r4_publications import current_publication_authority
from ..services.session_capabilities import SessionCapabilityOwner, ApprovedToolLaunchProvider
from .r4_inventory import reply_lost


@dataclass(frozen=True)
class _Lane:
    binding: object
    identity: object
    ticket: object
    deadline: float


class R4DaemonExecution:
    def __init__(self, control, http, *, native_factory=None, clock=time.monotonic, recovered_lanes=None):
        self.control, self.http, self.clock = control, http, clock
        self.store, self.vault, self.host = control.store, control.vault, control.host
        self.connection = control.connection
        self.native_factory = native_factory
        self.capabilities = SessionCapabilityOwner(self.store, self.vault, clock=clock)
        self.lanes = {}
        self.recovered_lanes = dict(recovered_lanes or {})
        self.owner = None
        self.closing = False
        self.draining = False
        self._close_task = None
        self.capacity_boot_id = 'capacity_' + secrets.token_hex(16)
        self.capacity_publisher = None
        if (self.host.capacity_enabled and CAPACITY_CONTRACT_REVISION in
                getattr(self.connection.state, 'control_capabilities', ())):
            self.capacity_publisher = CapacityChangePublisher(boot_id=self.capacity_boot_id,
                snapshot=self._capacity_snapshot, emit=self.connection.publish_capacity_change, clock=self.clock)

    async def _capacity_snapshot(self):
        service = await self.host.capacity_service(server_id=self.control.server_id,
            executor_id=self.control.executor_id, boot_id=self.capacity_boot_id, authority=self)
        await service.expire_unconsumed(limit=128)
        revision = await service.observe_capacity_revision()
        records = await asyncio.to_thread(self._bindings)
        if self.closing or self.control.connection is not self.connection or not self.connection.online:
            raise ConnectorError('CONTROL_DISCONNECTED', 'capacity_publication', 'The owner changed.')
        # A fresh hint asks the Server to assess exact context. It never
        # advertises every affinity as idle just because the link is ready.
        bindings = {key: 'RECOVERING' if self.draining else 'STALE_OBSERVATION' for key, lane in self.lanes.items()
            if records.get(key) == (lane.binding, lane.identity) and self.clock() < lane.deadline}
        return revision, bindings

    def begin_drain(self):
        self.draining = True
        if self.owner is not None:
            self.owner.begin_drain()
        if self.capacity_publisher is not None:
            self.capacity_publisher.tick()

    async def drain_status(self):
        if self.closing:
            return 'UNKNOWN'
        if self.capabilities.pending_count:
            return 'BUSY'
        return await self.owner.drain_status() if self.owner is not None else 'QUIESCENT'

    async def check_capacity_scope(self, request, *, action):
        """Core authority port backed by this authenticated execution owner.

        Historical lookup/cancellation may outlive an agent's lane revocation;
        neither grants native execution or access to a handoff payload. The
        ledger requires the exact original request in this host namespace.
        """
        scope = request.scope
        if (scope.server_id, scope.executor_id) != (self.control.server_id, self.control.executor_id):
            return 'NOT_AUTHORIZED'
        if self.closing or not self.connection.online or self.control.connection is not self.connection:
            return 'RECOVERING'
        if action in ('get', 'release'):
            return 'AVAILABLE'
        if self.draining:
            return 'RECOVERING'
        if scope.connection_generation != self.connection.state.connection_generation:
            return 'STALE_OBSERVATION'
        if not self.ready:
            return 'RECOVERING'
        projected = scope.to_dict() | {'connection_id': self.connection.state.connection_id}
        try:
            lane = await self._current(projected)
            if (lane.identity.credential_epoch != scope.credential_epoch
                    or not self.connection.is_attached(**{name: getattr(scope, name) for name in (
                        'binding_id', 'agent_id', 'credential_epoch', 'authorization_revision', 'configuration_revision')})):
                return 'NOT_AUTHORIZED'
            from ..services.execution_selection import validate_capacity_selection
            selected = await asyncio.to_thread(validate_capacity_selection, self.store, scope=scope.to_dict())
            current = await self._current(projected)
            if self.draining:
                return 'RECOVERING'
            if selected != current.binding or current != lane:
                return 'STALE_OBSERVATION'
        except ConnectorError as error:
            if error.code in ('PROFILE_DRIFT', 'STALE_GENERATION'):
                return 'STALE_OBSERVATION'
            return 'NOT_AUTHORIZED'
        except OSError:
            return 'RECOVERING'
        return 'AVAILABLE'

    async def capacity_control(self, frame):
        # The facade and productive gates must be enabled together in the host.
        service = await self.execution_capacity()
        return await execute_capacity_control(service, frame)

    async def execution_capacity(self):
        return await self.host.capacity_service(server_id=self.control.server_id,
            executor_id=self.control.executor_id, boot_id=self.capacity_boot_id, authority=self)

    @property
    def ready(self):
        return bool(not self.closing and self.lanes and self.owner is not None
                    and self.owner.failure is None and self.connection.online)

    def renewal_deadline(self):
        """Renew before the earliest lane expires, including recovered lanes."""
        return min((lane.deadline - 30 for lane in self.lanes.values()), default=float('inf'))

    async def renew_connection(self):
        deadline = await self.connection.renew_connection()
        for binding_id, lane in self.lanes.items():
            self.lanes[binding_id] = replace(lane, deadline=deadline)
        return deadline

    def _bindings(self):
        state = self.store.load()
        records = [r for r in state.execution_bindings if
                   (r.server_id, r.executor_id) == (self.control.server_id, self.control.executor_id)
                   and r.state == "APPROVED"]
        if records:
            profile = _profile(state, self.control.server_id)
            if profile.origin != self.http.origin or profile.base_url.rstrip("/") != self.http.base_url:
                raise ConnectorError("PROFILE_DRIFT", "r4_lanes",
                                     "The approved Server profile changed.")
        if len(records) > 256 or len({r.binding_id for r in records}) != len(records):
            raise ConnectorError("CAPACITY_EXCEEDED", "r4_lanes",
                                 "The approved lane selection is ambiguous or exceeds capacity.")
        return {r.binding_id: (r, _identity(state, r.server_id, r.agent_id)) for r in records}

    def _guard(self, frame):
        if self.closing or not self.connection.online:
            raise ConnectorError("CONTROL_DISCONNECTED", "r4_lanes", "The execution connection is closed.")
        if (frame["server_id"], frame["executor_id"], frame["connection_id"], frame["connection_generation"]) != (
                self.control.server_id, self.control.executor_id,
                self.connection.state.connection_id, self.connection.state.connection_generation):
            raise ConnectorError("SCOPE_MISMATCH", "r4_lanes", "The operation belongs to another connection.")
        lane = self.lanes.get(frame["binding_id"])
        if (lane is None or self.clock() >= lane.deadline or frame["agent_id"] != lane.binding.agent_id):
            raise ConnectorError("BINDING_NOT_AUTHORIZED", "r4_lanes", "The approved lane is no longer current.")
        return lane

    async def _current(self, frame):
        lane = self._guard(frame)
        if (await asyncio.to_thread(self._bindings)).get(frame["binding_id"]) != (lane.binding, lane.identity):
            raise ConnectorError("STALE_GENERATION", "r4_lanes", "The approved lane changed.")
        return self._guard(frame)

    async def _candidates(self, frame):
        lane = await self._current(frame)
        inventory = self.control.inventory_owner
        if inventory is None:
            raise ConnectorError('INVENTORY_NOT_FRESH', 'r4_launch',
                                 'The inventory producer is not ready.', retry_safe=True)
        batch = await inventory.require_batch(lane.binding.adapter_id)
        await self._current(frame)
        return batch.candidates

    async def _launch(self, frame):
        lane = await self._current(frame)
        key = await asyncio.to_thread(self.vault.resolve, lane.identity.secret_handle)
        await self._current(frame)
        result = await ApprovedToolLaunchProvider(self.capabilities, self.http, key, self.host,
            self.store, candidate_provider=self._candidates, require_current=self._guard,
            claude_presentation_enabled=getattr(self.connection, 'claude_presentation_enabled', False))(frame)
        await self._current(frame)
        return result

    async def _publish(self, frame):
        lane = await self._current(frame)
        try:
            await self.http.publish_operation_receipt(lane.ticket.ticket, frame=frame)
            return
        except ConnectorError as error:
            if error.stage != 'http' or error.code not in {'OUTCOME_UNKNOWN', 'EXECUTOR_OFFLINE'}:
                raise
        # Retry the journaled receipt once. Nexus accepts the same revision
        # and digest idempotently, with the lane revalidated for the retry.
        await asyncio.sleep(.25)
        lane = await self._current(frame)
        await self.http.publish_operation_receipt(lane.ticket.ticket, frame=frame)

    def _reviewed_replacement(self, lane, selected):
        if selected is None:
            return False
        binding, identity = selected
        old = lane.binding
        mutable = ("workspace_binding_id", "candidate_ref", "inventory_revision",
                   "realization_ref", "realization_revision", "realization_snapshot_digest")
        if (identity != lane.identity or binding.binding_revision != old.binding_revision + 1
                or replace(binding, binding_revision=old.binding_revision,
                    **{name: getattr(old, name) for name in mutable}) != old):
            return False
        current = {field.name: getattr(binding, field.name) for field in fields(R4BindingView)}
        matches = [record for record in self.store.load().binding_intents
            if (record.server_id, record.executor_id, record.agent_id,
                record.binding_id, record.replace_binding_id, record.status) ==
               (old.server_id, old.executor_id, old.agent_id, old.binding_id,
                old.binding_id, "APPLIED")
            and record.replacement_snapshot == asdict(old)
            and record.applied_binding == current]
        return len(matches) == 1

    async def _adopt_replacement(self, key, lane, selected):
        if not await asyncio.to_thread(self._reviewed_replacement, lane, selected):
            return False
        if not await self.host.binding_sessions_closed(
                server_id=lane.binding.server_id, executor_id=lane.binding.executor_id,
                binding_id=key):
            return False
        if (self.closing or not self.connection.online or self.clock() >= lane.deadline
                or (await asyncio.to_thread(self._bindings)).get(key) != selected
                or not await asyncio.to_thread(self._reviewed_replacement, lane, selected)):
            return False
        # Replacement changes local realization, not lane authority. Preserve
        # the exact ticket deadline, connection and unrelated native owners.
        self.lanes[key] = _Lane(selected[0], selected[1], lane.ticket, lane.deadline)
        return True

    async def sync(self):
        if self.closing:
            raise ConnectorError("RUNTIME_DRAINING", "r4_lanes", "The execution owner is draining.")
        if self.owner is not None and self.owner.failure is not None:
            raise self.owner.failure
        records = await asyncio.to_thread(self._bindings)
        for key, lane in self.lanes.items():
            if (self.clock() >= lane.deadline or
                    (records.get(key) != (lane.binding, lane.identity) and
                     not await self._adopt_replacement(key, lane, records.get(key)))):
                raise ConnectorError("RECONCILIATION_REQUIRED", "r4_lanes",
                                     "The execution lane requires authority reconciliation.")
        for binding_id, (binding, identity) in records.items():
            if binding_id in self.lanes or self.draining:
                continue
            recovered = current_publication_authority(self.recovered_lanes, binding, identity, self.clock())
            self.recovered_lanes.pop(binding_id, None)
            if recovered is not None:
                ticket = recovered.ticket
                deadline = recovered.deadline
            else:
                async def current():
                    if self.closing or not self.connection.online:
                        raise ConnectorError("CONTROL_DISCONNECTED", "r4_lanes", "The execution connection is closed.")
                    if (await asyncio.to_thread(self._bindings)).get(binding_id) != (binding, identity):
                        raise ConnectorError("STALE_GENERATION", "r4_lanes", "The approved identity changed.")
                try:
                    ticket, deadline = await acquire_ticket(self.store, self.vault, self.http,
                        binding, identity, require_current=current, clock=self.clock)
                except ConnectorError as error:
                    if not reply_lost(error) or not self.lanes:
                        raise
                    # The same request goes out again with the next poll. The
                    # other agents keep their connection.
                    continue
            if (ticket.executor_id != binding.executor_id or ticket.agent_id != binding.agent_id
                    or ticket.credential_epoch != identity.credential_epoch
                    or ticket.authorization_revision != binding.authorization_revision
                    or self.clock() >= deadline
                    or (await asyncio.to_thread(self._bindings)).get(binding_id) != (binding, identity)):
                raise ConnectorError("STALE_GENERATION", "r4_lanes", "The returned lane authority is stale.")
            lane_scope = dict(binding_id=binding_id,agent_id=binding.agent_id,credential_epoch=ticket.credential_epoch,
                authorization_revision=ticket.authorization_revision,configuration_revision=binding.configuration_revision)
            # The Server may send work right behind its attach reply.
            self.lanes[binding_id] = _Lane(binding, identity, ticket, deadline)
            try:
                if not self.connection.is_attached(**lane_scope):
                    await self.connection.attach_binding(ticket=ticket.ticket,**lane_scope)
                if (await asyncio.to_thread(self._bindings)).get(binding_id) != (binding, identity):
                    raise ConnectorError("STALE_GENERATION", "r4_lanes", "The binding changed during attachment.")
            except BaseException:
                self.lanes.pop(binding_id, None)
                raise
        if self.lanes and self.owner is None:
            self.owner = R4ExecutionOwner(self.connection, self.store, self.host,
                candidate_provider=self._candidates, launch_provider=self._launch,
                publish_receipt=self._publish, native_factory=self.native_factory,
                require_current=self._current, clock=self.clock,
                capacity_provider=self.execution_capacity if self.host.capacity_enabled else None)
            self.owner.start()
            if self.draining:
                self.owner.begin_drain()
        if self.capacity_publisher is not None:
            self.capacity_publisher.tick()

    async def close(self, *, preserve_leases=False, stop_event=None):
        if self._close_task is None:
            self.closing = True
            self._close_task = asyncio.create_task(
                self._close(preserve_leases=preserve_leases, stop_event=stop_event),
                name="r4-execution-cleanup")
        await asyncio.shield(self._close_task)

    async def _close(self, *, preserve_leases=False, stop_event=None):
        self.closing = True
        await self.connection.close()
        if self.capacity_publisher is not None:
            await self.capacity_publisher.aclose()
        if self.owner is not None:
            await self.owner.stop()
        await self.capabilities.close()
        if preserve_leases:
            self.control.cleanup_pending = True
            stop_event = stop_event if stop_event is not None else asyncio.Event()
            while True:
                try:
                    await self.host.wait_executor_leases(
                        server_id=self.control.server_id, executor_id=self.control.executor_id,
                        stop_event=stop_event)
                    break
                except Exception:
                    # Missing observation is not permission to shorten the
                    # already-granted lease. Keep the same host and retry.
                    if stop_event.is_set():
                        break
                    await asyncio.sleep(0.1)
        # Keep the HTTP client and Core stores owned while late native tool
        # producers settle. The caller retains this lifecycle task.
        while True:
            outcomes = await self.host.shutdown_executor(
                server_id=self.control.server_id, executor_id=self.control.executor_id)
            if all(outcome in ("graceful", "already_closed", "forced") for _, outcome in outcomes):
                break
            self.control.cleanup_pending = True
            await asyncio.sleep(0.1)
        self.control.cleanup_pending = False
