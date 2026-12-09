"""Task 4 / Person 1: shared recursive fetching coordinator for all objects.

All graph mutations happen on one asyncio event loop, without an await in
between. The validation adapter owns semantic checks and permanent storage.
"""
import asyncio
import logging
from collections import defaultdict, deque
from dataclasses import dataclass, field

from config import errorType
from object_hash import calculate_objectid
from protocol import ObjectValidationError, sendMessage
from validation_adapter import ValidationAdapter

log = logging.getLogger('network')


@dataclass
class PendingObject:
    obj: dict
    sources: set = field(default_factory=set)
    missing: set[str] = field(default_factory=set)  # not yet received
    waiting: set[str] = field(default_factory=set)  # not yet validated
    timer: asyncio.TimerHandle | None = None
    processing: bool = False


class BlockProcessor:
    """Historical class name retained for compatibility; handles both types."""

    def __init__(self, object_store, broadcast, send_error, peer_writers,
                 *, validation=None, timeout=5.0, on_block_validated=None):
        self.store = object_store
        self.validation = validation or ValidationAdapter(object_store)
        self.broadcast = broadcast
        self.send_error = send_error
        self.peer_writers = peer_writers
        self.timeout = timeout
        self.on_block_validated = on_block_validated
        self.external_requests: dict[str, asyncio.TimerHandle] = {}
        self.pending: dict[str, PendingObject] = {}
        self.dependents: dict[str, set[str]] = defaultdict(set)
        self.requested_objects: set[str] = set()
        self.background_tasks: set[asyncio.Task] = set()

    def _spawn(self, coro):
        task = asyncio.create_task(coro)
        self.background_tasks.add(task)
        def done(task):
            self.background_tasks.discard(task)
            if not task.cancelled() and task.exception() is not None:
                log.error('Object processing task failed', exc_info=(type(task.exception()), task.exception(), task.exception().__traceback__))
        task.add_done_callback(done)
        return task

    def is_pending_or_requested(self, oid):
        return oid in self.pending or oid in self.requested_objects

    async def request_object(self, oid, writer=None):
    
        if self.store.has_object(oid) or self.is_pending_or_requested(oid):
            return False
        self.requested_objects.add(oid)
        self.external_requests[oid] = asyncio.get_running_loop().call_later(
            self.timeout, self._external_timeout, oid
        )
        writers = set(self.peer_writers())
        if writer is not None:
            writers.add(writer)
        self._spawn(self._request({oid}, writers))
        return True

    def _external_timeout(self, oid):
        self.external_requests.pop(oid, None)
        # A pending object may have acquired its own, later receipt deadline.
        if not self.dependents.get(oid):
            self.requested_objects.discard(oid)

    async def receive_block(self, block, writer):
        return await self.receive_object(block, writer)

    async def receive_object(self, obj, writer):
        oid = calculate_objectid(obj)
        if self.store.has_object(oid):
            return True
        if oid in self.pending:
            self.pending[oid].sources.add(writer)
            return True
        entry = PendingObject(obj, {writer})
        self.pending[oid] = entry
        self._on_received(oid)
        return await self._advance(oid, entry)

    def _on_received(self, oid):
        timer = self.external_requests.pop(oid, None)
        if timer is not None:
            timer.cancel()
        self.requested_objects.discard(oid)
        for dependent in tuple(self.dependents.get(oid, ())):
            entry = self.pending.get(dependent)
            if entry is not None:
                entry.missing.discard(oid)
                if not entry.missing and entry.timer is not None:
                    entry.timer.cancel()
                    entry.timer = None

    async def _advance(self, oid, entry):
        if self.pending.get(oid) is not entry or entry.processing:
            return True
        entry.processing = True
        try:
            waiting = self.validation.check(entry.obj)
            if waiting:
                entry.waiting = set(waiting)
                entry.missing = {dep for dep in waiting if dep not in self.pending}
                for dep in waiting:
                    self.dependents[dep].add(oid)
                if entry.missing:
                    # The deadline measures direct receipt, NOT recursive validity.
                    loop = asyncio.get_running_loop()
                    entry.timer = loop.call_later(self.timeout, self._timeout, oid, entry)
                    new_requests = entry.missing - self.requested_objects
                    self.requested_objects.update(new_requests)
                    if new_requests:
                        writers = set(self.peer_writers()) | entry.sources
                        self._spawn(self._request(new_requests, writers))
                entry.processing = False
                return True
            published = await self.validation.persist(entry.obj)
        except ObjectValidationError as exc:
            code = exc.error_type
            # A legacy validator may return UNKNOWN_OBJECT without IDs; report it.
            if code == errorType.UNKNOWN_OBJ:
                notices = self._abort(oid, errorType.UNFINDABLE_OBJ, exc.explanation)
                notices[0] = (entry, code, exc.explanation)
                await self._notify(notices)
                return True
            await self._notify(self._abort(oid, code, exc.explanation))
            return code == errorType.UNFINDABLE_OBJ
        except (OSError, NotImplementedError):
            log.exception('Could not validate/persist %s', oid)
            # Local implementation/storage errors are not evidence of peer fault.
            notices = self._abort(oid, errorType.UNFINDABLE_OBJ, f'Could not finish object {oid}.')
            await self._notify(notices[1:])
            return True
        # Keep the entry until persistence completes, so duplicates cannot race.
        self._remove(oid)
        try:
            if published:
                if entry.obj.get('type') == 'block' and self.on_block_validated is not None:
                    try:
                        await self.on_block_validated(oid, entry.obj)
                    except Exception:
                        # A chain-manager failure is local, not a peer error.
                        log.exception('Chain-tip callback failed for %s', oid)
                await self.broadcast(oid)
        finally:
            self._on_validated(oid)
        return True

    async def _request(self, ids, writers):
        async def send(writer, dep):
            if dep not in self.requested_objects:
                return
            try:
                await sendMessage(writer, {'type': 'getobject', 'objectid': dep})
            except (OSError, TimeoutError, RuntimeError):
                log.warning('Could not request object %s from peer', dep)
        await asyncio.gather(*(send(w, dep) for dep in sorted(ids) for w in writers))

    def _on_validated(self, oid):
        for dependent in tuple(self.dependents.pop(oid, ())):
            entry = self.pending.get(dependent)
            if entry is None:
                continue
            entry.waiting.discard(oid)
            if not entry.waiting:
                self._spawn(self._advance(dependent, entry))

    def _timeout(self, oid, entry):
        # Identity check prevents a stale timer affecting a later retry.
        if self.pending.get(oid) is not entry or not entry.missing:
            return
        self._spawn(self._notify(self._abort(
            oid, errorType.UNFINDABLE_OBJ,
            f'Objects still missing for {oid}: {", ".join(sorted(entry.missing))}'
        )))

    def _remove(self, oid):
        entry = self.pending.pop(oid, None)
        if entry is None:
            return None
        if entry.timer is not None:
            entry.timer.cancel()
        for dep in entry.waiting:
            users = self.dependents.get(dep)
            if users is not None:
                users.discard(oid)
                if not users:
                    self.dependents.pop(dep, None)
                    if dep not in self.external_requests:
                        self.requested_objects.discard(dep)
        return entry

    def _abort(self, root, code, explanation):
        """Remove the complete reverse closure before any network I/O."""
        notices = []
        queue = deque([root])
        seen = set()
        inherited = errorType.UNFINDABLE_OBJ if code == errorType.UNFINDABLE_OBJ else errorType.INV_ANC
        while queue:
            oid = queue.popleft()
            if oid in seen:
                continue
            seen.add(oid)
            queue.extend(self.dependents.pop(oid, ()))
            entry = self._remove(oid)
            if entry is not None:
                notices.append((entry, code if oid == root else inherited,
                                explanation if oid == root else f'Object {oid} depends on failed object {root}.'))
        return notices

    async def _notify(self, notices):
        by_writer = defaultdict(list)
        for entry, code, msg in notices:
            for writer in entry.sources:
                by_writer[writer].append((code, msg))
        async def notify_writer(writer, errors):
            disconnect = False
            try:
                for code, msg in errors:
                    disconnect |= code not in (errorType.UNFINDABLE_OBJ, errorType.UNKNOWN_OBJ)
                    await self.send_error(writer, code, msg)
            except (OSError, TimeoutError, RuntimeError):
                log.warning('Could not deliver object error')
            finally:
                if disconnect:
                    writer.close()
        await asyncio.gather(*(notify_writer(w, errors) for w, errors in by_writer.items()))

    async def close(self):
        for oid in list(self.pending):
            self._remove(oid)
        self.dependents.clear()
        for timer in self.external_requests.values():
            timer.cancel()
        self.external_requests.clear()
        self.requested_objects.clear()
        tasks = list(self.background_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self.background_tasks.clear()
