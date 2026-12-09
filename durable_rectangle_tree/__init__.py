"""Embedded durable rectangle index. See README.md for the public API."""
from collections import Counter
from contextlib import contextmanager
import fcntl
import os
import secrets
import threading
import time

from ._changes import BACKLOG_LIMIT, ChangeStore
from ._disk import Disk, FRAME_SIZE, Root, TOTAL, WRITE_LIMIT
from ._tree import Corruption, Edit, IndexErrorBase, MAX_OBJECTS, PAGE, layout, overlaps, rectangle

__all__ = ['Index', 'IndexErrorBase', 'Corruption']


def _barrier(name):
    # Private instrumentation seam for deterministic process tests.
    pass


class Index:
    def __init__(self, directory):
        self._disk = Disk(directory)
        self._lock_fd = None
        try:
            self._lock_fd = os.open(self._disk.directory / 'LOCK',
                                    os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            try:
                fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise IndexErrorBase('directory already open', 'busy') from exc
            self._root, self._objects = self._disk.recover()
            self._changes = ChangeStore(self._disk.directory)
            self._changes.recover(self._root.version)
            self._stream_visible = self._root.version
        except BaseException:
            if self._lock_fd is not None:
                os.close(self._lock_fd)
            os.close(self._disk.dir_fd)
            raise
        self._state = threading.Condition()
        self._write = threading.Lock()
        self._write_slots = threading.BoundedSemaphore(2)
        self._read_slots = threading.BoundedSemaphore(8)
        self._mutations = 0
        self._views = {}
        self._pins = Counter()
        self._retired = set()
        self._metrics = Counter(splits=0, condensed=0, compactions=0, reclaimed_bytes=0)
        self._failed = False
        self._closing = False
        self._closed = False
        self._janitor = threading.Thread(target=self._expire_loop, daemon=True)
        self._janitor.start()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _ready(self):
        if self._closing or self._failed:
            raise IndexErrorBase('index unavailable, reopen to recover', 'unavailable')

    def _expire_loop(self):
        with self._state:
            while not self._closing:
                self._expire()
                self._state.wait(0.25)

    def _expire(self):
        now = time.monotonic()
        for token, (root, deadline) in list(self._views.items()):
            if now >= deadline:
                del self._views[token]
                self._unpin(root)

    def _reclaim(self):
        if self._failed:
            return
        for generation in sorted(self._retired - self._pins.keys()):
            try:
                sizes = self._disk.files()
                names = {f'pages.{generation}', f'wal.{generation}'} & sizes.keys()
                self._disk.remove(names)
            except OSError:
                # A later release, status call, or recovery can retry cleanup.
                continue
            self._metrics['reclaimed_bytes'] += sum(sizes[name] for name in names)
            self._retired.remove(generation)

    def _unpin(self, root):
        self._pins[root.generation] -= 1
        if not self._pins[root.generation]:
            del self._pins[root.generation]
        self._reclaim()
        self._state.notify_all()

    def close(self):
        with self._state:
            if self._closing:
                self._state.wait_for(lambda: self._closed)
                return
            self._closing = True
            for root, _ in self._views.values():
                self._unpin(root)
            self._views.clear()
            self._state.notify_all()
            self._state.wait_for(lambda: not self._pins and not self._mutations)
            os.close(self._disk.dir_fd)
            os.close(self._lock_fd)
            self._closed = True
            self._state.notify_all()
        self._janitor.join()

    def open_view(self):
        with self._state:
            self._ready()
            self._expire()
            if len(self._views) >= 6:
                raise IndexErrorBase('view capacity exhausted', 'capacity')
            token = secrets.token_hex(16)
            root = self._root
            self._views[token] = root, time.monotonic() + 60
            self._pins[root.generation] += 1
            return {'view': token, 'version': root.version}

    def close_view(self, view):
        with self._state:
            self._expire()
            if type(view) is not str or view not in self._views:
                raise IndexErrorBase('unknown or expired view', 'expired')
            root, _ = self._views.pop(view)
            self._unpin(root)

    def intersect(self, view, window):
        window = rectangle(window)
        if not self._read_slots.acquire(blocking=False):
            raise IndexErrorBase('reader capacity exhausted', 'busy')
        root = None
        try:
            with self._state:
                self._ready()
                self._expire()
                if type(view) is not str or view not in self._views:
                    raise IndexErrorBase('unknown or expired view', 'expired')
                root, deadline = self._views[view]
                deadline = min(deadline, time.monotonic() + 10)
                self._pins[root.generation] += 1
            ids = set()
            reads = pruned = 0
            if root.page:
                with self._disk.path('pages', root.generation).open('rb') as f:
                    stack = [root.page]
                    while stack:
                        if time.monotonic() >= deadline:
                            raise IndexErrorBase('query deadline exceeded', 'timeout')
                        node = self._disk.read(f.fileno(), stack.pop(), root.pages)
                        reads += 1
                        if reads == 1:
                            _barrier('read_root')
                        for key, rect in node.entries:
                            hit = overlaps(rect, window)
                            if node.level:
                                if hit:
                                    stack.append(key)
                                else:
                                    pruned += 1
                            elif hit:
                                ids.add(key)
                        if reads > MAX_OBJECTS * 2 or len(ids) > MAX_OBJECTS:
                            raise Corruption('query tree exceeds limits')
            if time.monotonic() >= deadline:
                raise IndexErrorBase('query deadline exceeded', 'timeout')
            return {'version': root.version, 'ids': sorted(ids), 'page_reads': reads, 'pruned': pruned}
        finally:
            if root is not None:
                with self._state:
                    self._unpin(root)
            self._read_slots.release()

    @contextmanager
    def _mutation(self):
        with self._state:
            self._ready()
            if not self._write_slots.acquire(blocking=False):
                raise IndexErrorBase('mutation queue full', 'busy')
            self._mutations += 1
        try:
            if not self._write.acquire(timeout=10):
                raise IndexErrorBase('mutation queue deadline exceeded', 'timeout')
            try:
                with self._state:
                    self._ready()
                yield
            finally:
                self._write.release()
        finally:
            with self._state:
                self._mutations -= 1
                self._write_slots.release()
                self._state.notify_all()

    def _commit(self, root, previous, pages, checkpoint, objects, edit=None, changes=None):
        with self._state:
            self._disk.preflight(len(pages) * PAGE + FRAME_SIZE, 2 if checkpoint else 0,
                                 TOTAL if checkpoint else WRITE_LIMIT)
        phase = 'compact' if checkpoint else 'apply'
        preparation_error = None
        try:
            try:
                self._disk.prepare(root, previous, pages, checkpoint, _barrier)
            except OSError as exc:
                if checkpoint:
                    # The authoritative root was untouched. Remove any newly
                    # created checkpoint files before allowing another attempt.
                    candidates = {f'{kind}.{root.generation}' for kind in ('pages', 'wal')}
                    self._disk.remove(candidates & self._disk.files().keys())
                    preparation_error = exc
                else:
                    raise
            if preparation_error is None:
                if changes is not None:
                    # The change record precedes ROOT publication, so recovery
                    # can always reconcile a dangling record with the tree.
                    self._changes.append(root.version, changes)
                _barrier(phase + '_before_root')
                self._disk.publish(root)
                _barrier(phase + '_after_root')
        except BaseException:
            with self._state:
                self._failed = True
            raise
        if preparation_error is not None:
            raise preparation_error
        with self._state:
            self._root = root
            self._stream_visible = root.version
            if checkpoint:
                self._retired.add(root.generation - 1)
                self._metrics['compactions'] += 1
                self._reclaim()
            else:
                self._objects = objects
                self._metrics['splits'] += edit.splits
                self._metrics['condensed'] += edit.condensed
        return {'version': root.version, 'generation': root.generation}

    def apply(self, expected_version, operations):
        if type(expected_version) is not int or not 0 <= expected_version < 1 << 64:
            raise IndexErrorBase('invalid expected version')
        if type(operations) not in (list, tuple) or not 1 <= len(operations) <= 32:
            raise IndexErrorBase('expected 1 to 32 operations')
        with self._mutation():
            previous = self._root
            if expected_version != previous.version:
                raise IndexErrorBase('logical version has changed', 'conflict')
            if previous.version == (1 << 64) - 1:
                raise IndexErrorBase('version space exhausted', 'capacity')
            with self._state:
                if self._changes.enabled and self._changes.backlog(self._stream_visible) >= BACKLOG_LIMIT:
                    raise IndexErrorBase(
                        f'subscriber backlog limit of {BACKLOG_LIMIT} reached', 'capacity')
            objects = self._objects.copy()
            planned = []
            change_map = {}
            for op in operations:
                if type(op) is not dict or type(op.get('id')) is not int or not 0 <= op['id'] < 1 << 63:
                    raise IndexErrorBase('invalid operation or ID')
                key = op['id']
                if op.get('op') == 'insert' and op.keys() == {'op', 'id', 'rect'}:
                    if key in objects:
                        raise IndexErrorBase('insert ID already exists')
                    before = self._objects.get(key)
                    rect = objects[key] = rectangle(op['rect'])
                    if len(objects) > MAX_OBJECTS:
                        raise IndexErrorBase('object capacity exhausted', 'capacity')
                    planned.append(('insert', (key, rect)))
                    if before is None:
                        change_map[key] = (None, rect)
                    else:
                        change_map[key] = (before, rect)
                elif op.get('op') == 'delete' and op.keys() == {'op', 'id'}:
                    if key not in objects:
                        raise IndexErrorBase('delete ID does not exist')
                    before = self._objects[key]
                    rect = objects.pop(key)
                    planned.append(('delete', (key, rect)))
                    after = objects.get(key)
                    if before == after:
                        change_map.pop(key, None)
                    else:
                        change_map[key] = (before, after)
                else:
                    raise IndexErrorBase('invalid operation fields')
            changes = [(key, before, after)
                       for key, (before, after) in sorted(change_map.items())
                       if before != after]
            with self._disk.path('pages', previous.generation).open('rb') as f:
                edit = Edit(lambda page: self._disk.read(f.fileno(), page, previous.pages))
                ref = previous.page
                for action, item in planned:
                    ref = edit.insert(ref, item) if action == 'insert' else edit.delete(ref, item)
                height = edit.node(ref).level + 1 if ref else 0
                page, pages = layout(ref, previous.pages + 1)
            root = Root(previous.generation, previous.version + 1, page, previous.pages + len(pages),
                        previous.wal + FRAME_SIZE, len(objects), height)
            return self._commit(root, previous, pages, False, objects, edit,
                                changes if self._changes.enabled else None)

    def compact(self):
        with self._mutation():
            old = self._root
            if old.generation == (1 << 64) - 1:
                raise IndexErrorBase('generation space exhausted', 'capacity')
            start = Root(old.generation + 1, old.version, 0, 0, 0, old.count, old.height)
            with self._disk.path('pages', old.generation).open('rb') as f:
                page, pages = layout(old.page, 1, lambda key: self._disk.read(f.fileno(), key, old.pages))
            root = Root(start.generation, old.version, page, len(pages), FRAME_SIZE, old.count, old.height)
            return self._commit(root, start, pages, True, None)

    def enable_subscription(self):
        with self._state:
            self._ready()
            self._changes.enable(self._root.version)
            self._stream_visible = self._root.version
            return {'enabled': True, 'version': self._changes.head,
                    'acknowledged': self._changes.ack}

    def read_changes(self, start):
        with self._state:
            self._ready()
            version, changes = self._changes.read(start, self._stream_visible)
            return {'version': version, 'changes': changes,
                    'committed_version': self._stream_visible,
                    'acknowledged': self._changes.ack, 'backlog': self._changes.backlog(self._stream_visible)}

    def acknowledge(self, version):
        with self._state:
            self._ready()
            acknowledged = self._changes.acknowledge(version, _barrier)
            return {'acknowledged': acknowledged,
                    'committed_version': self._stream_visible,
                    'backlog': self._changes.backlog(self._stream_visible)}

    def status(self):
        with self._state:
            self._ready()
            self._expire()
            self._reclaim()
            root = self._root
            sizes = self._disk.files()
            pending = sum(sizes.get(f'{kind}.{g}', 0) for g in self._retired for kind in ('pages', 'wal'))
            result = dict(version=root.version, generation=root.generation, height=root.height,
                          objects=root.count, occupied_bytes=sum(sizes.values()), views=len(self._views),
                          pending_reclaim_bytes=pending, root_page=root.page, committed_pages=root.pages,
                          committed_wal_bytes=root.wal, **self._metrics)
            if self._changes.enabled:
                result['subscription'] = {
                    'enabled': True, 'committed_version': self._stream_visible,
                    'acknowledged': self._changes.ack,
                    'backlog': self._changes.backlog(self._stream_visible),
                    'backlog_limit': BACKLOG_LIMIT,
                    'change_stream_bytes': self._changes.stream_bytes(),
                    'subscriber_bytes': self._changes.subscriber_bytes()}
            return result
