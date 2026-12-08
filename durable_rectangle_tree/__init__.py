"""Embedded durable rectangle index. See README.md for the public API."""
from collections import Counter
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
import secrets
import threading
import time

from ._disk import (Disk, FRAME_SIZE, REQUEST_KEEP, REQUEST_LIMIT, REQUEST_NAME,
                    REQUEST_RECORD_SIZE, RequestRecord, Root, TOTAL, WRITE_LIMIT)
from ._tree import Corruption, Edit, IndexErrorBase, MAX_OBJECTS, PAGE, layout, overlaps, rectangle

__all__ = ['Index', 'IndexErrorBase', 'Corruption']


def _barrier(name):
    # Private instrumentation seam for deterministic process tests.
    pass


def _request_id(value):
    """Validate the 1 to 64 byte printable-ASCII request identifier."""
    if isinstance(value, str):
        try:
            raw = value.encode('ascii')
        except UnicodeEncodeError as exc:
            raise IndexErrorBase('request_id must be 1 to 64 printable ASCII bytes', 'input') from exc
    elif type(value) is bytes:
        raw = value
    else:
        raise IndexErrorBase('request_id must be a printable ASCII string')
    if not 1 <= len(raw) <= REQUEST_LIMIT or any(not 0x20 <= byte <= 0x7e for byte in raw):
        raise IndexErrorBase('request_id must be 1 to 64 printable ASCII bytes', 'input')
    return raw


def _operations_digest(operations):
    """Canonical fingerprint: field order and JSON whitespace never matter,
    while the ordered list of operations does."""
    try:
        canonical = json.dumps(operations, sort_keys=True, separators=(',', ':'),
                               allow_nan=False).encode('utf-8')
    except (TypeError, ValueError) as exc:
        raise IndexErrorBase('operations contain values that cannot be identified', 'input') from exc
    return hashlib.sha256(canonical).digest()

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
            self._root, self._objects, request_records = self._disk.recover()
        except BaseException:
            if self._lock_fd is not None:
                os.close(self._lock_fd)
            os.close(self._disk.dir_fd)
            raise
        # Keyed by (expected version, request id); independent of connections.
        self._requests = {(record.expected_version, record.request_id): record
                          for record in request_records}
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

    def _commit(self, root, previous, pages, checkpoint, objects, edit=None, request=None):
        extra_files = 0
        if request is not None:
            with self._state:
                if REQUEST_NAME not in self._disk.files():
                    extra_files = 1
        with self._state:
            self._disk.preflight(len(pages) * PAGE + FRAME_SIZE +
                                 (REQUEST_RECORD_SIZE if request is not None else 0),
                                 2 if checkpoint else extra_files,
                                 TOTAL if checkpoint else WRITE_LIMIT)
        phase = 'compact' if checkpoint else 'apply'
        preparation_error = None
        try:
            try:
                self._disk.prepare(root, previous, pages, checkpoint, _barrier)
                if request is not None:
                    # Fsync the identified outcome before ROOT publication, so a
                    # replay after any kill either finds the result or replays once.
                    with self._state:
                        kept, pruned = self._retained_requests(root.version)
                        record = RequestRecord(request[0], root.version, root.generation,
                                               request[1], request[2])
                        if pruned:
                            # An older record left the 48-version window: rewrite
                            # the log atomically instead of letting it grow.
                            self._disk.rewrite_requests([*kept, record])
                        else:
                            self._disk.append_request(record)
                        # Commit the in-memory index only after the durable write.
                        self._requests = {(entry.expected_version, entry.request_id): entry
                                          for entry in (*kept, record)}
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
            if checkpoint:
                self._retired.add(root.generation - 1)
                self._metrics['compactions'] += 1
                self._reclaim()
            else:
                self._objects = objects
                self._metrics['splits'] += edit.splits
                self._metrics['condensed'] += edit.condensed
        return {'version': root.version, 'generation': root.generation}

    def _retained_requests(self, new_version):
        """Pure calculation of the records in the most recent 48-version window and
        whether any record leaves it; engine state is updated only after the
        durable write succeeds."""
        ordered = sorted(self._requests.values(), key=lambda record: record.version)
        floor = new_version - REQUEST_KEEP
        pruned = any(record.version <= floor for record in ordered)
        return [record for record in ordered if record.version > floor], pruned

    def _replay(self, expected_version, request_id, digest):
        """Return a previously committed outcome without taking the write lock,
        so a replay is served while another mutation is paused mid-publication."""
        with self._state:
            self._ready()
            record = self._requests.get((expected_version, request_id))
            if record is None:
                return None
            if record.digest != digest:
                # Same identifier and expected version, different ordered batch.
                raise IndexErrorBase('request identifier was committed with different operations',
                                     'conflict')
            return {'version': record.version, 'generation': record.generation}

    def apply(self, expected_version, operations, request_id=None):
        if type(expected_version) is not int or not 0 <= expected_version < 1 << 64:
            raise IndexErrorBase('invalid expected version')
        if type(operations) not in (list, tuple) or not 1 <= len(operations) <= 32:
            raise IndexErrorBase('expected 1 to 32 operations')
        identified = request_id is not None
        if identified:
            request_id = _request_id(request_id)
            digest = _operations_digest(operations)
            replay = self._replay(expected_version, request_id, digest)
            if replay is not None:
                return replay
        with self._mutation():
            previous = self._root
            if expected_version != previous.version:
                if identified:
                    # A stale identified batch may still be a replay of an
                    # earlier durable outcome; check before declaring conflict.
                    replay = self._replay(expected_version, request_id, digest)
                    if replay is not None:
                        return replay
                raise IndexErrorBase('logical version has changed', 'conflict')
            if previous.version == (1 << 64) - 1:
                raise IndexErrorBase('version space exhausted', 'capacity')
            objects = self._objects.copy()
            planned = []
            for op in operations:
                if type(op) is not dict or type(op.get('id')) is not int or not 0 <= op['id'] < 1 << 63:
                    raise IndexErrorBase('invalid operation or ID')
                key = op['id']
                if op.get('op') == 'insert' and op.keys() == {'op', 'id', 'rect'}:
                    if key in objects:
                        raise IndexErrorBase('insert ID already exists')
                    rect = objects[key] = rectangle(op['rect'])
                    if len(objects) > MAX_OBJECTS:
                        raise IndexErrorBase('object capacity exhausted', 'capacity')
                    planned.append(('insert', (key, rect)))
                elif op.get('op') == 'delete' and op.keys() == {'op', 'id'}:
                    if key not in objects:
                        raise IndexErrorBase('delete ID does not exist')
                    planned.append(('delete', (key, objects.pop(key))))
                else:
                    raise IndexErrorBase('invalid operation fields')
            with self._disk.path('pages', previous.generation).open('rb') as f:
                edit = Edit(lambda page: self._disk.read(f.fileno(), page, previous.pages))
                ref = previous.page
                for action, item in planned:
                    ref = edit.insert(ref, item) if action == 'insert' else edit.delete(ref, item)
                height = edit.node(ref).level + 1 if ref else 0
                page, pages = layout(ref, previous.pages + 1)
            root = Root(previous.generation, previous.version + 1, page, previous.pages + len(pages),
                        previous.wal + FRAME_SIZE, len(objects), height)
            request = (expected_version, request_id, digest) if identified else None
            return self._commit(root, previous, pages, False, objects, edit, request)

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

    def status(self):
        with self._state:
            self._ready()
            self._expire()
            self._reclaim()
            root = self._root
            sizes = self._disk.files()
            pending = sum(sizes.get(f'{kind}.{g}', 0) for g in self._retired for kind in ('pages', 'wal'))
            return dict(version=root.version, generation=root.generation, height=root.height,
                        objects=root.count, occupied_bytes=sum(sizes.values()), views=len(self._views),
                        pending_reclaim_bytes=pending, root_page=root.page, committed_pages=root.pages,
                        committed_wal_bytes=root.wal, **self._metrics)
