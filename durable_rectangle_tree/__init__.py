"""Embedded durable rectangle index. See README.md for the public API."""
from collections import Counter
from contextlib import contextmanager
import fcntl
import os
import secrets
import threading
import time

from ._disk import Disk, FRAME_SIZE, Root, TOTAL, WRITE_LIMIT
from ._history import (KIND_EDIT, KIND_UNDO, UNDO_WINDOW, BatchRecord,
                       HistoryLog, UndoRejected)
from ._tree import Corruption, Edit, IndexErrorBase, MAX_OBJECTS, PAGE, layout, overlaps, rectangle

__all__ = ['Index', 'IndexErrorBase', 'Corruption', 'UndoRejected', 'UNDO_WINDOW']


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
            self._history = HistoryLog(self._disk.directory)
            self._batches, self._touches = self._history.recover(self._root.version)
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

    def _commit(self, root, previous, pages, checkpoint, objects, edit=None, batch=None):
        with self._state:
            self._disk.preflight(len(pages) * PAGE + FRAME_SIZE, 2 if checkpoint else 0,
                                 TOTAL if checkpoint else WRITE_LIMIT)
        if checkpoint:
            phase = 'compact'
        elif batch is not None and batch.kind == KIND_UNDO:
            phase = 'undo'
        else:
            phase = 'apply'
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
                if batch is not None:
                    # The journal record is durable before ROOT publication;
                    # recovery reconciles it against the authoritative version.
                    self._history.append(batch)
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
                if batch is not None:
                    self._batches[batch.version] = batch
                    for key in batch.ids:
                        self._touches.setdefault(key, []).append(batch.version)
                    if batch.kind == KIND_UNDO:
                        self._metrics['undos'] += 1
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
            before_objects = self._objects
            objects = before_objects.copy()
            planned = []
            touched = set()
            for op in operations:
                if type(op) is not dict or type(op.get('id')) is not int or not 0 <= op['id'] < 1 << 63:
                    raise IndexErrorBase('invalid operation or ID')
                key = op['id']
                touched.add(key)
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
            batch = BatchRecord(
                version=previous.version + 1, kind=KIND_EDIT, target_version=0,
                entries=tuple((key, before_objects.get(key)) for key in sorted(touched)))
            with self._disk.path('pages', previous.generation).open('rb') as f:
                edit = Edit(lambda page: self._disk.read(f.fileno(), page, previous.pages))
                ref = previous.page
                for action, item in planned:
                    ref = edit.insert(ref, item) if action == 'insert' else edit.delete(ref, item)
                height = edit.node(ref).level + 1 if ref else 0
                page, pages = layout(ref, previous.pages + 1)
            root = Root(previous.generation, previous.version + 1, page, previous.pages + len(pages),
                        previous.wal + FRAME_SIZE, len(objects), height)
            return self._commit(root, previous, pages, False, objects, edit, batch=batch)

    def _blockers(self, record, current_version):
        """Later committed versions (> target) that touched any target ID."""
        blocked = {}
        for key in record.ids:
            later = [version for version in self._touches.get(key, ())
                     if record.version < version <= current_version]
            if later:
                blocked[key] = later
        return blocked

    def undo_batch(self, expected_version, target_version):
        """Undo the ordinary edit batch that produced ``target_version``.

        The request must carry the caller's current ``expected_version``.
        Only the last :data:`UNDO_WINDOW` logical versions are eligible, the
        target must be a recorded ``edit`` batch, and none of its IDs may
        have been touched by any later committed edit or undo.  On success
        every target ID is restored to its pre-batch state in one logical
        version increment; all other IDs keep their current state.
        """
        if type(expected_version) is not int or not 0 <= expected_version < 1 << 64:
            raise IndexErrorBase('invalid expected version')
        if type(target_version) is not int or not 1 <= target_version < 1 << 64:
            raise IndexErrorBase('invalid undo target version')
        with self._mutation():
            previous = self._root
            current = previous.version
            if expected_version != current:
                raise UndoRejected('logical version has changed', reason='stale_expected')
            if current == (1 << 64) - 1:
                raise IndexErrorBase('version space exhausted', 'capacity')
            lowest = max(1, current - UNDO_WINDOW + 1)
            if not lowest <= target_version <= current:
                raise UndoRejected(
                    f'undo target version {target_version} is outside the last '
                    f'{UNDO_WINDOW} logical versions (window starts at {lowest})',
                    reason='out_of_window')
            target = self._batches.get(target_version)
            if target is None:
                raise UndoRejected(
                    'target batch has no durable undo record; it was not committed '
                    'by an undo-aware engine', reason='unknown_target')
            if target.kind != KIND_EDIT:
                raise UndoRejected('only a successful ordinary edit batch can be undone',
                                    reason='not_edit_batch')
            blockers = self._blockers(target, current)
            if blockers:
                blocked_versions = sorted({version for later in blockers.values() for version in later})
                raise UndoRejected(
                    'a target ID was touched by a later committed edit or undo; '
                    'refusing to undo the whole batch',
                    reason='id_touched', blocked_by=blocked_versions)

            objects = self._objects.copy()
            actions = []
            for key, before in target.entries:
                now = objects.get(key)
                if before is None:
                    if key in objects:
                        # The target inserted (or left present) this ID; restore absence.
                        actions.append(('delete', (key, now)))
                        objects.pop(key)
                else:
                    before_rect = rectangle(before)
                    if key not in objects:
                        # The target deleted this ID; restore its old rectangle.
                        actions.append(('insert', (key, before_rect)))
                        objects[key] = before_rect
                    elif now != before_rect:
                        # The target moved this ID (possibly repeatedly in-batch);
                        # move it back to the state before the whole batch.
                        actions.append(('delete', (key, now)))
                        actions.append(('insert', (key, before_rect)))
                        objects[key] = before_rect

            with self._disk.path('pages', previous.generation).open('rb') as f:
                read = lambda page: self._disk.read(f.fileno(), page, previous.pages)
                edit = Edit(read)
                ref = previous.page
                if actions:
                    for action, item in actions:
                        ref = edit.insert(ref, item) if action == 'insert' else edit.delete(ref, item)
                    height = edit.node(ref).level + 1 if ref else 0
                    page, pages = layout(ref, previous.pages + 1)
                else:
                    # Degenerate target whose net effect was identity: rewrite the
                    # whole tree into fresh appended pages so the WAL frame advances
                    # its committed page range like every other mutation.
                    page, pages = layout(previous.page, previous.pages + 1, read)
                    height = self._root.height
            new_version = current + 1
            root = Root(previous.generation, new_version, page,
                        previous.pages + len(pages), previous.wal + FRAME_SIZE,
                        len(objects), height)
            undo_record = BatchRecord(
                version=new_version, kind=KIND_UNDO, target_version=target_version,
                entries=tuple((key, self._objects.get(key)) for key in target.ids))
            committed = self._commit(root, previous, pages, False, objects, edit, batch=undo_record)
            committed['target_version'] = target_version
            committed['ids'] = list(target.ids)
            return committed

    # Short alias for the same batch-undo operation.
    def undo(self, expected_version, target_version):
        return self.undo_batch(expected_version, target_version)

    def undo_window(self):
        """Snapshot of the eligible undo window and each batch's verdict."""
        with self._state:
            self._ready()
            self._expire()
            current = self._root.version
            batches = dict(self._batches)
            touches = {key: list(versions) for key, versions in self._touches.items()}
            lowest = max(1, current - UNDO_WINDOW + 1)
            entries = []
            for version in range(lowest, current + 1):
                record = batches.get(version)
                if record is None:
                    entries.append({'version': version, 'kind': 'unknown',
                                    'target_version': None, 'ids': [],
                                    'undoable': False, 'reason': 'no_record',
                                    'blocked_by': []})
                    continue
                if record.kind == KIND_UNDO:
                    entries.append({'version': version, 'kind': 'undo',
                                    'target_version': record.target_version,
                                    'ids': list(record.ids), 'undoable': False,
                                    'reason': 'undo_batch', 'blocked_by': []})
                    continue
                blocked = {}
                for key in record.ids:
                    later = [v for v in touches.get(key, ())
                             if record.version < v <= current]
                    if later:
                        blocked[key] = later
                if blocked:
                    blocked_versions = sorted({v for later in blocked.values() for v in later})
                    entries.append({'version': version, 'kind': 'edit',
                                    'target_version': None, 'ids': list(record.ids),
                                    'undoable': False, 'reason': 'id_touched',
                                    'blocked_by': blocked_versions,
                                    'blocked_ids': {str(k): vs for k, vs in blocked.items()}})
                else:
                    entries.append({'version': version, 'kind': 'edit',
                                    'target_version': None, 'ids': list(record.ids),
                                    'undoable': True, 'reason': None, 'blocked_by': []})
            return {'version': current, 'window_size': UNDO_WINDOW, 'lower': lowest,
                    'enabled': True, 'records': len(batches), 'entries': entries}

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
                        committed_wal_bytes=root.wal, undo_window_size=UNDO_WINDOW,
                        undo_records=len(self._batches), **self._metrics)
