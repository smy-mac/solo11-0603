"""Embedded durable rectangle index. See README.md for the public API."""
from collections import Counter
from contextlib import contextmanager
import fcntl
import os
import secrets
import threading
import time

from ._disk import DELETE, DRAFT_INVALID, DRAFT_VALID, Disk, Draft, FRAME_SIZE, INSERT, Root, TOTAL, WRITE_LIMIT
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
            self._draft = self._disk.recover_draft(self._root.version)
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

    def _commit(self, root, previous, pages, checkpoint, objects, edit=None, phase=None,
                invalidate_draft=None):
        with self._state:
            self._disk.preflight(len(pages) * PAGE + FRAME_SIZE, 2 if checkpoint else 0,
                                 TOTAL if checkpoint else WRITE_LIMIT)
        phase = phase or ('compact' if checkpoint else 'apply')
        preparation_error = None
        try:
            if invalidate_draft is not None:
                # The conflicting batch is known acceptable; make the draft's
                # invalidation durable before the version transition itself.
                self._disk.write_draft(invalidate_draft, lambda _: None)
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
            if invalidate_draft is not None:
                self._draft = invalidate_draft
            if checkpoint:
                self._retired.add(root.generation - 1)
                self._metrics['compactions'] += 1
                self._reclaim()
            else:
                self._objects = objects
                self._metrics['splits'] += edit.splits
                self._metrics['condensed'] += edit.condensed
        return {'version': root.version, 'generation': root.generation}

    @staticmethod
    def _check_batch(expected_version, operations):
        if type(expected_version) is not int or not 0 <= expected_version < 1 << 64:
            raise IndexErrorBase('invalid expected version')
        if type(operations) not in (list, tuple) or not 1 <= len(operations) <= 32:
            raise IndexErrorBase('expected 1 to 32 operations')

    def _plan(self, operations):
        # Validate the ordered batch against a copy of the committed objects.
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
                planned.append((INSERT, key, rect))
            elif op.get('op') == 'delete' and op.keys() == {'op', 'id'}:
                if key not in objects:
                    raise IndexErrorBase('delete ID does not exist')
                planned.append((DELETE, key, objects.pop(key)))
            else:
                raise IndexErrorBase('invalid operation fields')
        return planned, objects

    def _build(self, previous, planned, objects):
        with self._disk.path('pages', previous.generation).open('rb') as f:
            edit = Edit(lambda page: self._disk.read(f.fileno(), page, previous.pages))
            ref = previous.page
            for kind, key, rect in planned:
                ref = edit.insert(ref, (key, rect)) if kind == INSERT else edit.delete(ref, (key, rect))
            height = edit.node(ref).level + 1 if ref else 0
            page, pages = layout(ref, previous.pages + 1)
        root = Root(previous.generation, previous.version + 1, page, previous.pages + len(pages),
                    previous.wal + FRAME_SIZE, len(objects), height)
        return root, pages, edit

    def apply(self, expected_version, operations):
        self._check_batch(expected_version, operations)
        with self._mutation():
            previous = self._root
            if expected_version != previous.version:
                raise IndexErrorBase('logical version has changed', 'conflict')
            if previous.version == (1 << 64) - 1:
                raise IndexErrorBase('version space exhausted', 'capacity')
            planned, objects = self._plan(operations)
            root, pages, edit = self._build(previous, planned, objects)
            invalidate = None
            with self._state:
                draft = self._draft
            if (draft is not None and draft.state == DRAFT_VALID and
                    draft.ids & {key for _, key, _ in planned}):
                invalidate = Draft(draft.base_version, draft.operations, DRAFT_INVALID)
            return self._commit(root, previous, pages, False, objects, edit,
                                invalidate_draft=invalidate)

    def save_draft(self, expected_version, operations):
        self._check_batch(expected_version, operations)
        with self._mutation():
            if expected_version != self._root.version:
                raise IndexErrorBase('logical version has changed', 'conflict')
            if self._draft is not None:
                raise IndexErrorBase('a draft is already pending', 'conflict')
            planned, _ = self._plan(operations)
            stored = tuple((kind, key, rect if kind == INSERT else None)
                           for kind, key, rect in planned)
            draft = Draft(expected_version, stored)
            self._disk.write_draft(draft, _barrier)
            _barrier('save_after_durable')
            self._draft = draft
            return {'base_version': expected_version}

    def preview_draft(self, window):
        window = rectangle(window)
        if not self._read_slots.acquire(blocking=False):
            raise IndexErrorBase('reader capacity exhausted', 'busy')
        try:
            with self._state:
                self._ready()
                draft = self._draft
                if draft is None:
                    raise IndexErrorBase('no pending draft', 'conflict')
                if draft.state != DRAFT_VALID:
                    raise IndexErrorBase('draft was invalidated by a committed batch', 'conflict')
                version = self._root.version
                merged = dict(self._objects)
            for kind, key, rect in draft.operations:
                if kind == INSERT:
                    merged[key] = rect
                else:
                    merged.pop(key, None)
            return {'version': version, 'base_version': draft.base_version,
                    'ids': sorted(key for key, rect in merged.items() if overlaps(rect, window))}
        finally:
            self._read_slots.release()

    def publish_draft(self, expected_version):
        if type(expected_version) is not int or not 0 <= expected_version < 1 << 64:
            raise IndexErrorBase('invalid expected version')
        with self._mutation():
            previous = self._root
            with self._state:
                draft = self._draft
            if draft is None:
                raise IndexErrorBase('no pending draft', 'conflict')
            if draft.state != DRAFT_VALID:
                raise IndexErrorBase('draft was invalidated by a committed batch', 'conflict')
            if expected_version != previous.version:
                raise IndexErrorBase('logical version has changed', 'conflict')
            if previous.version == (1 << 64) - 1:
                raise IndexErrorBase('version space exhausted', 'capacity')
            objects = self._objects.copy()
            planned = []
            for kind, key, rect in draft.operations:
                if kind == INSERT:
                    if key in objects:
                        raise Corruption('draft insert ID already committed')
                    objects[key] = rect
                    planned.append((INSERT, key, rect))
                else:
                    if key not in objects:
                        raise Corruption('draft delete ID missing from committed objects')
                    planned.append((DELETE, key, objects.pop(key)))
            marked = Draft(draft.base_version, draft.operations, DRAFT_VALID, previous.version + 1)
            try:
                self._disk.write_draft(marked, lambda _: None)
            except BaseException:
                with self._state:
                    self._failed = True
                raise
            root, pages, edit = self._build(previous, planned, objects)
            result = self._commit(root, previous, pages, False, objects, edit, phase='publish')
            try:
                self._disk.remove_draft()
            except OSError:
                # The publish marker matches the committed version, so recovery
                # removes the leftover file; the draft is consumed regardless.
                pass
            with self._state:
                self._draft = None
            return result

    def discard_draft(self):
        with self._mutation():
            if self._draft is None:
                raise IndexErrorBase('no pending draft', 'conflict')
            self._disk.remove_draft()
            with self._state:
                self._draft = None
            return {}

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
            draft = self._draft
            sizes = self._disk.files()
            pending = sum(sizes.get(f'{kind}.{g}', 0) for g in self._retired for kind in ('pages', 'wal'))
            return dict(version=root.version, generation=root.generation, height=root.height,
                        objects=root.count, occupied_bytes=sum(sizes.values()), views=len(self._views),
                        pending_reclaim_bytes=pending, root_page=root.page, committed_pages=root.pages,
                        committed_wal_bytes=root.wal,
                        draft=None if draft is None else {
                            'base_version': draft.base_version,
                            'operations': len(draft.operations),
                            'state': 'valid' if draft.state == DRAFT_VALID else 'invalid',
                            'ids': sorted(draft.ids)},
                        **self._metrics)
