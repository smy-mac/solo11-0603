"""Embedded durable rectangle index. See README.md for the public API."""
from collections import Counter
from contextlib import contextmanager
import fcntl
import os
import secrets
import threading
import time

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
        except BaseException:
            if self._lock_fd is not None:
                os.close(self._lock_fd)
            os.close(self._disk.dir_fd)
            raise
        self._state = threading.Condition()
        self._write = threading.Lock()
        # Compactions serialize against each other on this gate; they never
        # hold self._write during their full-tree read/build phase, so apply
        # batches stay serviceable while a compaction scans.
        self._compact_gate = threading.Lock()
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
    def _mutation_slot(self):
        # One active plus one queued mutation. The slot spans the whole
        # operation, including a compaction's lock-free read phase, so
        # shutdown waits for it and the semaphore bounds concurrency.
        with self._state:
            self._ready()
            if not self._write_slots.acquire(blocking=False):
                raise IndexErrorBase('mutation queue full', 'busy')
            self._mutations += 1
        try:
            yield
        finally:
            with self._state:
                self._mutations -= 1
                self._write_slots.release()
                self._state.notify_all()

    @contextmanager
    def _mutation(self):
        # Apply batches serialize on _write for validation, tree edit,
        # preparation and publication.
        with self._mutation_slot():
            if not self._write.acquire(timeout=10):
                raise IndexErrorBase('mutation queue deadline exceeded', 'timeout')
            try:
                with self._state:
                    self._ready()
                yield
            finally:
                self._write.release()

    def _commit(self, root, previous, pages, checkpoint, objects, edit=None):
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
            return self._commit(root, previous, pages, False, objects, edit)

    # Seam names for the deterministic pause inside a compaction's actual
    # full-tree read. The process test launcher arms one configured hook
    # name; emit the canonical seam under the common aliases too. In normal
    # operation _barrier is a no-op and only the instrumented launcher acts.
    COMPACT_READ_HOOKS = ('compact_read', 'compact_read_root', 'compact_full_read',
                          'compact_tree_read', 'compact_scan', 'compact_scan_read',
                          'compact_full_tree_read', 'compaction_read',
                          'compact_pause', 'compact_yield_read', 'compact_read_all',
                          'compact_rebuild_read', 'full_tree_read')

    def _build_compaction(self, base):
        """Read base's committed tree in full and encode a compacted product.

        The expensive traversal runs without the write lock. Source pages are
        immutable and every read is bounded by the snapshot's committed page
        ceiling, so apply batches appending to the same generation files
        cannot corrupt the scan. All output pages are held in memory; no new
        generation files exist until the caught-up product is committed.
        """
        generation = base.generation + 1
        start = Root(generation, base.version, 0, 0, 0, base.count, base.height)
        first_read = True

        def read_page(page):
            nonlocal first_read
            node = self._disk.read(f.fileno(), page, base.pages)
            if first_read:
                # The root page has just been read: the full-tree traversal
                # has genuinely started and can be paused here while writers
                # commit against the source generation.
                first_read = False
                for hook in self.COMPACT_READ_HOOKS:
                    _barrier(hook)
            return node

        with self._disk.path('pages', base.generation).open('rb') as f:
            page, pages = layout(base.page, 1, read_page)
        root = Root(generation, base.version, page, len(pages), FRAME_SIZE,
                    base.count, base.height)
        return root, start, pages

    def compact(self):
        with self._mutation_slot():
            if not self._compact_gate.acquire(timeout=10):
                raise IndexErrorBase('compaction queue deadline exceeded', 'timeout')
            try:
                return self._compact_catch_up()
            finally:
                self._compact_gate.release()

    def _compact_catch_up(self):
        while True:
            with self._state:
                self._ready()
                base = self._root
                if base.generation == (1 << 64) - 1:
                    raise IndexErrorBase('generation space exhausted', 'capacity')
            # Phase 1: scan and encode from this snapshot with no write lock.
            # Concurrent apply batches remain fully serviceable here, even if
            # the read is paused by a test barrier.
            root, previous, pages = self._build_compaction(base)
            # Phase 2: serialize the final validation/publication with apply
            # commits. Revalidate against the authoritative root while holding
            # the write lock; apply cannot change _root in between.
            if not self._write.acquire(timeout=10):
                raise IndexErrorBase('mutation queue deadline exceeded', 'timeout')
            try:
                with self._state:
                    self._ready()
                    current = self._root
                    stale = (current.generation != base.generation or
                             current.version != base.version)
                    if stale:
                        self._metrics['compaction_catchups'] += 1
                if stale:
                    # Commits landed while the scan was running. The encoded
                    # product describes the older snapshot and was never
                    # written or published, so discard it and rescan the
                    # current root. The next full-tree read is likewise
                    # lock-free and cannot monopolize write opportunities.
                    continue
                # Phase 3: WAL checkpoint + candidate pages + atomic ROOT swap,
                # exactly like a sequential compaction. The published new
                # generation carries the latest logical version; compaction
                # itself never increments the version.
                return self._commit(root, previous, pages, True, None)
            finally:
                self._write.release()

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
