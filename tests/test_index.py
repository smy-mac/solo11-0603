import hashlib
import json
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from durable_rectangle_tree import Index, IndexErrorBase
from durable_rectangle_tree._disk import Disk, WRITE_LIMIT
from durable_rectangle_tree._tree import Node, PAGE, decode, encode
from durable_rectangle_tree.__main__ import HEADER, receive, send
from tools._harness import ALL, Service, connect, delete, insert, oracle, rpc


def digest(directory):
    return {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
            for path in directory.iterdir() if path.name != 'LOCK'}


def scan(index, window=ALL):
    view = index.open_view()['view']
    try:
        return index.intersect(view, window)
    finally:
        index.close_view(view)


def net_scan(sock, window=ALL):
    view = rpc(sock, 'open_view')['view']
    try:
        return rpc(sock, 'intersect', view=view, window=window)
    finally:
        rpc(sock, 'close_view', view=view)


class IndexTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.run_dir = Path(temporary.name)
        self.data = self.run_dir / 'db'

    def test_closed_geometry_and_atomic_rejection(self):
        lower, upper = ALL[0], ALL[-1]
        with Index(self.data) as index:
            self.assertEqual(scan(index)['ids'], [])
            boxes = {0: [lower, lower, lower, lower], 9: [upper, upper, upper, upper],
                     4: [-3, -1, 0, 0], 2: [0, 0, 0, 2], 6: [0, 1, 2, 1]}
            index.apply(0, [insert(key, rect) for key, rect in boxes.items()])
            for window in (ALL, [0, 0, 0, 0], boxes[0], boxes[9], [0, 1, 0, 1], [8, 8, 9, 9]):
                self.assertEqual(scan(index, window)['ids'], oracle(boxes, window))
            before = digest(self.data)
            for bad in (insert(9, [0, 0, 0, 0]), delete(100), insert(True, [0, 0, 0, 0]),
                        insert(19, [1, 0, 0, 0]), insert(19, [0, False, 0, 0]),
                        insert(19, [0, 0, 0, 0.0]), insert(19, [lower - 1, 0, 0, 0])):
                with self.assertRaises(IndexErrorBase):
                    index.apply(1, [delete(4), bad])
                self.assertEqual(digest(self.data), before)
            old = index.open_view()['view']
            index.apply(1, [delete(4), insert(4, [10, 10, 10, 10])])
            self.assertEqual(scan(index, [0, 0, 0, 0])['ids'], [2])
            self.assertEqual(index.intersect(old, [0, 0, 0, 0])['ids'], [2, 4])
            index.close_view(old)
            with self.assertRaises(IndexErrorBase) as busy:
                Index(self.data)
            self.assertEqual(busy.exception.code, 'busy')
            handles = [index.open_view()['view'] for _ in range(6)]
            with self.assertRaises(IndexErrorBase) as full:
                index.open_view()
            self.assertEqual(full.exception.code, 'capacity')
            for token in handles:
                index.close_view(token)
            with self.assertRaises(IndexErrorBase) as expired:
                index.intersect(handles[0], ALL)
            self.assertEqual(expired.exception.code, 'expired')

    def test_physical_split_condense_prune_and_root_contraction(self):
        objects = {i: [i * 100, i * 100, i * 100 + 1, i * 100 + 1] for i in range(320)}
        with Index(self.data) as index:
            for start in range(0, 320, 32):
                index.apply(start // 32, [insert(i, objects[i]) for i in range(start, start + 32)])
            before = index.status()
            self.assertGreaterEqual(before['height'], 3)
            self.assertGreater(before['splits'], 16)
            self.assertEqual(scan(index)['ids'], list(objects))
            narrow = scan(index, objects[13])
            self.assertEqual(narrow['ids'], oracle(objects, objects[13]))
            self.assertLess(narrow['page_reads'], scan(index)['page_reads'])
            self.assertGreater(narrow['pruned'], 0)
            held = index.open_view()['view']
            for start in range(0, 319, 32):
                index.apply(index.status()['version'], [delete(i) for i in range(start, min(319, start + 32))])
                result = scan(index)
                self.assertEqual(result['ids'], list(range(min(319, start + 32), 320)))
            after = index.status()
            self.assertGreater(after['condensed'], 0)
            self.assertEqual(after['height'], 1)
            index.compact()
            self.assertGreater(index.status()['pending_reclaim_bytes'], 0)
            self.assertEqual(index.intersect(held, ALL)['ids'], list(objects))
            index.close_view(held)
            self.assertFalse((self.data / 'pages.1').exists())
            self.assertFalse((self.data / 'wal.1').exists())
            index.apply(after['version'], [delete(319)])
        with Index(self.data) as index:
            self.assertEqual(index.status()['height'], 0)
            self.assertEqual(scan(index)['ids'], [])

    def test_capacity_leaves_boundaries_unchanged(self):
        with Index(self.data) as index:
            index.apply(0, [insert(1, [0, 0, 0, 0])])
            with (self.data / 'pages.9').open('wb') as f:
                f.truncate(WRITE_LIMIT)
            before = index.status(), (self.data / 'ROOT').read_bytes()
            with self.assertRaises(IndexErrorBase) as full:
                index.apply(1, [delete(1)])
            self.assertEqual(full.exception.code, 'capacity')
            self.assertEqual(before, (index.status(), (self.data / 'ROOT').read_bytes()))
            self.assertEqual(scan(index)['ids'], [1])

    def test_prepublication_compaction_error_keeps_engine_usable(self):
        with Index(self.data) as index:
            index.apply(0, [insert(1, [0, 0, 0, 0])])
            previous = digest(self.data)
            prepare = Disk.prepare

            def fail_after_preparation(disk, *args):
                prepare(disk, *args)
                raise OSError('test failure preparing checkpoint')

            with patch.object(Disk, 'prepare', fail_after_preparation):
                with self.assertRaisesRegex(OSError, 'preparing checkpoint'):
                    index.compact()
            self.assertEqual(digest(self.data), previous)
            self.assertEqual(scan(index)['ids'], [1])
            self.assertEqual(index.compact(), {'version': 1, 'generation': 2})

    def test_competing_writers_and_frame_limits(self):
        with Service(self.run_dir / 'server', self.data) as service:
            port = service.ready()
            gate = threading.Barrier(2, timeout=10)
            results = []

            def compete(key):
                with connect(port) as sock:
                    gate.wait()
                    send(sock, {'cmd': 'apply', 'expected_version': 0,
                                'operations': [insert(key, [0, 0, 0, 0])]})
                    results.append((key, receive(sock)))

            writers = [threading.Thread(target=compete, args=(key,)) for key in (1, 2)]
            for worker in writers:
                worker.start()
            for worker in writers:
                worker.join(12)
            self.assertEqual(len(results), 2)
            self.assertEqual([r['error'] for _, r in results if not r['ok']], ['conflict'])
            winner, = [key for key, r in results if r['ok']]
            with connect(port) as sock, connect(port) as other:
                self.assertEqual(net_scan(sock)['ids'], [winner])
                token = rpc(sock, 'open_view')['view']
                send(other, {'cmd': 'intersect', 'view': token, 'window': ALL})
                self.assertEqual(receive(other)['error'], 'expired')
                other.sendall(HEADER.pack(256 * 1024 + 1))
                self.assertEqual(receive(other)['error'], 'input')
                self.assertEqual(other.recv(1), b'')

    def test_query_in_flight_across_update_and_compaction(self):
        with Service(self.run_dir / 'server', self.data, 'read_root') as service:
            port = service.ready()
            with connect(port) as reader, connect(port) as writer:
                for batch in range(8):
                    rpc(writer, 'apply', expected_version=batch,
                        operations=[insert(i, [i, i, i, i]) for i in range(batch * 32, (batch + 1) * 32)])
                view = rpc(reader, 'open_view')['view']
                (service.run / 'armed').touch()
                send(reader, {'cmd': 'intersect', 'view': view, 'window': ALL})
                service.barrier()
                rpc(writer, 'apply', expected_version=8,
                    operations=[delete(i) for i in range(16)] +
                    [insert(i, [i, i, i, i]) for i in range(256, 272)])
                rpc(writer, 'compact')
                self.assertTrue((self.data / 'pages.1').exists())
                self.assertEqual(net_scan(writer)['ids'], list(range(16, 272)))
                (service.run / 'release').touch()
                result = receive(reader)
                self.assertEqual((result['version'], result['ids']), (8, list(range(256))))
                rpc(reader, 'close_view', view=view)
                self.assertFalse((self.data / 'pages.1').exists())
                self.assertFalse((self.data / 'wal.1').exists())

    def test_five_sigkill_boundaries(self):
        for hook in ('apply_partial_page', 'apply_before_root', 'apply_after_root',
                     'compact_before_root', 'compact_after_root'):
            with self.subTest(hook=hook):
                data = self.run_dir / hook
                compact = hook.startswith('compact')
                published = hook.endswith('after_root')
                old = {i: [i, i, i, i] for i in range(64)}
                changed = dict(old)
                changed.pop(0)
                changed[100] = [10, 10, 11, 11]
                with Service(self.run_dir / (hook + '-crash'), data, hook) as service:
                    with connect(service.ready()) as sock:
                        for batch in range(2):
                            rpc(sock, 'apply', expected_version=batch,
                                operations=[insert(i, old[i]) for i in range(32 * batch, 32 * (batch + 1))])
                        before = rpc(sock, 'status')
                        (service.run / 'armed').touch()
                        if compact:
                            send(sock, {'cmd': 'compact'})
                        else:
                            send(sock, {'cmd': 'apply', 'expected_version': 2,
                                        'operations': [delete(0), insert(100, changed[100])]})
                        service.barrier()
                        if hook == 'apply_partial_page':
                            self.assertEqual((data / 'pages.1').stat().st_size,
                                             before['committed_pages'] * PAGE + PAGE // 2)
                        service.kill()
                        with self.assertRaises((EOFError, ConnectionResetError)):
                            receive(sock)
                if hook == 'apply_before_root':
                    with (data / 'wal.1').open('ab') as wal:
                        wal.write(b'partial frame')
                with Service(self.run_dir / (hook + '-restarted'), data) as service:
                    with connect(service.ready()) as sock:
                        status = rpc(sock, 'status')
                        version = 3 if published and not compact else 2
                        generation = 2 if published and compact else 1
                        self.assertEqual((status['version'], status['generation']), (version, generation))
                        expected = changed if version == 3 else old
                        for window in (ALL, [0, 0, 0, 0], [10, 10, 10, 10]):
                            result = net_scan(sock, window)
                            self.assertEqual((result['version'], result['ids']), (version, oracle(expected, window)))
                        self.assertEqual((data / f'wal.{generation}').stat().st_size, status['committed_wal_bytes'])
                        self.assertEqual((data / f'pages.{generation}').stat().st_size, status['committed_pages'] * PAGE)
                        self.assertFalse((data / f'pages.{3 - generation}').exists())
                        rpc(sock, 'apply', expected_version=version, operations=[insert(101, [0, 0, 0, 0])])
                        self.assertEqual(net_scan(sock)['ids'], sorted([*expected, 101]))

    def test_corruption_refuses_startup_and_preserves_files(self):
        for kind in ('wal', 'short_page', 'bad_bounds', 'missing_root'):
            with self.subTest(kind=kind):
                data = self.run_dir / kind
                with Index(data) as index:
                    index.apply(0, [insert(i, [i, i, i, i]) for i in range(32)])
                    status = index.status()
                if kind == 'wal':
                    with (data / 'wal.1').open('r+b') as f:
                        f.seek(67)
                        f.write(bytes([f.read(1)[0] ^ 255]))
                elif kind == 'short_page':
                    with (data / 'pages.1').open('r+b') as f:
                        f.truncate(status['committed_pages'] * PAGE - 1)
                elif kind == 'missing_root':
                    (data / 'ROOT').unlink()
                else:
                    page = status['root_page']
                    with (data / 'pages.1').open('r+b') as f:
                        f.seek((page - 1) * PAGE)
                        node = decode(page, f.read(PAGE))
                        child, rect = node.entries[0]
                        entries = ((child, (rect[0] - 1, *rect[1:])), *node.entries[1:])
                        f.seek((page - 1) * PAGE)
                        f.write(encode(page, Node(node.level, entries)))
                before = digest(data)
                with Service(self.run_dir / ('corrupt-' + kind), data) as service:
                    self.assertEqual(service.wait(10), 1)
                    self.assertEqual(service.stdout.read_text(), '')
                    self.assertEqual(json.loads(service.stderr.read_text())['error'], 'corruption')
                self.assertEqual(digest(data), before)


    def test_draft_lifecycle_and_atomic_rejection(self):
        with Index(self.data) as index:
            index.apply(0, [insert(1, [0, 0, 2, 0]), insert(2, [10, 10, 12, 12])])
            before = digest(self.data)
            for bad_version, bad_ops in (
                    (0, [delete(1)]),                       # stale caller version
                    (1, []),                                # empty batch
                    (1, [insert(i, [0, 0, 0, 0]) for i in range(100, 133)]),  # too many
                    (1, [insert(1, [4, 4, 4, 4])]),         # insert of a present ID
                    (1, [delete(55)]),                      # delete of an absent ID
                    (1, [insert(5, [2, 0, 0, 0])]),         # unordered rectangle
                    (1, [{'op': 'move', 'id': 1}])):        # unknown operation
                with self.assertRaises(IndexErrorBase):
                    index.save_draft(bad_version, bad_ops)
            self.assertEqual(digest(self.data), before)
            self.assertIsNone(index.status()['draft'])
            # Repeated edits of one ID in the batch: the final state governs.
            index.save_draft(1, [delete(1), insert(1, [5, 5, 5, 5]), delete(1),
                                 insert(1, [-3, -3, -3, -3]), insert(9, [6, 6, 6, 6]), delete(9)])
            self.assertEqual(index.status()['version'], 1)
            # Saving added only the DRAFT file; every committed file is untouched.
            after = digest(self.data)
            self.assertEqual(set(after) - set(before), {'DRAFT'})
            self.assertEqual({name: after[name] for name in before}, before)
            with self.assertRaises(IndexErrorBase) as exists:
                index.save_draft(1, [insert(7, [0, 0, 0, 0])])
            self.assertEqual(exists.exception.code, 'conflict')
            draft = index.status()['draft']
            self.assertEqual((draft['state'], draft['base_version'], draft['ids']), ('valid', 1, [1, 9]))
            view = index.open_view()['view']
            # Normal queries are unchanged; the preview applies the whole draft.
            self.assertEqual(index.intersect(view, [-3, -3, -3, -3])['ids'], [])
            self.assertEqual(index.intersect(view, ALL)['ids'], [1, 2])
            preview = index.preview_draft(ALL)
            self.assertEqual((preview['version'], preview['base_version']), (1, 1))
            self.assertEqual(preview['ids'], [1, 2])
            self.assertEqual(index.preview_draft([-3, -3, -3, -3])['ids'], [1])
            self.assertEqual(index.preview_draft([9, 9, 9, 9])['ids'], [])
            self.assertEqual(index.preview_draft([5, 5, 5, 5])['ids'], [])
            with self.assertRaises(IndexErrorBase) as stale:
                index.publish_draft(0)
            self.assertEqual(stale.exception.code, 'conflict')
            published = index.publish_draft(1)
            self.assertEqual(published['version'], 2)
            self.assertIsNone(index.status()['draft'])
            # A view opened before publication keeps its original results.
            self.assertEqual(index.intersect(view, ALL)['ids'], [1, 2])
            index.close_view(view)
            self.assertEqual(scan(index, ALL)['ids'], [1, 2])
            self.assertEqual(scan(index, [-3, -3, -3, -3])['ids'], [1])
            for command in (lambda: index.preview_draft(ALL), lambda: index.publish_draft(2),
                            lambda: index.discard_draft()):
                with self.assertRaises(IndexErrorBase) as missing:
                    command()
                self.assertEqual(missing.exception.code, 'conflict')
            index.save_draft(2, [insert(9, [6, 6, 6, 6])])
            index.discard_draft()
            self.assertIsNone(index.status()['draft'])
            self.assertEqual(index.status()['version'], 2)
            self.assertEqual(scan(index, ALL)['ids'], [1, 2])
            index.save_draft(2, [insert(9, [6, 6, 6, 6])])
        with Index(self.data) as index:
            # The draft survives a clean reopen and remains previewable.
            self.assertEqual(index.status()['draft']['state'], 'valid')
            self.assertEqual(index.preview_draft(ALL)['ids'], [1, 2, 9])
            index.discard_draft()
            self.assertEqual(scan(index, ALL)['ids'], [1, 2])

    def test_draft_conflict_invalidation(self):
        with Index(self.data) as index:
            index.apply(0, [insert(1, [0, 0, 2, 0]), insert(2, [10, 10, 12, 12]),
                            insert(3, [20, 20, 21, 21])])
            index.save_draft(1, [delete(1), insert(1, [5, 5, 5, 5])])
            # A rejected normal batch changes nothing and keeps the draft valid.
            with self.assertRaises(IndexErrorBase):
                index.apply(1, [delete(1), insert(1, [8, 8, 8, 8]), delete(99)])
            self.assertEqual(index.status()['version'], 1)
            self.assertEqual(index.status()['draft']['state'], 'valid')
            # An unrelated normal batch commits and shows up in the preview.
            index.apply(1, [delete(3)])
            self.assertEqual(index.status()['draft']['state'], 'valid')
            self.assertEqual(index.preview_draft(ALL)['ids'], [1, 2])
            self.assertEqual(index.preview_draft(ALL)['version'], 2)
            # A conflicting normal batch commits and invalidates the draft.
            index.apply(2, [delete(1), insert(1, [7, 7, 7, 7])])
            self.assertEqual(index.status()['draft']['state'], 'invalid')
            with self.assertRaises(IndexErrorBase):
                index.preview_draft(ALL)
            # Even after the ID returns to its place, plus compaction and
            # reopen, the invalidated draft can only be discarded.
            index.apply(3, [delete(1), insert(1, [0, 0, 2, 0])])
            index.compact()
        with Index(self.data) as index:
            self.assertEqual(index.status()['draft']['state'], 'invalid')
            self.assertEqual(scan(index, ALL)['ids'], [1, 2])
            with self.assertRaises(IndexErrorBase) as blocked:
                index.publish_draft(4)
            self.assertEqual(blocked.exception.code, 'conflict')
            with self.assertRaises(IndexErrorBase):
                index.save_draft(4, [insert(9, [0, 0, 0, 0])])
            index.discard_draft()
            index.save_draft(4, [insert(9, [0, 0, 0, 0])])
            self.assertEqual(index.publish_draft(4)['version'], 5)
            self.assertEqual(scan(index, ALL)['ids'], [1, 2, 9])

    def test_draft_service_lifecycle(self):
        with Service(self.run_dir / 'server', self.data) as service:
            port = service.ready()
            with connect(port) as editor:
                rpc(editor, 'apply', expected_version=0,
                    operations=[insert(1, [0, 0, 2, 0]), insert(2, [10, 10, 12, 12])])
                rpc(editor, 'save_draft', expected_version=1,
                    operations=[delete(1), insert(1, [-3, -3, -3, -3])])
                send(editor, {'cmd': 'save_draft', 'expected_version': 1, 'operations': [delete(2)]})
                self.assertEqual(receive(editor)['error'], 'conflict')
            # The editor's disconnect does not disturb the pending draft.
            with connect(port) as other:
                status = rpc(other, 'status')
                self.assertEqual(status['draft']['state'], 'valid')
                self.assertEqual(status['version'], 1)
                preview = rpc(other, 'preview_draft', window=ALL)
                self.assertEqual((preview['version'], preview['ids']), (1, [1, 2]))
                self.assertEqual(net_scan(other, [-3, -3, -3, -3])['ids'], [])
                send(other, {'cmd': 'preview_draft'})
                self.assertEqual(receive(other)['error'], 'input')
                rpc(other, 'publish_draft', expected_version=1)
                self.assertEqual(net_scan(other, [-3, -3, -3, -3])['ids'], [1])
                self.assertIsNone(rpc(other, 'status')['draft'])
                send(other, {'cmd': 'discard_draft'})
                self.assertEqual(receive(other)['error'], 'conflict')

    def test_draft_sigkill_boundaries(self):
        for hook in ('save_partial', 'save_after_durable', 'publish_before_root', 'publish_after_root'):
            with self.subTest(hook=hook):
                data = self.run_dir / hook
                draft_ops = [delete(1), insert(1, [-3, -3, -3, -3])]
                with Service(self.run_dir / (hook + '-crash'), data, hook) as service:
                    with connect(service.ready()) as sock:
                        rpc(sock, 'apply', expected_version=0,
                            operations=[insert(1, [0, 0, 2, 0]), insert(2, [10, 10, 12, 12])])
                        if hook.startswith('publish'):
                            rpc(sock, 'save_draft', expected_version=1, operations=draft_ops)
                            rpc(sock, 'apply', expected_version=1,
                                operations=[delete(2), insert(2, [20, 20, 21, 21])])
                        (service.run / 'armed').touch()
                        if hook.startswith('save'):
                            send(sock, {'cmd': 'save_draft', 'expected_version': 1,
                                        'operations': draft_ops})
                        else:
                            send(sock, {'cmd': 'publish_draft', 'expected_version': 2})
                        service.barrier()
                        service.kill()
                        with self.assertRaises((EOFError, ConnectionResetError)):
                            receive(sock)
                with Service(self.run_dir / (hook + '-restarted'), data) as service:
                    with connect(service.ready()) as sock:
                        status = rpc(sock, 'status')
                        durable = hook.endswith('after_durable') or hook.endswith('after_root')
                        if hook.startswith('save'):
                            self.assertEqual(status['version'], 1)
                            self.assertFalse((data / 'DRAFT.pending').exists())
                            if durable:
                                self.assertEqual(status['draft']['state'], 'valid')
                                self.assertEqual(rpc(sock, 'preview_draft', window=ALL)['ids'], [1, 2])
                                rpc(sock, 'publish_draft', expected_version=1)
                                self.assertEqual(net_scan(sock, [-3, -3, -3, -3])['ids'], [1])
                            else:
                                self.assertIsNone(status['draft'])
                                self.assertEqual(net_scan(sock, ALL)['ids'], [1, 2])
                        elif durable:
                            self.assertEqual((status['version'], status['draft']), (3, None))
                            self.assertEqual(net_scan(sock, [-3, -3, -3, -3])['ids'], [1])
                            rpc(sock, 'apply', expected_version=3, operations=[insert(9, [6, 6, 6, 6])])
                            self.assertEqual(net_scan(sock, ALL)['ids'], [1, 2, 9])
                        else:
                            self.assertEqual(status['version'], 2)
                            self.assertEqual(status['draft']['state'], 'valid')
                            self.assertEqual(rpc(sock, 'preview_draft', window=ALL)['ids'], [1, 2])
                            rpc(sock, 'publish_draft', expected_version=2)
                            self.assertEqual(net_scan(sock, [-3, -3, -3, -3])['ids'], [1])
                            self.assertIsNone(rpc(sock, 'status')['draft'])

    def test_shutdown_deadline_with_inflight_reader(self):
        import os
        import signal
        import time
        service = Service(self.run_dir / 'shutdown', self.data, 'read_root')
        try:
            with connect(service.ready()) as sock:
                rpc(sock, 'apply', expected_version=0, operations=[insert(1, [0, 0, 1, 1])])
                token = rpc(sock, 'open_view')['view']
                (service.run / 'armed').touch()
                send(sock, {'cmd': 'intersect', 'view': token, 'window': ALL})
                service.barrier()
                started = time.monotonic()
                os.kill(service.process.pid, signal.SIGTERM)
                self.assertEqual(service.wait(15), 1)
                self.assertLess(time.monotonic() - started, 15)
                self.assertIn('service shutdown deadline exceeded', service.stderr.read_text())
                self.assertNotIn('NameError', service.stderr.read_text())
            with Index(self.data) as reopened:
                self.assertEqual(scan(reopened)['ids'], [1])
        finally:
            # Exit 1 is the documented emergency outcome, not a graceful exit.
            service.__exit__(RuntimeError, RuntimeError('expected emergency shutdown'), None)

if __name__ == '__main__':
    unittest.main(verbosity=2)
