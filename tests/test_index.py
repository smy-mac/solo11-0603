import hashlib
import json
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from durable_rectangle_tree import Index, IndexErrorBase, UndoRejected
from durable_rectangle_tree._disk import Disk, WRITE_LIMIT
from durable_rectangle_tree._tree import Node, PAGE, decode, encode
from durable_rectangle_tree.__main__ import HEADER, receive, send
from tools._harness import ALL, Service, connect, delete, insert, oracle, rpc
from tools._undo import call as undo_call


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

    def test_batch_undo_rules_and_persistence(self):
        r1, r2, r3 = [0, 0, 1, 1], [10, 10, 11, 11], [20, 20, 21, 21]
        m2, n9, r50, r50b = [100, 100, 101, 101], [90, 90, 91, 91], [500, 500, 501, 501], [600, 600, 601, 601]
        expected_v19 = {1: tuple(r1), 2: tuple(r2), 3: tuple(r3), 7: (70, 70, 71, 71),
                        50: tuple(r50)}
        expected_v19.update({100 + i: (5000 + i * 100, 0, 5001 + i * 100, 1) for i in range(12)})
        with Index(self.data) as index:
            index.apply(0, [insert(1, r1), insert(2, r2), insert(3, r3)])          # v1
            index.apply(1, [insert(7, [70, 70, 71, 71])])                            # v2
            # v3 is the rich target: net delete 1, move 2 twice within the
            # same batch (delete+insert), and insert the new id 9.
            index.apply(2, [delete(1), delete(2), insert(2, m2), insert(9, n9)])     # v3
            index.apply(3, [insert(50, r50)])                                       # v4
            index.apply(4, [delete(50), insert(50, r50b)])                           # v5
            index.apply(5, [delete(50), insert(50, r50)])                            # v6 back home
            for i in range(12):
                index.apply(6 + i, [insert(100 + i, [5000 + i * 100, 0, 5001 + i * 100, 1])])  # v7..v18
            self.assertEqual(index.status()['version'], 18)
            window = index.undo_window()
            self.assertEqual([e['version'] for e in window['entries']], list(range(3, 19)))
            by_version = {e['version']: e for e in window['entries']}
            self.assertTrue(by_version[3]['undoable'])
            self.assertEqual(by_version[4]['reason'], 'id_touched')
            self.assertEqual(by_version[4]['blocked_by'], [5, 6])
            self.assertEqual(by_version[5]['blocked_by'], [6])
            self.assertTrue(by_version[6]['undoable'])

            before_digest = digest(self.data)
            with self.assertRaises(UndoRejected) as out_of_window:
                index.undo_batch(18, 2)
            self.assertEqual(out_of_window.exception.reason, 'out_of_window')
            with self.assertRaises(UndoRejected) as stale:
                index.undo_batch(17, 3)
            self.assertEqual(stale.exception.reason, 'stale_expected')
            with self.assertRaises(UndoRejected) as touched:
                index.undo_batch(18, 4)
            self.assertEqual(touched.exception.reason, 'id_touched')
            self.assertEqual(touched.exception.blocked_by, [5, 6])
            self.assertEqual(digest(self.data), before_digest)
            self.assertEqual(index.status()['version'], 18)
            self.assertTrue(by_version[6]['undoable'], 'rejections must not spoil other batches')

            result = index.undo_batch(18, 3)
            self.assertEqual((result['version'], result['target_version'], result['ids']),
                             (19, 3, [1, 2, 9]))
            self.assertEqual(index.status()['version'], 19)
            token = index.open_view()['view']
            try:
                self.assertEqual(index.intersect(token, r1)['ids'], [1])
                self.assertEqual(index.intersect(token, r2)['ids'], [2])
                self.assertNotIn(2, index.intersect(token, m2)['ids'])
                self.assertNotIn(9, index.intersect(token, n9)['ids'])
                self.assertEqual(index.intersect(token, [1, 1, 1, 1])['ids'], [1])  # corner
                self.assertEqual(index.intersect(token, [11, 11, 11, 11])['ids'], [2])
                self.assertEqual(index.intersect(token, r50)['ids'], [50])  # later edit kept
                all_hit = index.intersect(token, ALL)
                self.assertEqual(all_hit['version'], 19)
                self.assertEqual(all_hit['ids'], sorted(expected_v19))
                self.assertEqual(all_hit['ids'], sorted(set(all_hit['ids'])))
            finally:
                index.close_view(token)

            window19 = index.undo_window()
            self.assertEqual([e['version'] for e in window19['entries']], list(range(4, 20)))
            entry19 = next(e for e in window19['entries'] if e['version'] == 19)
            self.assertEqual((entry19['kind'], entry19['target_version'], entry19['undoable']),
                             ('undo', 3, False))
            with self.assertRaises(UndoRejected) as undo_undo:
                index.undo_batch(19, 19)
            self.assertEqual(undo_undo.exception.reason, 'not_edit_batch')
            index.compact()
            self.assertEqual(index.status()['generation'], 2)
            index.apply(19, [insert(777, [777, 777, 778, 778])])  # v20
        with Index(self.data) as reopened:
            status = reopened.status()
            self.assertEqual((status['version'], status['generation'], status['undo_records']),
                             (20, 2, 20))
            token = reopened.open_view()['view']
            try:
                hit = reopened.intersect(token, [777, 777, 778, 778])
                self.assertEqual((hit['version'], hit['ids']), (20, [777]))
                all_hit = reopened.intersect(token, ALL)
                self.assertEqual(all_hit['ids'], sorted([*expected_v19, 777]))
            finally:
                reopened.close_view(token)
            window = reopened.undo_window()
            self.assertEqual([e['version'] for e in window['entries']], list(range(5, 21)))
            self.assertEqual(next(e for e in window['entries'] if e['version'] == 19)['kind'], 'undo')

        # A directory written by an undo-unaware engine (no history file)
        # keeps working; batches committed after upgrade become undoable.
        old_style = self.run_dir / 'old-style'
        with Index(old_style) as legacy:
            legacy.apply(0, [insert(1, r1)])
        (old_style / 'history').unlink()
        with Index(old_style) as upgraded:
            self.assertEqual(upgraded.status()['version'], 1)
            self.assertEqual(upgraded.status()['undo_records'], 0)
            self.assertEqual(upgraded.undo_window()['entries'][0]['reason'], 'no_record')
            upgraded.apply(1, [insert(2, r2)])  # v2 recorded by the new engine
            result = upgraded.undo_batch(2, 2)
            self.assertEqual(result['version'], 3)
            token = upgraded.open_view()['view']
            try:
                self.assertEqual(upgraded.intersect(token, ALL)['ids'], [1])
            finally:
                upgraded.close_view(token)

    def test_batch_undo_service_crash_boundaries(self):
        for hook, after_publish in (('undo_before_root', False), ('undo_after_root', True)):
            with self.subTest(hook=hook):
                data = self.run_dir / hook / 'db'
                with Index(data) as index:
                    index.apply(0, [insert(1, [0, 0, 1, 1]), insert(2, [10, 10, 11, 11]),
                                    insert(3, [20, 20, 21, 21])])                 # v1
                    index.apply(1, [delete(1), delete(2), insert(2, [100, 100, 101, 101]),
                                    insert(4, [30, 30, 31, 31])])                    # v2 target
                    for i in range(4):
                        index.apply(2 + i, [insert(100 + i, [5000 + i * 100, 0,
                                                              5001 + i * 100, 1])])  # v3..v6
                crash_run = self.run_dir / (hook + '-crash')
                with Service(crash_run, data, hook) as service:
                    port = service.ready()
                    with connect(port) as sock:
                        self.assertEqual(rpc(sock, 'status')['version'], 6)
                        (crash_run / 'armed').touch()
                        send(sock, {'cmd': 'undo_batch', 'expected_version': 6,
                                    'target_version': 2})
                        service.barrier()
                        service.kill()
                        with self.assertRaises((EOFError, ConnectionResetError, OSError)):
                            receive(sock)
                with Service(self.run_dir / (hook + '-restart'), data) as restarted:
                    port = restarted.ready()
                    with connect(port) as sock:
                        status = rpc(sock, 'status')
                        if after_publish:
                            current = 7
                            self.assertEqual(status['version'], current)
                            token = rpc(sock, 'open_view')['view']
                            result = rpc(sock, 'intersect', view=token, window=ALL)
                            rpc(sock, 'close_view', view=token)
                            self.assertEqual(result['version'], 7)
                            self.assertIn(1, result['ids'])
                            self.assertIn(2, result['ids'])
                            self.assertNotIn(4, result['ids'])
                            refused = undo_call(sock, 'undo_batch', expected_version=7,
                                                target_version=2)
                            self.assertFalse(refused['ok'], refused)
                            self.assertIn(refused.get('reason'), ('id_touched', 'out_of_window'))
                            self.assertEqual(rpc(sock, 'status')['version'], 7)
                        else:
                            current = 6
                            self.assertEqual(status['version'], current)
                            window = rpc(sock, 'undo_window')
                            entry = next(e for e in window['entries'] if e['version'] == 2)
                            self.assertTrue(entry['undoable'], entry)
                            accepted = undo_call(sock, 'undo_batch', expected_version=6,
                                                 target_version=2)
                            self.assertTrue(accepted['ok'], accepted)
                            self.assertEqual(accepted['version'], 7)
                            self.assertEqual(accepted['ids'], [1, 2, 4])
                            current = 7
                            token = rpc(sock, 'open_view')['view']
                            result = rpc(sock, 'intersect', view=token, window=ALL)
                            rpc(sock, 'close_view', view=token)
                            self.assertEqual((result['version'], 1 in result['ids'],
                                              4 in result['ids']), (7, True, False))
                        edit = rpc(sock, 'apply',
                                   expected_version=current,
                                   operations=[insert(999, [1, 2, 3, 4])])
                        self.assertEqual(edit['version'], current + 1)

if __name__ == '__main__':
    unittest.main(verbosity=2)
