"""Idempotent, safely retryable edit batches.

Covers request identifier validation, durable result recovery across restarts
and compaction, the 48-version retention window, SIGKILL at both durability
boundaries, replay while another writer is paused before publication, and the
zero-growth replay requirement over the fixed workload.
"""
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from durable_rectangle_tree import Index, IndexErrorBase
from durable_rectangle_tree._disk import REQUEST_RECORD_SIZE
from durable_rectangle_tree.__main__ import receive, send
from tools._harness import ALL, Service, connect, insert, delete, oracle, rpc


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


def regular_bytes(directory):
    return sum(path.stat().st_size for path in Path(directory).iterdir() if path.is_file())


def core(result):
    return {key: value for key, value in result.items() if key != 'ok'}


class IdempotencyTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.run_dir = Path(temporary.name)
        self.data = self.run_dir / 'db'

    def test_identified_apply_replays_original_result(self):
        with Index(self.data) as index:
            first = index.apply(0, [insert(1, [0, 0, 1, 1])], request_id='map-batch-1')
            self.assertEqual(first, {'version': 1, 'generation': 1})
            # Exact resend, even from another "connection", returns the same result.
            for _ in range(5):
                self.assertEqual(index.apply(0, [insert(1, [0, 0, 1, 1])],
                                             request_id='map-batch-1'), first)
            self.assertEqual(index.status()['version'], 1)
            # Field order and JSON whitespace never participate in equality.
            replayed = index.apply(
                0, [{'rect': [0, 0, 1, 1], 'id': 1, 'op': 'insert'}], request_id='map-batch-1')
            self.assertEqual(replayed, first)
            # Bytes identifiers are accepted too.
            self.assertEqual(index.apply(0, [insert(1, [0, 0, 1, 1])],
                                         request_id=b'map-batch-1'), first)
            # Same identifier and expected version, different ordered batch: conflict.
            with self.assertRaises(IndexErrorBase) as mismatch:
                index.apply(0, [insert(2, [0, 0, 1, 1])], request_id='map-batch-1')
            self.assertEqual(mismatch.exception.code, 'conflict')
            # Reordering the same operations changes the ordered batch.
            ops = [insert(3, [1, 1, 1, 1]), insert(4, [2, 2, 2, 2])]
            index.apply(1, ops, request_id='ordered')
            with self.assertRaises(IndexErrorBase) as reordered:
                index.apply(1, list(reversed(ops)), request_id='ordered')
            self.assertEqual(reordered.exception.code, 'conflict')
            # The same identifier at a different expected version is a fresh batch.
            other = index.apply(2, [insert(5, [3, 3, 3, 3])], request_id='map-batch-1')
            self.assertEqual(other, {'version': 3, 'generation': 1})
            # Unidentified calls keep the legacy conflict behavior.
            with self.assertRaises(IndexErrorBase) as stale:
                index.apply(0, [insert(9, [0, 0, 1, 1])])
            self.assertEqual(stale.exception.code, 'conflict')

    def test_request_id_validation_and_legacy_directories(self):
        with Index(self.data) as index:
            index.apply(0, [insert(1, [0, 0, 1, 1])])
            self.assertFalse((self.data / 'requests').exists())
            for bad in ('', 'a' * 65, 'tab\there', 'space ok?\x7f', 'uni-☃', 7, 3.5, (), []):
                with self.assertRaises(IndexErrorBase) as invalid:
                    index.apply(1, [insert(2, [0, 0, 1, 1])], request_id=bad)
                self.assertEqual(invalid.exception.code, 'input', bad)
            for index_value, good in enumerate((' ', '~', 'A' * 64, '0123456789abcdef')):
                result = index.apply(index.status()['version'],
                                     [insert(300 + index_value, [0, 0, 1, 1])], request_id=good)
                self.assertEqual(result['version'], index.status()['version'])
        # A directory created by the old interface reopens and accepts new calls.
        with Index(self.data) as reopened:
            self.assertEqual(scan(reopened)['version'], reopened.status()['version'])
            reopened.apply(reopened.status()['version'],
                           [insert(200, [0, 0, 1, 1])], request_id='after-upgrade')
        with Index(self.data) as again:
            result = again.apply(again.status()['version'] - 1,
                                 [insert(200, [0, 0, 1, 1])], request_id='after-upgrade')
            self.assertEqual(result['version'], again.status()['version'])

    def test_retention_window_covers_48_committed_versions(self):
        with Index(self.data) as index:
            for version in range(60):
                index.apply(version, [insert(1000 + version, [version, 0, version, 0])],
                            request_id=f'rid-{version:03d}')
            self.assertEqual((self.data / 'requests').stat().st_size,
                             48 * REQUEST_RECORD_SIZE)
            # Evicted outcomes can no longer be confirmed: stale version conflict.
            for version in range(12):
                with self.assertRaises(IndexErrorBase) as lost:
                    index.apply(version, [insert(1000 + version, [version, 0, version, 0])],
                                request_id=f'rid-{version:03d}')
                self.assertEqual(lost.exception.code, 'conflict')
            # Everything inside the window still returns its original result.
            for version in range(12, 60):
                self.assertEqual(
                    index.apply(version, [insert(1000 + version, [version, 0, version, 0])],
                                request_id=f'rid-{version:03d}'),
                    {'version': version + 1, 'generation': 1})
            index.compact()
        # Restart and another compaction must not lose the retained window.
        with Index(self.data) as reopened:
            reopened.compact()
        with Index(self.data) as reopened:
            for version in range(12, 60):
                self.assertEqual(
                    reopened.apply(version, [insert(1000 + version, [version, 0, version, 0])],
                                   request_id=f'rid-{version:03d}'),
                    {'version': version + 1, 'generation': 1})

    def test_sigkill_before_and_after_durable_publication(self):
        for hook in ('apply_partial_page', 'apply_before_root', 'apply_after_root'):
            with self.subTest(hook=hook):
                data = self.run_dir / hook
                published = hook == 'apply_after_root'
                prior = {i: [i, i, i, i] for i in range(32)}
                batch = [delete(0), insert(99, [9, 9, 10, 10])]
                with Service(self.run_dir / (hook + '-crash'), data, hook) as service:
                    with connect(service.ready()) as sock:
                        rpc(sock, 'apply', expected_version=0,
                            operations=[insert(i, prior[i]) for i in range(32)])
                        (service.run / 'armed').touch()
                        send(sock, {'cmd': 'apply', 'expected_version': 1,
                                    'operations': batch, 'request_id': 'move-batch'})
                        service.barrier()
                        service.kill()
                        with self.assertRaises((EOFError, ConnectionResetError)):
                            receive(sock)
                with Service(self.run_dir / (hook + '-restart'), data) as service:
                    with connect(service.ready()) as sock:
                        status = rpc(sock, 'status')
                        expected_version = 2 if published else 1
                        self.assertEqual((status['version'], status['generation']),
                                         (expected_version, 1))
                        expected = dict(prior)
                        if published:
                            expected.pop(0)
                            expected[99] = [9, 9, 10, 10]
                        for window in (ALL, [0, 0, 0, 0], [9, 9, 10, 10]):
                            hit = net_scan(sock, window)
                            self.assertEqual((hit['version'], hit['ids']),
                                             (expected_version, oracle(expected, window)))
                        # The resend either commits once (pre-publication) or returns
                        # the original successful result (post-publication); either
                        # way the move batch is now durable exactly once.
                        reply = rpc(sock, 'apply', expected_version=1,
                                    operations=batch, request_id='move-batch')
                        self.assertEqual(core(reply), {'version': 2, 'generation': 1})
                        self.assertEqual(rpc(sock, 'status')['version'], 2)
                        committed = dict(prior)
                        committed.pop(0)
                        committed[99] = [9, 9, 10, 10]
                        self.assertEqual(net_scan(sock)['ids'], sorted(committed))
                        # A second resend still cannot apply twice.
                        self.assertEqual(core(rpc(sock, 'apply', expected_version=1,
                                                  operations=batch,
                                                  request_id='move-batch')),
                                         {'version': 2, 'generation': 1})
                        # Changed content under the same identity now conflicts.
                        send(sock, {'cmd': 'apply', 'expected_version': 1,
                                    'operations': [insert(100, [0, 0, 0, 0])],
                                    'request_id': 'move-batch'})
                        self.assertEqual(receive(sock)['error'], 'conflict')
                        # Editing continues from the current logical version.
                        following = rpc(sock, 'apply', expected_version=2,
                                        operations=[insert(101, [0, 0, 0, 0])],
                                        request_id='next-batch')
                        self.assertEqual(core(following), {'version': 3, 'generation': 1})
                        self.assertEqual(net_scan(sock)['ids'],
                                         sorted({*committed, 101}))

    def test_sigkill_during_window_rewrite_keeps_authoritative_outcomes(self):
        # The 49th identified commit rewrites the request log (oldest record leaves
        # the 48-version window). A kill after that rewrite but before ROOT
        # publication must reopen at version 48, drop only the orphan v49 outcome
        # and let the batch replay exactly once.
        data = self.run_dir / 'rewrite-crash'
        with Service(self.run_dir / 'rewrite-crash-svc', data,
                     'apply_before_root') as service:
            with connect(service.ready()) as sock:
                for version in range(48):
                    rpc(sock, 'apply', expected_version=version,
                        operations=[insert(1000 + version, [version, 0, version, 0])],
                        request_id=f'rid-{version:03d}')
                self.assertEqual(rpc(sock, 'status')['version'], 48)
                (service.run / 'armed').touch()
                send(sock, {'cmd': 'apply', 'expected_version': 48,
                            'operations': [insert(2000, [0, 0, 0, 0])],
                            'request_id': 'rid-048'})
                service.barrier()
                service.kill()
                with self.assertRaises((EOFError, ConnectionResetError)):
                    receive(sock)
        with Service(self.run_dir / 'rewrite-crash-restart', data) as service:
            with connect(service.ready()) as sock:
                status = rpc(sock, 'status')
                self.assertEqual(status['version'], 48)
                self.assertFalse((data / 'requests.pending').exists())
                # The window rewrite had already evicted the oldest (v1) outcome,
                # which now resolves as an ordinary stale-version conflict.
                send(sock, {'cmd': 'apply', 'expected_version': 0,
                            'operations': [insert(1000, [0, 0, 0, 0])],
                            'request_id': 'rid-000'})
                self.assertEqual(receive(sock)['error'], 'conflict')
                # The remaining 47 authoritative outcomes are all still replayable.
                for version in range(1, 48):
                    self.assertEqual(core(rpc(sock, 'apply', expected_version=version,
                                              operations=[insert(1000 + version,
                                                                 [version, 0, version, 0])],
                                              request_id=f'rid-{version:03d}')),
                                     {'version': version + 1, 'generation': 1})
                self.assertEqual(rpc(sock, 'status')['version'], 48)
                # The interrupted 49th batch now commits exactly once.
                committed = rpc(sock, 'apply', expected_version=48,
                                operations=[insert(2000, [0, 0, 0, 0])],
                                request_id='rid-048')
                self.assertEqual(core(committed), {'version': 49, 'generation': 1})
                self.assertEqual(core(rpc(sock, 'apply', expected_version=48,
                                          operations=[insert(2000, [0, 0, 0, 0])],
                                          request_id='rid-048')),
                                 {'version': 49, 'generation': 1})
                self.assertEqual(rpc(sock, 'status')['version'], 49)

    def test_replay_served_while_another_writer_is_paused(self):
        with Service(self.run_dir / 'paused-server', self.data,
                     'apply_before_root') as service:
            port = service.ready()
            with connect(port) as first, connect(port) as paused, connect(port) as watcher:
                early = rpc(first, 'apply', expected_version=0,
                            operations=[insert(i, [i, i, i, i]) for i in range(16)],
                            request_id='early-batch')
                self.assertEqual(core(early), {'version': 1, 'generation': 1})
                snapshot = rpc(watcher, 'open_view')
                (service.run / 'armed').touch()
                send(paused, {'cmd': 'apply', 'expected_version': 1,
                              'operations': [delete(0), insert(50, [5, 5, 6, 6])],
                              'request_id': 'paused-batch'})
                service.barrier()
                # The paused mutation has written pages and a request record but
                # has not published ROOT. A valid replay of the earlier success on
                # another connection must be answered before writing resumes.
                replay = rpc(first, 'apply', expected_version=0,
                             operations=[insert(i, [i, i, i, i]) for i in range(16)],
                             request_id='early-batch')
                self.assertEqual(replay, early)
                # A fresh view still sees the last published state.
                fresh = net_scan(watcher)
                self.assertEqual((fresh['version'], fresh['ids']),
                                 (1, list(range(16))))
                held = rpc(watcher, 'intersect', view=snapshot['view'], window=ALL)
                self.assertEqual((held['version'], held['ids']), (1, list(range(16))))
                (service.run / 'release').touch()
                self.assertEqual(receive(paused),
                                 {'ok': True, 'version': 2, 'generation': 1})
                # After publication, new views see version 2 while the opened view
                # keeps its original result.
                advanced = net_scan(watcher)
                expected = [*range(1, 16), 50]
                self.assertEqual((advanced['version'], advanced['ids']), (2, expected))
                self.assertEqual(rpc(watcher, 'intersect', view=snapshot['view'],
                                     window=ALL)['ids'], list(range(16)))
                rpc(watcher, 'close_view', view=snapshot['view'])
                # The paused batch itself is now also replayable.
                again = rpc(first, 'apply', expected_version=1,
                            operations=[delete(0), insert(50, [5, 5, 6, 6])],
                            request_id='paused-batch')
                self.assertEqual(core(again), {'version': 2, 'generation': 1})
                self.assertEqual(rpc(first, 'status')['version'], 2)

    def test_replay_never_grows_files_over_the_loopback_service(self):
        with Service(self.run_dir / 'server', self.data) as service:
            port = service.ready()
            with connect(port) as sock:
                for version in range(20):
                    rpc(sock, 'apply', expected_version=version,
                        operations=[insert(version, [version, 0, version, 0])],
                        request_id=f'wire-{version}')
                baseline = regular_bytes(self.data)
                for _ in range(25):
                    for version in range(20):
                        reply = rpc(sock, 'apply', expected_version=version,
                                    operations=[insert(version, [version, 0, version, 0])],
                                    request_id=f'wire-{version}')
                        self.assertEqual(core(reply),
                                         {'version': version + 1, 'generation': 1})
                        self.assertEqual(regular_bytes(self.data), baseline)
                # Wire-level identifier validation and field rejection.
                send(sock, {'cmd': 'apply', 'expected_version': 20,
                            'operations': [insert(21, [0, 0, 0, 0])], 'request_id': 'bad\tid'})
                self.assertEqual(receive(sock)['error'], 'input')
                send(sock, {'cmd': 'apply', 'expected_version': 20,
                            'operations': [insert(22, [0, 0, 0, 0])], 'request_id': None})
                self.assertEqual(receive(sock)['error'], 'input')
                send(sock, {'cmd': 'apply', 'expected_version': 20,
                            'operations': [insert(23, [0, 0, 0, 0])], 'request_id': 9})
                self.assertEqual(receive(sock)['error'], 'input')
                send(sock, {'cmd': 'apply', 'expected_version': 20,
                            'operations': [insert(21, [0, 0, 0, 0])], 'extra': 1})
                self.assertEqual(receive(sock)['error'], 'input')

    def test_window_boundary_is_exactly_48_versions(self):
        def replay(version, object_id):
            return index.apply(
                version, [insert(object_id, [version, 0, version, 0])],
                request_id=f'rid-{version:03d}')

        with Index(self.data) as index:
            for version in range(48):
                index.apply(version, [insert(1000 + version, [version, 0, version, 0])],
                            request_id=f'rid-{version:03d}')
            # Exactly 48 outcomes fit without any rewrite.
            self.assertEqual((self.data / 'requests').stat().st_size,
                             48 * REQUEST_RECORD_SIZE)
            for version in range(48):
                self.assertEqual(replay(version, 1000 + version),
                                 {'version': version + 1, 'generation': 1})
            # The 49th identified version evicts only the oldest outcome.
            index.apply(48, [insert(2000, [0, 0, 0, 0])], request_id='rid-048')
            self.assertEqual((self.data / 'requests').stat().st_size,
                             48 * REQUEST_RECORD_SIZE)
            with self.assertRaises(IndexErrorBase) as evicted:
                replay(0, 1000)
            self.assertEqual(evicted.exception.code, 'conflict')
            # Versions 1..48 remain replayable, so the newest 48 are intact.
            for version in range(1, 48):
                self.assertEqual(replay(version, 1000 + version),
                                 {'version': version + 1, 'generation': 1})
            self.assertEqual(index.apply(48, [insert(2000, [0, 0, 0, 0])],
                                         request_id='rid-048'),
                             {'version': 49, 'generation': 1})

    def test_corrupt_request_log_refuses_startup(self):
        with Index(self.data) as index:
            for version in range(3):
                index.apply(version, [insert(version, [version, 0, version, 0])],
                            request_id=f'rid-{version}')
        log = self.data / 'requests'
        raw = bytearray(log.read_bytes())
        # Flip a payload byte inside the middle record, keeping its length intact;
        # the CRC-32 trailer must reject it instead of silently changing semantics.
        raw[REQUEST_RECORD_SIZE + 4] ^= 0x01
        log.write_bytes(bytes(raw))
        broken_index = None
        try:
            broken_index = Index(self.data)
        except IndexErrorBase as exc:
            self.assertEqual(exc.code, 'corruption')
        else:
            self.fail('corrupt request log was accepted')
        finally:
            if broken_index is not None:
                broken_index.close()

    def test_request_pending_file_is_discarded_on_reopen(self):
        with Index(self.data) as index:
            index.apply(0, [insert(1, [0, 0, 0, 0])], request_id='only-batch')
        # A leftover staging file from an interrupted window rewrite is harmless.
        (self.data / 'requests.pending').write_bytes(b'partial staging payload')
        with Index(self.data) as reopened:
            self.assertFalse((self.data / 'requests.pending').exists())
            self.assertEqual(reopened.apply(0, [insert(1, [0, 0, 0, 0])],
                                            request_id='only-batch'),
                             {'version': 1, 'generation': 1})


if __name__ == '__main__':
    unittest.main(verbosity=2)
