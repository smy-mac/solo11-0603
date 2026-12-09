"""Regression tests for the durable change stream and its single subscriber."""
from pathlib import Path
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from durable_rectangle_tree import Index, IndexErrorBase
from durable_rectangle_tree._changes import BACKLOG_LIMIT
from durable_rectangle_tree._tree import overlaps
from tools._harness import Service, connect, delete, insert, require, rpc
from tools._subscription import SPACE_LIMIT, subscription_run


def rect_at(key, x, y, size=1):
    return insert(key, [x, y, x + size, y + size])


class ChangeStreamTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.run_dir = Path(temporary.name)
        self.data = self.run_dir / 'db'

    def _seed(self, index):
        index.apply(0, [insert(1, [0, 0, 4, 4]), insert(2, [10, 10, 14, 14]),
                        insert(3, [20, 20, 24, 24])])

    def test_change_records_befores_afters_order_and_omission(self):
        with Index(self.data) as index:
            self._seed(index)
            index.enable_subscription()
            # Move 1, delete 2, insert 4: every side must be reported correctly.
            index.apply(1, [delete(1), insert(1, [5, 5, 8, 8]), delete(2), insert(4, [30, 30, 31, 31])])
            record = index.read_changes(2)
            self.assertEqual(record['version'], 2)
            self.assertEqual(record['changes'], [
                {'id': 1, 'before': [0, 0, 4, 4], 'after': [5, 5, 8, 8]},
                {'id': 2, 'before': [10, 10, 14, 14], 'after': None},
                {'id': 4, 'before': None, 'after': [30, 30, 31, 31]}])
            self.assertEqual([c['id'] for c in record['changes']], sorted(c['id'] for c in record['changes']))
            # An ID moved back to its identical rectangle yields an empty version.
            index.apply(2, [delete(1), insert(1, [5, 5, 8, 8])])
            empty = index.read_changes(3)
            self.assertEqual(empty['version'], 3)
            self.assertEqual(empty['changes'], [])
            # Reads are retryable and identical until explicitly acknowledged.
            self.assertEqual(index.read_changes(2)['changes'], record['changes'])
            self.assertEqual(index.read_changes(3)['changes'], empty['changes'])

    def test_acknowledgment_rules_and_trimming(self):
        with Index(self.data) as index:
            self._seed(index)
            index.enable_subscription()
            for version in range(1, 7):
                index.apply(version, [rect_at(100 + version, version, version)])
            # Reads below or at the acknowledgment are rejected; future reads too.
            index.acknowledge(3)
            with self.assertRaises(IndexErrorBase) as expired:
                index.read_changes(2)
            self.assertEqual(expired.exception.code, 'expired')
            with self.assertRaises(IndexErrorBase) as future:
                index.read_changes(8)
            self.assertEqual(future.exception.code, 'input')
            # Duplicate or older acknowledgments return the current value.
            self.assertEqual(index.acknowledge(1)['acknowledged'], 3)
            self.assertEqual(index.acknowledge(3)['acknowledged'], 3)
            # An acknowledgment beyond the committed head is refused.
            with self.assertRaises(IndexErrorBase) as ahead:
                index.acknowledge(99)
            self.assertEqual(ahead.exception.code, 'conflict')
            index.acknowledge(7)
            self.assertEqual(index.status()['subscription']['backlog'], 0)
            blob = (self.data / 'CHANGES').read_bytes()
            self.assertLess(len(blob), 64)  # only the sealed header remains
        with Index(self.data) as reopened:
            sub = reopened.status()['subscription']
            self.assertTrue(sub['enabled'])
            self.assertEqual((sub['acknowledged'], sub['backlog']), (7, 0))
            with self.assertRaises(IndexErrorBase):
                reopened.read_changes(4)

    def test_backlog_capacity_rejects_edits_but_not_queries_or_compaction(self):
        with Index(self.data) as index:
            self._seed(index)
            index.enable_subscription()
            for offset in range(BACKLOG_LIMIT):
                index.apply(1 + offset, [rect_at(50 + offset, offset, offset)])
            self.assertEqual(index.status()['subscription']['backlog'], BACKLOG_LIMIT)
            blocked = [delete(3), insert(900, [1, 1, 2, 2])]
            with self.assertRaises(IndexErrorBase) as full:
                index.apply(1 + BACKLOG_LIMIT, blocked)
            self.assertEqual(full.exception.code, 'capacity')
            # Rejection changes neither the map, the version nor the backlog.
            status = index.status()
            self.assertEqual(status['version'], 1 + BACKLOG_LIMIT)
            self.assertEqual(status['subscription']['backlog'], BACKLOG_LIMIT)
            view = index.open_view()['view']
            self.assertEqual(index.intersect(view, [20, 20, 24, 24])['ids'], [3])
            index.close_view(view)
            index.compact()
            # Acknowledging one prefix releases exactly one slot.
            index.acknowledge(2)
            self.assertEqual(index.status()['subscription']['backlog'], BACKLOG_LIMIT - 1)
            result = index.apply(1 + BACKLOG_LIMIT, blocked)
            self.assertEqual(result['version'], 2 + BACKLOG_LIMIT)
            self.assertEqual(index.status()['subscription']['backlog'], BACKLOG_LIMIT)

    def test_subscription_disabled_keeps_legacy_behavior(self):
        with Index(self.data) as index:
            self._seed(index)
            self.assertNotIn('subscription', index.status())
            with self.assertRaises(IndexErrorBase) as off:
                index.read_changes(1)
            self.assertEqual(off.exception.code, 'input')
            with self.assertRaises(IndexErrorBase):
                index.acknowledge(1)
            index.apply(1, [delete(3)])
        self.assertEqual(sorted(p.name for p in self.data.iterdir()),
                         ['LOCK', 'ROOT', 'pages.1', 'wal.1'])
        with Index(self.data) as reopened:
            self.assertNotIn('subscription', reopened.status())
            reopened.enable_subscription()
            self.assertEqual(reopened.status()['subscription']['acknowledged'], 2)

    def test_edge_and_corner_contact_refreshes_affected_windows(self):
        # The cache uses closed-rectangle intersection on either side of each edit.
        with Index(self.data) as index:
            self._seed(index)
            index.enable_subscription()
            index.apply(1, [delete(1), insert(1, [4, 4, 6, 6])])  # old rect ended at 4,4
            record = index.read_changes(2)['changes']
            self.assertEqual([c['id'] for c in record], [1])
            before, after = record[0]['before'], record[0]['after']
            for window in ([4, 4, 4, 4], [4, 0, 4, 20], [0, 4, 20, 4], [6, 6, 6, 6]):
                hit = any(overlaps(tuple(side), tuple(window))
                          for change in record for side in (change['before'], change['after'])
                          if side is not None)
                self.assertTrue(hit, window)
            # Sanity: a disjoint window must not hit.
            self.assertFalse(any(overlaps(tuple(side), (100, 100, 101, 101))
                                 for change in record for side in (change['before'], change['after'])
                                 if side is not None))

    def test_concurrent_pause_reader_and_fresh_view_at_unpublished_version(self):
        # While version 48 is mid-commit (durable pages written, ROOT unpublished),
        # the subscriber drains 33..47 and another client opens a fresh view at 47.
        with Service(self.run_dir / 'server', self.data, 'apply_before_root') as service:
            port = service.ready()
            with connect(port) as writer, connect(port) as consumer, connect(port) as other:
                for version in range(32):
                    rpc(writer, 'apply', expected_version=version,
                        operations=[rect_at(version, version % 16, version % 16)])
                rpc(consumer, 'enable_subscription')
                for version in range(32, 47):
                    rpc(writer, 'apply', expected_version=version,
                        operations=[rect_at(200 + version, version % 8, version % 8)])
                # The 48th edit (version 48, expected_version 47) blocks before ROOT.
                (service.run / 'armed').touch()
                import json as _json
                from durable_rectangle_tree.__main__ import send, receive
                send(writer, {'cmd': 'apply', 'expected_version': 47,
                              'operations': [rect_at(999, 1, 1)]})
                service.barrier()
                # The blocked commit is not visible to readers or change reads.
                drained = []
                for version in range(33, 48):
                    drained.append(rpc(consumer, 'read_changes', start=version)['version'])
                self.assertEqual(drained, list(range(33, 48)))
                token = rpc(other, 'open_view')['view']
                hit = rpc(other, 'intersect', view=token, window=[0, 0, 4096, 4096])
                self.assertEqual(hit['version'], 47)
                self.assertNotIn(999, hit['ids'])
                rpc(other, 'close_view', view=token)
                (service.run / 'release').touch()
                published = receive(writer)
                self.assertTrue(published['ok'], published)
                self.assertEqual(published['version'], 48)
                record = rpc(consumer, 'read_changes', start=48)
                self.assertEqual([c['id'] for c in record['changes']], [999])

    def test_wire_commands_and_offline_restart_catch_up(self):
        with Service(self.run_dir / 'server', self.data) as service:
            port = service.ready()
            with connect(port) as client, connect(port) as subscriber:
                rpc(client, 'apply', expected_version=0, operations=[insert(7, [1, 2, 3, 4])])
                rpc(subscriber, 'enable_subscription')
                rpc(client, 'apply', expected_version=1,
                    operations=[delete(7), insert(7, [5, 6, 7, 8]), insert(8, [0, 0, 0, 0])])
                record = rpc(subscriber, 'read_changes', start=2)
                self.assertEqual(record['committed_version'], 2)
                self.assertEqual([c['id'] for c in record['changes']], [7, 8])
                rpc(subscriber, 'acknowledge', version=2)
        with Service(self.run_dir / 'restarted', self.data) as service:
            port = service.ready()
            with connect(port) as subscriber:
                status = rpc(subscriber, 'status')
                self.assertEqual(status['subscription']['acknowledged'], 2)
                expired = rpc_raw_error(subscriber, 'read_changes', start=2)
                self.assertEqual(expired['error'], 'expired')

    def test_recovery_reconciles_dangling_and_durable_change_records(self):
        for hook, survived in (('apply_before_root', False), ('apply_after_root', True)):
            with self.subTest(hook=hook):
                data = self.run_dir / hook
                with Service(self.run_dir / (hook + '-crash'), data, hook) as service:
                    with connect(service.ready()) as sock:
                        rpc(sock, 'apply', expected_version=0, operations=[insert(1, [0, 0, 1, 1])])
                        rpc(sock, 'enable_subscription')
                        (service.run / 'armed').touch()
                        send_apply(sock, 1, [delete(1), insert(2, [3, 3, 3, 3])])
                        service.barrier()
                        service.kill()
                with Service(self.run_dir / (hook + '-restart'), data) as restarted:
                    with connect(restarted.ready()) as sock:
                        version = 2 if survived else 1
                        status = rpc(sock, 'status')
                        self.assertEqual(status['version'], version)
                        sub = status['subscription']
                        self.assertEqual((sub['committed_version'], sub['backlog']),
                                         (version, version - sub['acknowledged']))
                        if survived:
                            record = rpc(sock, 'read_changes', start=2)
                            self.assertEqual([c['id'] for c in record['changes']], [1, 2])
                        else:
                            error = rpc_raw_error(sock, 'read_changes', start=2)
                            self.assertEqual(error['error'], 'input')  # version 2 not committed
                        # The original edit retries at exactly the recovered version.
                        rpc(sock, 'apply', expected_version=version,
                            operations=[delete(1), insert(2, [3, 3, 3, 3])] if not survived
                            else [insert(3, [9, 9, 9, 9])])

    def test_recovery_rebuilds_ack_when_subscriber_file_is_lost(self):
        with Index(self.data) as index:
            index.apply(0, [rect_at(1, 0, 0), rect_at(2, 2, 2)])
            index.enable_subscription()
            index.apply(1, [rect_at(3, 3, 3)])
            index.apply(2, [rect_at(4, 4, 4)])
        # Losing only SUBSCRIBER rebuilds the ack to the oldest retained version.
        (self.data / 'SUBSCRIBER').unlink()
        with Index(self.data) as reopened:
            sub = reopened.status()['subscription']
            self.assertEqual((sub['acknowledged'], sub['backlog']), (1, 2))
            record = reopened.read_changes(2)
            self.assertEqual([c['id'] for c in record['changes']], [3])

    def test_recovery_drops_dangling_record_left_by_unpublished_commit(self):
        with Index(self.data) as index:
            index.apply(0, [rect_at(1, 0, 0)])
            index.enable_subscription()
            index.apply(1, [rect_at(2, 1, 1)])
            # Simulate a crash window: the change record for v3 is durable but
            # ROOT still points at v2 (record ahead of the authoritative tree).
            index._changes.append(3, [(99, None, (7, 7, 7, 7))])
        with Index(self.data) as reopened:
            sub = reopened.status()['subscription']
            self.assertEqual(reopened.status()['version'], 2)
            self.assertEqual((sub['committed_version'], sub['backlog']), (2, 1))
            self.assertEqual(reopened.read_changes(2)['version'], 2)
            with self.assertRaises(IndexErrorBase) as future:
                reopened.read_changes(3)
            self.assertEqual(future.exception.code, 'input')
            # The original edit can now commit at the recovered version.
            reopened.apply(2, [rect_at(99, 7, 7)])
            self.assertEqual(reopened.read_changes(3)['changes'][0]['id'], 99)

    def test_compaction_preserves_stream_and_acknowledgment(self):
        with Index(self.data) as index:
            self._seed(index)
            index.enable_subscription()
            index.apply(1, [delete(3), rect_at(5, 1, 1)])
            index.acknowledge(2)
            generation_before = index.status()['generation']
            index.compact()
            self.assertEqual(index.status()['generation'], generation_before + 1)
            sub = index.status()['subscription']
            self.assertEqual((sub['acknowledged'], sub['committed_version']), (2, 2))
            with self.assertRaises(IndexErrorBase):
                index.read_changes(2)  # trimmed by the acknowledgment, not the compaction
        with Index(self.data) as reopened:
            reopened.compact()
            self.assertEqual(reopened.status()['subscription']['acknowledged'], 2)

    def test_recovery_matches_acknowledgment_durability_boundary(self):
        for hook, durable in (('ack_before_publish', False), ('ack_after_publish', True)):
            with self.subTest(hook=hook):
                data = self.run_dir / hook
                with Service(self.run_dir / (hook + '-crash'), data, hook) as service:
                    with connect(service.ready()) as sock:
                        for version in range(3):
                            rpc(sock, 'apply', expected_version=version,
                                operations=[rect_at(version + 1, version, version)])
                        rpc(sock, 'enable_subscription')
                        for version in range(3, 6):
                            rpc(sock, 'apply', expected_version=version,
                                operations=[rect_at(version + 1, version, version)])
                        # Backlog of three fills part of the window; ack version 4 under the barrier.
                        (service.run / 'armed').touch()
                        send_ack(sock, 4)
                        service.barrier()
                        service.kill()
                with Service(self.run_dir / (hook + '-restart'), data) as restarted:
                    with connect(restarted.ready()) as sock:
                        status = rpc(sock, 'status')
                        sub = status['subscription']
                        if durable:
                            self.assertEqual(sub['acknowledged'], 4)
                            self.assertEqual(rpc_raw_error(sock, 'read_changes', start=4)['error'],
                                             'expired')
                            rpc(sock, 'read_changes', start=5)
                        else:
                            self.assertEqual(sub['acknowledged'], 3)
                            rpc(sock, 'read_changes', start=4)
                        # A new edit is accepted only when the recovered ack frees a slot;
                        # here the backlog is below the limit in both outcomes.
                        rpc(sock, 'apply', expected_version=6, operations=[rect_at(50, 0, 0)])

    def test_concurrent_writers_and_acknowledger_never_corrupt_stream(self):
        # Regression for the append/acknowledge race that lost retained records.
        import time
        with Index(self.data) as index:
            for version in range(8):
                index.apply(version, [rect_at(version, version, version)])
            index.enable_subscription()
            errors = []
            target = 72
            per_writer = (target - 8) // 4

            def writer(tid):
                landed = attempts = 0
                while landed < per_writer and attempts < 100000:
                    attempts += 1
                    expected = index.status()['version']
                    try:
                        index.apply(expected, [rect_at(1000 + tid * 1000 + landed, tid, landed)])
                        landed += 1
                    except IndexErrorBase as exc:
                        if exc.code in ('conflict', 'capacity', 'busy', 'timeout'):
                            time.sleep(0.001)
                            continue
                        errors.append((tid, exc.code))
                        return

            def acknowledger():
                idle = 0
                while index.status()['version'] < target and idle < 100000:
                    sub = index.status()['subscription']
                    ack, head = sub['acknowledged'], sub['committed_version']
                    if head > ack:
                        idle = 0
                        try:
                            for version in range(ack + 1, head + 1):
                                index.read_changes(version)
                            index.acknowledge(head)
                        except IndexErrorBase as exc:
                            if exc.code not in ('expired', 'conflict'):
                                errors.append(('ack', exc.code))
                                return
                    else:
                        idle += 1
                        time.sleep(0.001)

            threads = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
            threads.append(threading.Thread(target=acknowledger))
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(30)
            self.assertEqual([t for t in threads if t.is_alive()], [])
            self.assertEqual(errors, [])
            status = index.status()
            self.assertEqual(status['version'], target)
            ack = status['subscription']['acknowledged']
            # Every retained version remains contiguous and readable in order.
            for version in range(ack + 1, target + 1):
                self.assertEqual(index.read_changes(version)['version'], version)

    def test_ack_crash_recovery_governs_backlog_and_retried_edit(self):
        # Fill the 16-version window, then crash around an acknowledgment that
        # frees a slot. After restart, edit acceptance must match the recovered
        # acknowledgment exactly.
        for hook, durable in (('ack_before_publish', False), ('ack_after_publish', True)):
            with self.subTest(hook=hook):
                from durable_rectangle_tree.__main__ import receive
                data = self.run_dir / ('slot-' + hook)
                with Service(self.run_dir / (hook + '-fill'), data, hook) as service:
                    with connect(service.ready()) as sock:
                        rpc(sock, 'enable_subscription')
                        for version in range(16):
                            rpc(sock, 'apply', expected_version=version,
                                operations=[rect_at(version + 1, version, version)])
                        self.assertEqual(rpc(sock, 'status')['subscription']['backlog'],
                                         BACKLOG_LIMIT)
                        # The next edit is refused while the window is full.
                        send_apply(sock, 16, [rect_at(900, 0, 0)])
                        self.assertEqual(receive(sock)['error'], 'capacity')
                        # Acknowledge the oldest retained version under the barrier.
                        (service.run / 'armed').touch()
                        send_ack(sock, 1)
                        service.barrier()
                        service.kill()
                with Service(self.run_dir / (hook + '-restart'), data) as restarted:
                    with connect(restarted.ready()) as sock:
                        sub = rpc(sock, 'status')['subscription']
                        if durable:
                            self.assertEqual(sub['acknowledged'], 1)
                            self.assertEqual(rpc_raw_error(sock, 'read_changes', start=1)['error'],
                                             'expired')
                            # The slot is genuinely released: the retried edit lands.
                            result = rpc(sock, 'apply', expected_version=16,
                                         operations=[rect_at(900, 0, 0)])
                            self.assertEqual(result['version'], 17)
                        else:
                            self.assertEqual(sub['acknowledged'], 0)
                            rpc(sock, 'read_changes', start=1)  # still readable
                            # The ack never durably released the slot: still full.
                            send_apply(sock, 16, [rect_at(900, 0, 0)])
                            self.assertEqual(receive(sock)['error'], 'capacity')

    def test_online_scenario_warmup_plus_three_rounds_under_space_cap(self):
        # One warmup and three measured rounds, each from an empty directory,
        # with one edit client, one cache consumer and one query client.
        peaks = []
        for round_index in range(4):
            with self.subTest(round=round_index):
                root = self.run_dir / f'e2e-{round_index}'
                root.mkdir()
                report = subscription_run(root / 'run', root / 'db')
                self.assertEqual(report['final_version'], 80)
                self.assertEqual(report['compactions'], 3)
                self.assertGreater(report['refreshed_windows'], 0)
                self.assertLessEqual(report['peak_space_bytes'], SPACE_LIMIT)
                peaks.append(report['peak_space_bytes'])
        # The high-water mark of the three measured rounds is the enforced value.
        self.assertLessEqual(max(peaks[1:]), 6 << 20)


def rpc_raw_error(sock, cmd, **fields):
    from durable_rectangle_tree.__main__ import send, receive
    send(sock, dict(cmd=cmd, **fields))
    result = receive(sock)
    require(result.get('ok') is False, result)
    return result


def send_apply(sock, expected_version, operations):
    from durable_rectangle_tree.__main__ import send
    send(sock, {'cmd': 'apply', 'expected_version': expected_version, 'operations': operations})


def send_ack(sock, version):
    from durable_rectangle_tree.__main__ import send
    send(sock, {'cmd': 'acknowledge', 'version': version})


if __name__ == '__main__':
    unittest.main(verbosity=2)
