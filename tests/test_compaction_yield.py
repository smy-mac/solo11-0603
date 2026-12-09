"""Executable regression for the yielding-compaction write stall.

Covers the task's concurrency and recovery requirements:

* a compaction pauses inside its real full-tree read (instrumentation seam)
  while the stage's four edit batches commit with consecutive versions and
  the write lock stays free; the compaction then catches up and switches
  generation without bumping the logical version;
* the pre-load snapshot view keeps returning the original result across all
  three compactions, and releasing it reclaims the retired generation so a
  later batch can commit;
* a checkpoint preparation failure after confirmed raced edits preserves all
  edits, removes unpublished products and allows a retry;
* the full seed-43127 fixed workload over the loopback service (one writer and
  two snapshot client processes plus independent compaction requests) meets
  the ordering, query and 5 MiB peak contract;
* SIGKILL + restart at the three durability boundaries on independent copies
  preserves confirmed edits and keeps the directory usable.

Run directly:  python3 -B tests/test_compaction_yield.py
"""
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import durable_rectangle_tree as drt
from durable_rectangle_tree import Index
from durable_rectangle_tree._disk import Disk
from tools._harness import insert, oracle
from tools._workload import plan
from tools._yield_workload import (SPACE_LIMIT_BYTES, recovery_boundary_run,
                                   yield_round_run)

ALL_WINDOW = [-(1 << 31), -(1 << 31), (1 << 31) - 1, (1 << 31) - 1]


class ReadPause:
    """One-shot-per-arm barrier mirroring tests/instrumented_service.py."""

    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.armed = threading.Event()
        self.pauses = 0

    def barrier(self, name):
        if name == 'compact_read' and self.armed.is_set():
            self.armed.clear()
            self.pauses += 1
            self.entered.set()
            if not self.release.wait(30):
                raise RuntimeError('compaction read pause timed out')


def load_prefix(index, data, stages):
    for offset in range(0, len(data['initial']), 32):
        index.apply(offset // 32, data['initial'][offset:offset + 32])
    version = 32
    for stage in data['stages'][:stages]:
        for batch in stage['batches']:
            version = index.apply(version, batch)['version']
    return version


def oracle_through(data, stages):
    current = {op['id']: op['rect'] for op in data['initial']}
    for stage in data['stages'][:stages]:
        for batch in stage['batches']:
            for op in batch:
                if op['op'] == 'delete':
                    del current[op['id']]
                else:
                    current[op['id']] = op['rect']
    return current


class EmbeddedYieldTests(unittest.TestCase):
    def test_full_plan_yield_three_compactions_and_reclaim(self):
        data = plan()
        pause = ReadPause()
        with tempfile.TemporaryDirectory(prefix='yld-embedded-') as temporary:
            db = Path(temporary) / 'db'
            with patch.object(drt, '_barrier', pause.barrier):
                with Index(db) as index:
                    # Preload only: the long-lived snapshot view is opened
                    # before the 48-batch load, exactly as the task requires.
                    for offset in range(0, len(data['initial']), 32):
                        index.apply(offset // 32, data['initial'][offset:offset + 32])
                    version = 32
                    before = index.status()
                    self.assertEqual((before['version'], before['generation']), (32, 1))
                    old = index.open_view()
                    self.assertEqual(old['version'], 32)
                    original = {op['id']: op['rect'] for op in data['initial']}
                    current = dict(original)

                    for stage_index, stage in enumerate(data['stages']):
                        stage_no = stage_index + 1
                        start_version = version
                        if stage['compact']:
                            pause.entered.clear()
                            pause.release.clear()
                            pause.armed.set()
                            outcome = {}

                            def run_compact():
                                try:
                                    outcome['result'] = index.compact()
                                except BaseException as exc:  # pragma: no cover - asserted below
                                    outcome['error'] = exc

                            thread = threading.Thread(target=run_compact, daemon=True)
                            thread.start()
                            self.assertTrue(pause.entered.wait(10),
                                            f'stage {stage_no}: compact never entered full read')
                            # While the full-tree read is paused the shared
                            # write lock must be acquirable: reads do not
                            # monopolize normal write opportunities.
                            self.assertTrue(index._write.acquire(blocking=False),
                                            f'stage {stage_no}: write lock held by compaction read')
                            index._write.release()

                            versions = []
                            for batch in stage['batches']:
                                result = index.apply(version, batch)
                                version = result['version']
                                versions.append(version)
                            self.assertEqual(versions, [start_version + i for i in range(1, 5)])
                            pause.release.set()
                            thread.join(30)
                            self.assertFalse(thread.is_alive(), f'stage {stage_no}: compact stuck')
                            self.assertNotIn('error', outcome, outcome.get('error'))
                            compact_result = outcome['result']
                            expected_generation = before['generation'] + stage_no // 4
                            self.assertEqual(compact_result,
                                             {'version': start_version + 4,
                                              'generation': expected_generation})
                            status = index.status()
                            self.assertEqual((status['version'], status['generation']),
                                             (start_version + 4, expected_generation))
                            self.assertEqual(status['compaction_catchups'], stage_no // 4)

                            # A view opened immediately after publication sees
                            # the four raced batches at the exact version.
                            for window in (stage['windows'][1], stage['windows'][2]):
                                fresh = index.open_view()
                                try:
                                    hit = index.intersect(fresh['view'], window)
                                finally:
                                    index.close_view(fresh['view'])
                                self.assertEqual(hit['version'], start_version + 4)
                                expected_now = oracle_through(data, stage_no)
                                self.assertEqual(hit['ids'], oracle(expected_now, window))
                        else:
                            for batch in stage['batches']:
                                version = index.apply(version, batch)['version']

                        for batch in stage['batches']:
                            for op in batch:
                                if op['op'] == 'delete':
                                    del current[op['id']]
                                else:
                                    current[op['id']] = op['rect']

                        # The pre-load snapshot is frozen at version 32 and
                        # keeps returning the original ascending IDs.
                        for window in stage['windows']:
                            hit = index.intersect(old['view'], window)
                            self.assertEqual(hit['version'], before['version'])
                            self.assertEqual(hit['ids'], oracle(original, window))
                        fresh = index.open_view()
                        try:
                            for window in stage['windows']:
                                hit = index.intersect(fresh['view'], window)
                                self.assertEqual(hit['version'], version)
                                self.assertEqual(hit['ids'], oracle(current, window))
                        finally:
                            index.close_view(fresh['view'])

                    repeated = index.intersect(old['view'], data['stages'][0]['windows'][0])
                    self.assertEqual(repeated['ids'],
                                     oracle(original, data['stages'][0]['windows'][0]))
                    status = index.status()
                    self.assertEqual((status['version'], status['generation']), (80, 4))
                    self.assertEqual(status['compactions'], 3)
                    self.assertEqual(pause.pauses, 3)

                    # Last old view release reclaims generation 1; the next
                    # batch must still commit afterwards.
                    index.close_view(old['view'])
                    status = index.status()
                    self.assertEqual(status['pending_reclaim_bytes'], 0)
                    self.assertFalse((db / 'pages.1').exists())
                    self.assertFalse((db / 'wal.1').exists())
                    following = index.apply(version, [insert(900001, [0, 0, 1, 1])])
                    self.assertEqual(following['version'], 81)

            # Reopen: recovery validates the authoritative generation and
            # the extra post-release edit is durable.
            with Index(db) as reopened:
                status = reopened.status()
                self.assertEqual((status['version'], status['generation']), (81, 4))
                view = reopened.open_view()
                try:
                    hit = reopened.intersect(view['view'], [-(1 << 31), -(1 << 31),
                                                           (1 << 31) - 1, (1 << 31) - 1])
                finally:
                    reopened.close_view(view['view'])
                self.assertEqual(hit['version'], 81)
                self.assertIn(900001, hit['ids'])
                self.assertEqual(len(hit['ids']), 1025)


class CheckpointWriteErrorTests(unittest.TestCase):
    def test_failed_checkpoint_after_raced_edits_preserves_and_retries(self):
        data = plan()
        pause = ReadPause()
        prepare = Disk.prepare
        fault = {'armed': False, 'failed_once': False}

        def fail_first_checkpoint(disk, root, previous, pages, checkpoint, barrier):
            prepare(disk, root, previous, pages, checkpoint, barrier)
            if checkpoint and fault['armed'] and not fault['failed_once']:
                fault['failed_once'] = True
                raise OSError('injected checkpoint write failure')

        with tempfile.TemporaryDirectory(prefix='yld-fault-') as temporary:
            db = Path(temporary) / 'db'
            with patch.object(drt, '_barrier', pause.barrier), \
                    patch.object(Disk, 'prepare', fail_first_checkpoint):
                with Index(db) as index:
                    version = load_prefix(index, data, 3)  # -> 44
                    self.assertEqual(version, 44)
                    expected = oracle_through(data, 4)

                    pause.armed.set()
                    fault['armed'] = True
                    outcome = {}

                    def run_compact():
                        try:
                            outcome['result'] = index.compact()
                        except BaseException as exc:
                            outcome['error'] = exc

                    thread = threading.Thread(target=run_compact, daemon=True)
                    thread.start()
                    self.assertTrue(pause.entered.wait(10))
                    for batch in data['stages'][3]['batches']:
                        version = index.apply(version, batch)['version']
                    self.assertEqual(version, 48)
                    pause.release.set()
                    thread.join(30)
                    self.assertFalse(thread.is_alive())
                    self.assertIsInstance(outcome.get('error'), OSError)
                    self.assertIn('injected checkpoint write failure', str(outcome['error']))

                    # Confirmed edits survive at the pre-compaction state.
                    status = index.status()
                    self.assertEqual((status['version'], status['generation']), (48, 1))
                    self.assertEqual(status['compactions'], 0)
                    view = index.open_view()
                    try:
                        hit = index.intersect(view['view'], ALL_WINDOW)
                    finally:
                        index.close_view(view['view'])
                    self.assertEqual(hit['version'], 48)
                    self.assertEqual(hit['ids'], oracle(expected, ALL_WINDOW))
                    # Unpublished checkpoint products were removed.
                    self.assertFalse((db / 'pages.2').exists())
                    self.assertFalse((db / 'wal.2').exists())

                    # A later compaction retries and switches generation.
                    retry = index.compact()
                    self.assertEqual(retry, {'version': 48, 'generation': 2})
                    view = index.open_view()
                    try:
                        hit = index.intersect(view['view'], ALL_WINDOW)
                    finally:
                        index.close_view(view['view'])
                    self.assertEqual((hit['version'], hit['ids']), (48, oracle(expected, ALL_WINDOW)))

            # Recovery after the successful retry is clean and editable.
            with Index(db) as reopened:
                status = reopened.status()
                self.assertEqual((status['version'], status['generation']), (48, 2))
                result = reopened.apply(48, [insert(900002, [0, 0, 0, 0])])
                self.assertEqual(result['version'], 49)


class ServiceYieldRegressionTests(unittest.TestCase):
    def test_fixed_workload_service_round_contract_and_space(self):
        with tempfile.TemporaryDirectory(prefix='yld-service-round-') as temporary:
            report = yield_round_run(Path(temporary) / 'round', plan())
        self.assertEqual(report['successful_batches'], 48)
        self.assertEqual(report['query_samples'], 96)
        self.assertEqual(len(report['pause_checks']), 3)
        self.assertTrue(report['space_within_limit'])
        self.assertLessEqual(report['peak_logical_bytes'], SPACE_LIMIT_BYTES)
        for check in report['pause_checks']:
            stage = check['stage']
            self.assertEqual(check['batch_versions'],
                             [stage * 4 + 29 + i for i in range(4)])
            self.assertTrue(check['all_batches_before_release'])
            self.assertTrue(check['fresh_view_matches_oracle'])
            self.assertEqual(check['compact_generation'], stage // 4 + 1)
        for order in report['order_checks']:
            self.assertTrue(all(value for key, value in order.items() if key != 'stage'), order)
        self.assertEqual(report['status_at_old_release']['version'], 80)
        self.assertEqual(report['status_at_old_release']['generation'], 4)

    def test_three_sigkill_boundaries_on_independent_copies(self):
        with tempfile.TemporaryDirectory(prefix='yld-recovery-') as temporary:
            work = Path(temporary)
            for boundary in ('edits_confirmed', 'before_effective', 'after_effective'):
                with self.subTest(boundary=boundary):
                    detail = recovery_boundary_run(work, plan(), boundary)
                    self.assertTrue(detail['passed'], detail)
                    self.assertIn('recovered_status', detail)


if __name__ == '__main__':
    unittest.main(verbosity=2)
