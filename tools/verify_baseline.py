#!/usr/bin/env python3
"""Build, test and benchmark the local source with no external dependencies."""
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import py_compile
import re
import signal
import statistics
import subprocess
import sys
import tempfile
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools._harness import PYTHON, TRANSPORT, require
from tools._workload import SEED, plan, round_run, summary
from tools.replay_workload import REPLAY_PASSES, replay_round
import durable_rectangle_tree

TEST_CASES = {
    'test_shutdown_deadline_with_inflight_reader': 'emergency shutdown deadline with a blocked in-flight page reader, followed by durable reopen',
    'test_closed_geometry_and_atomic_rejection': 'closed rectangle geometry, input validation, atomic rejection and view limits',
    'test_physical_split_condense_prune_and_root_contraction': 'physical splits, pruning, deletion, root contraction and reclamation',
    'test_capacity_leaves_boundaries_unchanged': 'capacity rejection preserves committed boundaries',
    'test_prepublication_compaction_error_keeps_engine_usable': 'checkpoint preparation failure preserves the old root and permits retry',
    'test_competing_writers_and_frame_limits': 'competing writers, connection isolation and frame validation',
    'test_query_in_flight_across_update_and_compaction': 'actual page read overlaps writers and physical publication',
    'test_five_sigkill_boundaries': 'five SIGKILL and restart boundaries, including truncation and resumed commits',
    'test_corruption_refuses_startup_and_preserves_files': 'committed corruption refuses startup and preserves files',
}

IDEMPOTENCY_CASES = {
    'test_identified_apply_replays_original_result': 'identified batches replay the original version and generation, including operation ordering and mismatch conflicts',
    'test_request_id_validation_and_legacy_directories': 'request identifier validation and unchanged behavior for unidentified calls and legacy directories',
    'test_retention_window_covers_48_committed_versions': 'the 48 committed logical version idempotency window survives restart and compaction',
    'test_sigkill_before_and_after_durable_publication': 'SIGKILL before and after durable publication, then at-most-once replay and continued editing',
    'test_sigkill_during_window_rewrite_keeps_authoritative_outcomes': 'SIGKILL during a request-log window rewrite preserves authoritative outcomes and replays the orphan once',
    'test_replay_served_while_another_writer_is_paused': 'a valid replay is answered while another mutation is paused, with snapshot visibility semantics',
    'test_replay_never_grows_files_over_the_loopback_service': 'loopback replay never grows managed files and rejects invalid identifier fields',
}


def resource_file(name):
    try:
        return (Path('/sys/fs/cgroup') / name).read_text().strip()
    except OSError:
        return 'unknown'


def environment():
    affinity = 'unknown'
    if hasattr(os, 'sched_getaffinity'):
        mask = sorted(os.sched_getaffinity(0))
        if len(mask) > 2:
            try:
                os.sched_setaffinity(0, mask[:2])
            except OSError:
                pass
        affinity = sorted(os.sched_getaffinity(0))
    return {'role': 'author execution environment', 'machine': platform.node() or 'unknown',
            'architecture': platform.machine() or 'unknown', 'host_os': 'unknown',
            'process_os': platform.platform(), 'python': platform.python_version(),
            'image': 'unknown', 'image_digest': 'unknown', 'target_mac_measurement': 'unknown',
            'limits': {'cpu_affinity': affinity, 'cpu.max': resource_file('cpu.max'),
                       'memory.max': resource_file('memory.max'), 'pids.max': resource_file('pids.max')},
            'transport': TRANSPORT,
            'ipv4_loopback_check': 'available' if TRANSPORT == 'ipv4-loopback' else 'blocked by author sandbox'}


def run_suite(work, report, module, cases, key):
    command = [PYTHON, '-B', str(ROOT / 'tests' / module)]
    result = report[key] = {'command': command}
    stdout, stderr = work / f'{key}.stdout', work / f'{key}.stderr'
    with stdout.open('wb') as out, stderr.open('wb') as err:
        test = subprocess.Popen(command, cwd=ROOT, stdout=out, stderr=err, start_new_session=True)
        try:
            result['exit'] = test.wait(timeout=240)
        except BaseException:
            try:
                os.killpg(test.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            result['exit'] = test.wait(timeout=10)
            raise
        finally:
            result['stdout'] = stdout.read_text()
            result['stderr'] = stderr.read_text()
            result['stdout_sha256'] = hashlib.sha256(stdout.read_bytes()).hexdigest()
            result['stderr_sha256'] = hashlib.sha256(stderr.read_bytes()).hexdigest()
    for case, description in cases.items():
        passed = re.search(r'^' + case + r' \([^\n]+\) \.\.\. ok$', result['stderr'], re.M) is not None
        report['checks'].append({'name': description, 'passed': passed})
    require(result['exit'] == 0 and
            all(any(check['name'] == description and check['passed']
                    for check in report['checks']) for description in cases.values()),
            f'{module} failed')


def run_tests(work, report):
    run_suite(work, report, 'test_index.py', TEST_CASES, 'tests')
    run_suite(work, report, 'test_idempotency.py', IDEMPOTENCY_CASES, 'idempotency_tests')


def alarm(*_):
    raise TimeoutError('baseline deadline exceeded')


def main():
    data = plan()
    report = {'kind': 'systems-baseline-v1', 'command': ['python3', '-B', 'tools/verify_baseline.py'],
              'workload': {'records': 48, 'concurrency': 3, 'warmup': 1, 'repetitions': 3,
                           'seed': SEED, 'preloaded_rectangles': 1024, 'queries': 96,
                           'post_timing_snapshot_repeat_queries': 1, 'compactions': 3,
                           'input_sha256': summary(data), 'synchronization': data['sync'],
                           'replay': {'identified_batches': 48, 'replay_passes': REPLAY_PASSES,
                                      'replay_warmup': 1, 'replay_repetitions': 3,
                                      'limits': {'cpus': 2, 'memory_MiB': 2048},
                                      'max_file_byte_delta_bytes': 0}},
              'checks': [], 'measurements': [], 'rounds': [],
              'rss_scope': 'direct wait4 of each service PID at normal exit; Linux KiB or Darwin bytes divided by 1024; '
                           'maximum of three measured service lifetimes, including preload and service threads',
              'timing_scope': 'monotonic mixed-stage wall time, including synchronization and compaction; '
                              'excluding preload, post-timing repeat, oracle checks and cleanup'}
    signal.signal(signal.SIGALRM, alarm)
    signal.alarm(900)
    try:
        report['environment'] = environment()
        module = Path(durable_rectangle_tree.__file__).resolve()
        require(module.is_relative_to(ROOT), f'import resolved outside workspace: {module}')
        report['module'] = str(module)
        with tempfile.TemporaryDirectory(prefix='drt-') as directory:
            work = Path(directory)
            sources = sorted(path for folder in ('durable_rectangle_tree', 'tests', 'tools')
                             for path in (ROOT / folder).glob('*.py'))
            for i, path in enumerate(sources):
                py_compile.compile(str(path), cfile=str(work / f'{i}.pyc'), doraise=True)
            report['build'] = {'compiler': 'stdlib py_compile', 'sources': [str(p.relative_to(ROOT)) for p in sources]}
            run_tests(work, report)
            for i in range(4):
                report['rounds'].append({'warmup': i == 0, **round_run(work / f'round-{i}', data)})
            # Idempotent replay regression: one warmup and three measured rounds,
            # each rebuilt from an empty directory under the fixed environment.
            report['replay_rounds'] = []
            for i in range(4):
                report['replay_rounds'].append(
                    {'warmup': i == 0, **replay_round(work / f'replay-round-{i}')})
        report['checks'].extend([
            {'name': 'staged independent writer and two snapshot readers match the flat oracle', 'passed': True},
            {'name': 'three physical compactions per round preserve pinned state and reclaim old generation files', 'passed': True},
            {'name': 'identified batches survive compaction and restart and replay the original result', 'passed': True},
            {'name': f'{REPLAY_PASSES} replay passes of all 48 identified batches hold file bytes, version and generation constant', 'passed': True},
            {'name': 'a concurrent same-version view stays stable during replay and the next edit commits afterwards', 'passed': True},
        ])
        measured = report['rounds'][1:]
        replay_measured = report['replay_rounds'][1:]
        require(all(round_report['max_byte_delta'] == 0 and
                    round_report['distinct_replay_outcomes'] == 48
                    for round_report in replay_measured), report['replay_rounds'])
        measurements = [
            {'name': 'throughput', 'unit': 'batches/s',
             'value': statistics.median(r['batches_per_second'] for r in measured)},
            {'name': 'peak_rss', 'unit': 'KiB', 'value': max(r['peak_rss_KiB'] for r in measured)},
            {'name': 'replay_throughput', 'unit': 'batches/s',
             'value': statistics.median(r['replayed_batches'] / r['seconds'] for r in replay_measured)},
            {'name': 'replay_max_byte_delta', 'unit': 'bytes',
             'value': max(r['max_byte_delta'] for r in replay_measured)},
            {'name': 'replay_peak_rss', 'unit': 'KiB',
             'value': max(r['peak_rss_KiB'] for r in replay_measured)},
        ]
        require(all(math.isfinite(m['value']) and
                    (m['value'] >= 0 if m['name'] == 'replay_max_byte_delta' else m['value'] > 0)
                    for m in measurements), measurements)
        report['measurements'] = measurements
        report['exit'] = 0
    except BaseException:
        report['checks'].append({'name': 'complete baseline execution', 'passed': False})
        report['traceback'] = traceback.format_exc()
        report['exit'] = 1
    finally:
        signal.alarm(0)
        print(json.dumps(report, separators=(',', ':'), allow_nan=False), flush=True)
    return report['exit']


if __name__ == '__main__':
    sys.exit(main())
